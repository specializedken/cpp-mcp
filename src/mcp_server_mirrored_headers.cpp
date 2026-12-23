/**
 * @file mcp_server_mirrored_headers.cpp
 * @brief Headers that mirror body fields (Mcp-Name, Mcp-Param-*), 2026-07-28.
 */

#include "mcp_server_internal.h"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cmath>
#include <tuple>

namespace mcp {

using namespace detail;

namespace {

// Strict standard-alphabet Base64 with padding: no whitespace, no URL
// alphabet, padding only at the very end.
bool base64_decode_strict(const std::string& in, std::string& out) {
    out.clear();
    if (in.size() % 4 != 0) {
        return false;
    }
    const auto value_of = [](char c) -> int {
        if (c >= 'A' && c <= 'Z') return c - 'A';
        if (c >= 'a' && c <= 'z') return c - 'a' + 26;
        if (c >= '0' && c <= '9') return c - '0' + 52;
        if (c == '+') return 62;
        if (c == '/') return 63;
        return -1;
    };
    for (size_t i = 0; i < in.size(); i += 4) {
        int v[4] = {0, 0, 0, 0};
        int pad = 0;
        for (int j = 0; j < 4; ++j) {
            const char c = in[i + j];
            if (c == '=') {
                if (i + 4 != in.size() || j < 2) {
                    return false;
                }
                ++pad;
            } else {
                if (pad != 0) {
                    return false;
                }
                v[j] = value_of(c);
                if (v[j] < 0) {
                    return false;
                }
            }
        }
        const unsigned n = (static_cast<unsigned>(v[0]) << 18) |
                           (static_cast<unsigned>(v[1]) << 12) |
                           (static_cast<unsigned>(v[2]) << 6) |
                           static_cast<unsigned>(v[3]);
        out.push_back(static_cast<char>((n >> 16) & 0xff));
        if (pad < 2) out.push_back(static_cast<char>((n >> 8) & 0xff));
        if (pad < 1) out.push_back(static_cast<char>(n & 0xff));
    }
    return true;
}

}  // namespace

namespace detail {

// Decodes the value of a header that mirrors a body field (Mcp-Name,
// Mcp-Param-*): the "=?base64?...?=" sentinel (case-sensitive) is Base64 of
// the UTF-8 value; anything else must be a plain ASCII field value (visible
// characters, interior space or tab). Returns false with a reason otherwise.
bool decode_mirrored_header(const std::string& raw, std::string& out,
                            std::string& reason) {
    static const std::string prefix = "=?base64?";
    static const std::string suffix = "?=";
    if (raw.size() >= prefix.size() + suffix.size() &&
        raw.compare(0, prefix.size(), prefix) == 0 &&
        raw.compare(raw.size() - suffix.size(), suffix.size(), suffix) == 0) {
        const std::string payload =
            raw.substr(prefix.size(), raw.size() - prefix.size() - suffix.size());
        if (!base64_decode_strict(payload, out)) {
            reason = "invalid Base64";
            return false;
        }
        return true;
    }
    for (const char ch : raw) {
        const unsigned char c = static_cast<unsigned char>(ch);
        if (!((c >= 0x21 && c <= 0x7e) || c == ' ' || c == '\t')) {
            reason = "invalid characters";
            return false;
        }
    }
    out = raw;
    return true;
}

}  // namespace detail

namespace {

// A header name token character (RFC 9110 5.6.2).
bool is_tchar(char c) {
    const unsigned char u = static_cast<unsigned char>(c);
    return std::isalnum(u) != 0 || c == '!' || c == '#' || c == '$' || c == '%' ||
           c == '&' || c == '\'' || c == '*' || c == '+' || c == '-' || c == '.' ||
           c == '^' || c == '_' || c == '`' || c == '|' || c == '~';
}

constexpr double kMaxSafeInteger = 9007199254740991.0;  // 2^53 - 1

// The primitive type an x-mcp-header parameter declares: a single string
// type, or an array holding exactly one allowed type besides "null".
std::string mirrored_type_of(const mcp::json& property) {
    if (!property.contains("type")) {
        return "";
    }
    const mcp::json& type = property["type"];
    const auto allowed = [](const std::string& t) {
        return t == "string" || t == "integer" || t == "boolean";
    };
    if (type.is_string()) {
        return allowed(type.get<std::string>()) ? type.get<std::string>() : "";
    }
    if (type.is_array()) {
        std::string found;
        for (const auto& member : type) {
            if (!member.is_string()) {
                return "";
            }
            const std::string t = member.get<std::string>();
            if (t == "null") {
                continue;
            }
            if (!allowed(t) || !found.empty()) {
                return "";
            }
            found = t;
        }
        return found;
    }
    return "";
}

// Parses a header's integer text: an optional minus, digits, an optional
// fraction and exponent, finite. "42.0" is the number 42.
bool parse_header_number(const std::string& text, double& value) {
    size_t i = 0;
    if (i < text.size() && text[i] == '-') ++i;
    const size_t int_start = i;
    while (i < text.size() && std::isdigit(static_cast<unsigned char>(text[i]))) ++i;
    if (i == int_start) return false;
    if (i < text.size() && text[i] == '.') {
        ++i;
        const size_t frac_start = i;
        while (i < text.size() && std::isdigit(static_cast<unsigned char>(text[i]))) ++i;
        if (i == frac_start) return false;
    }
    if (i < text.size() && (text[i] == 'e' || text[i] == 'E')) {
        ++i;
        if (i < text.size() && (text[i] == '+' || text[i] == '-')) ++i;
        const size_t exp_start = i;
        while (i < text.size() && std::isdigit(static_cast<unsigned char>(text[i]))) ++i;
        if (i == exp_start) return false;
    }
    if (i != text.size()) return false;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
    return result.ec == std::errc() && result.ptr == text.data() + text.size() &&
           std::isfinite(value);
}

// Walks a schema for x-mcp-header annotations. Only a chain of "properties"
// keys from the root keeps a property statically reachable; every other
// subschema position (items, composition, conditionals, definitions, ...)
// is scanned with reachable = false, where an annotation is invalid. Data
// keywords (enum, const, default, examples) are never scanned.
bool scan_schema_node(const mcp::json& node, bool reachable,
                      std::vector<std::string>& path, int depth,
                      std::vector<std::string>& names,
                      std::vector<std::tuple<std::string, std::vector<std::string>, std::string>>& found,
                      std::string& error) {
    if (!node.is_object()) {
        return true;
    }
    if (depth > 64) {
        error = "x-mcp-header: schema is nested too deeply";
        return false;
    }
    for (auto it = node.begin(); it != node.end(); ++it) {
        const std::string& key = it.key();
        const mcp::json& value = it.value();
        if (key == "x-mcp-header") {
            if (!reachable || path.empty()) {
                error = "x-mcp-header is only allowed on properties reachable through "
                        "'properties' chains from the schema root";
                return false;
            }
            if (!value.is_string() || value.get<std::string>().empty()) {
                error = "x-mcp-header must be a non-empty string";
                return false;
            }
            const std::string name = value.get<std::string>();
            for (const char c : name) {
                if (!is_tchar(c)) {
                    error = "x-mcp-header name '" + log_safe(name) +
                            "' is not a valid header token";
                    return false;
                }
            }
            std::string lower = name;
            std::transform(lower.begin(), lower.end(), lower.begin(), [](unsigned char c) {
                return static_cast<char>(std::tolower(c));
            });
            if (std::find(names.begin(), names.end(), lower) != names.end()) {
                error = "x-mcp-header name '" + log_safe(name) +
                        "' is used more than once (names compare case-insensitively)";
                return false;
            }
            const std::string type = mirrored_type_of(node);
            if (type.empty()) {
                error = "x-mcp-header '" + log_safe(name) +
                        "' needs a property of type string, integer or boolean";
                return false;
            }
            names.push_back(lower);
            found.emplace_back("Mcp-Param-" + name, path, type);
        } else if (key == "properties") {
            if (value.is_object()) {
                for (auto p = value.begin(); p != value.end(); ++p) {
                    if (reachable) path.push_back(p.key());
                    const bool ok = scan_schema_node(p.value(), reachable, path, depth + 1,
                                                     names, found, error);
                    if (reachable) path.pop_back();
                    if (!ok) return false;
                }
            }
        } else if (key == "patternProperties" || key == "$defs" || key == "definitions" ||
                   key == "dependentSchemas") {
            if (value.is_object()) {
                for (auto p = value.begin(); p != value.end(); ++p) {
                    if (!scan_schema_node(p.value(), false, path, depth + 1, names, found, error))
                        return false;
                }
            }
        } else if (key == "items" || key == "additionalProperties" || key == "not" ||
                   key == "if" || key == "then" || key == "else" || key == "contains" ||
                   key == "propertyNames" || key == "unevaluatedItems" ||
                   key == "unevaluatedProperties" || key == "allOf" || key == "anyOf" ||
                   key == "oneOf" || key == "prefixItems") {
            if (value.is_array()) {
                for (const auto& sub : value) {
                    if (!scan_schema_node(sub, false, path, depth + 1, names, found, error))
                        return false;
                }
            } else if (!scan_schema_node(value, false, path, depth + 1, names, found, error)) {
                return false;
            }
        }
    }
    return true;
}

}  // namespace

std::string server::scan_mirrored_params(const json& schema,
                                         std::vector<mirrored_param>& out) {
    out.clear();
    std::vector<std::string> path;
    std::vector<std::string> names;
    std::vector<std::tuple<std::string, std::vector<std::string>, std::string>> found;
    std::string error;
    if (!scan_schema_node(schema, true, path, 0, names, found, error)) {
        return error;
    }
    for (auto& f : found) {
        out.push_back({std::get<0>(f), std::get<1>(f), std::get<2>(f)});
    }
    return "";
}

std::string server::check_mirrored_param(const httplib::Request& req,
                                         const mirrored_param& param,
                                         const json& arguments) {
    // The argument at the exact chain of properties keys; null counts as absent.
    const json* node = &arguments;
    for (const auto& key : param.path) {
        if (!node->is_object() || !node->contains(key)) {
            node = nullptr;
            break;
        }
        node = &(*node)[key];
    }
    if (node != nullptr && node->is_null()) {
        node = nullptr;
    }

    if (req.get_header_value_count(param.header) > 1) {
        return param.header + " appears more than once";
    }
    const bool has_header = req.has_header(param.header);
    if (node == nullptr) {
        if (has_header) {
            return param.header + " is present but the argument has no value";
        }
        return "";
    }
    if (!has_header) {
        return param.header + " header is required";
    }

    std::string candidate, reason;
    if (!decode_mirrored_header(req.get_header_value(param.header), candidate, reason)) {
        return param.header + " has " + reason;
    }
    const std::string mismatch = param.header + " does not match the argument";

    if (node->is_string()) {
        return candidate == node->get<std::string>() ? "" : mismatch;
    }
    if (node->is_boolean()) {
        return candidate == (node->get<bool>() ? "true" : "false") ? "" : mismatch;
    }
    if (node->is_number()) {
        double body_value = node->get<double>();
        if (!node->is_number_integer() && !node->is_number_unsigned() &&
            std::floor(body_value) != body_value) {
            return param.header + ": a non-integral number cannot be mirrored";
        }
        double header_value = 0;
        if (std::fabs(body_value) > kMaxSafeInteger) {
            return param.header + ": the integer is outside the safe range";
        }
        if (!parse_header_number(candidate, header_value)) {
            return param.header + " is not a number";
        }
        if (std::fabs(header_value) > kMaxSafeInteger) {
            return param.header + ": the integer is outside the safe range";
        }
        return header_value == body_value ? "" : mismatch;
    }
    return param.header + ": a value of this type cannot be mirrored";
}

}  // namespace mcp
