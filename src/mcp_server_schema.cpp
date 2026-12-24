/**
 * @file mcp_server_schema.cpp
 * @brief Checks tool arguments against a tool's input schema.
 */

#include "mcp_server_internal.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <optional>
#include <regex>
#include <string_view>

namespace mcp {

using namespace detail;

namespace {

bool validate_schema_type(const mcp::json& schema,
                          const mcp::json& value,
                          const std::string& path,
                          std::string& error);

// Thrown when a value cannot be checked: the schema is invalid or unsupported,
// or a string is too long to run its pattern on. This is not a mismatch: "not",
// "anyOf" and "oneOf" would turn one of those into acceptance, so it has to
// abandon the whole validation.
struct validation_refused {
    std::string message;
};

size_t utf8_code_point_count(const std::string& value) {
    size_t count = 0;
    for (unsigned char c : value) {
        if ((c & 0xc0) != 0x80) {
            ++count;
        }
    }
    return count;
}

bool is_schema_type_name(const std::string& type) {
    static const std::array<const char*, 7> names = {
        "array", "boolean", "integer", "null", "number", "object", "string"
    };
    return std::find(names.begin(), names.end(), type) != names.end();
}

bool schema_type_matches(const std::string& type, const mcp::json& value) {
    if (type == "object") return value.is_object();
    if (type == "array") return value.is_array();
    if (type == "string") return value.is_string();
    if (type == "number") return value.is_number();
    if (type == "integer") {
        return value.is_number_integer() || value.is_number_unsigned();
    }
    if (type == "boolean") return value.is_boolean();
    if (type == "null") return value.is_null();
    return false;
}

// A URI from a schema, fit to quote in an error: short, and printable ASCII so
// that the reply is valid UTF-8 whatever bytes the schema holds.
std::string quotable_uri(const std::string& uri) {
    constexpr size_t max_length = 100;
    std::string quoted = uri.substr(0, max_length);
    for (char& c : quoted) {
        if (c < 0x20 || c > 0x7e) {
            c = '?';
        }
    }
    return uri.size() > max_length ? quoted + "..." : quoted;
}

// Refuses a "$schema" that names a dialect other than 2020-12, which is also
// what a schema without one gets, or draft-07.
void check_dialect(const mcp::json& schema, const std::string& path) {
    const auto found = schema.find("$schema");
    if (found == schema.end()) {
        return;
    }
    if (!found->is_string()) {
        throw validation_refused{path + " has invalid $schema schema"};
    }
    const auto& uri = found->get_ref<const std::string&>();
    std::string_view name = uri;
    if (!name.empty() && name.back() == '#') {
        name.remove_suffix(1);
    }
    const auto scheme_length = name.rfind("https://", 0) == 0 ? 8
                             : name.rfind("http://", 0) == 0  ? 7
                                                              : 0;
    name.remove_prefix(scheme_length);
    if (scheme_length == 0 || (name != "json-schema.org/draft/2020-12/schema" &&
                               name != "json-schema.org/draft-07/schema")) {
        throw validation_refused{
            path + " uses a JSON Schema dialect that is not supported: '" +
            quotable_uri(uri) + "'"};
    }
}

// Refuses a keyword whose own value is unusable. This runs for every schema
// object that is evaluated, before any of its keywords, so that neither the
// type of the value nor an earlier mismatch can hide a bad one from "not".
// Returns the compiled "pattern", if there is one.
std::optional<std::regex> check_keyword_values(const mcp::json& schema,
                                               const std::string& path) {
    const auto require = [&](const char* keyword, bool (*valid)(const mcp::json&)) {
        const auto found = schema.find(keyword);
        if (found != schema.end() && !valid(*found)) {
            throw validation_refused{path + " has invalid " + keyword + " schema"};
        }
    };

    // A draft-4 boolean "exclusiveMinimum" is refused here too.
    for (const char* keyword : {"minimum", "maximum", "exclusiveMinimum",
                                "exclusiveMaximum"}) {
        require(keyword, [](const mcp::json& v) { return v.is_number(); });
    }
    require("multipleOf", [](const mcp::json& v) {
        return v.is_number() && v.get<double>() > 0;
    });
    // Size bounds are non-negative integers, and 3.0 is one.
    for (const char* keyword : {"minLength", "maxLength", "minItems", "maxItems",
                                "minProperties", "maxProperties"}) {
        require(keyword, [](const mcp::json& v) {
            const double bound = v.is_number() ? v.get<double>() : -1;
            return bound >= 0 && std::trunc(bound) == bound;
        });
    }
    require("uniqueItems", [](const mcp::json& v) { return v.is_boolean(); });
    require("enum", [](const mcp::json& v) { return v.is_array() && !v.empty(); });
    require("allOf", [](const mcp::json& v) { return v.is_array(); });
    for (const char* keyword : {"anyOf", "oneOf"}) {
        require(keyword, [](const mcp::json& v) { return v.is_array() && !v.empty(); });
    }
    require("type", [](const mcp::json& v) {
        const auto is_name = [](const mcp::json& name) {
            return name.is_string() &&
                   is_schema_type_name(name.get_ref<const std::string&>());
        };
        return is_name(v) ||
               (v.is_array() && !v.empty() && std::all_of(v.begin(), v.end(), is_name));
    });
    require("properties", [](const mcp::json& v) { return v.is_object(); });
    require("additionalProperties", [](const mcp::json& v) {
        return v.is_boolean() || v.is_object();
    });

    require("dependentRequired", [](const mcp::json& v) {
        return v.is_object() && std::all_of(v.begin(), v.end(), [](const mcp::json& names) {
            return names.is_array() &&
                   std::all_of(names.begin(), names.end(), [](const mcp::json& name) {
                       return name.is_string();
                   });
        });
    });

    require("required", [](const mcp::json& v) { return v.is_array(); });
    if (schema.contains("required")) {
        for (const auto& required : schema["required"]) {
            if (!required.is_string()) {
                throw validation_refused{path + " has non-string required property"};
            }
        }
    }

    if (schema.contains("items")) {
        const auto& items = schema["items"];
        // draft-07 reads an array as one schema per position.
        if (items.is_array()) {
            throw validation_refused{path + " uses unsupported array-form 'items'"};
        }
        if (!items.is_boolean() && !items.is_object()) {
            throw validation_refused{path + " has an invalid JSON Schema"};
        }
    }

    if (!schema.contains("pattern")) {
        return std::nullopt;
    }
    if (schema["pattern"].is_string()) {
        try {
            return std::regex(schema["pattern"].get_ref<const std::string&>());
        } catch (const std::regex_error&) {
        }
    }
    throw validation_refused{path + " has invalid pattern schema"};
}

bool validate_size_constraint(const mcp::json& schema, const char* keyword,
                              size_t actual, bool minimum, const std::string& path,
                              const char* failure, std::string& error) {
    if (!schema.contains(keyword)) {
        return true;
    }
    const double limit = schema[keyword].get<double>();
    const auto size = static_cast<double>(actual);
    if (minimum ? size < limit : size > limit) {
        error = path + failure;
        return false;
    }
    return true;
}

bool validate_schema_combinators(const mcp::json& schema,
                                 const mcp::json& value,
                                 const std::string& path,
                                 std::string& error) {
    if (schema.contains("allOf")) {
        for (const auto& subschema : schema["allOf"]) {
            if (!validate_schema_type(subschema, value, path, error)) {
                return false;
            }
        }
    }

    if (schema.contains("anyOf")) {
        bool matched = false;
        // Every branch is checked, even after a match, so that one which
        // cannot be evaluated is refused wherever it sits in the list.
        for (const auto& subschema : schema["anyOf"]) {
            std::string ignored;
            if (validate_schema_type(subschema, value, path, ignored)) {
                matched = true;
            }
        }
        if (!matched) {
            error = path + " must match at least one anyOf schema";
            return false;
        }
    }

    if (schema.contains("oneOf")) {
        size_t matches = 0;
        for (const auto& subschema : schema["oneOf"]) {
            std::string ignored;
            if (validate_schema_type(subschema, value, path, ignored)) {
                ++matches;
            }
        }
        if (matches != 1) {
            error = path + " must match exactly one oneOf schema";
            return false;
        }
    }

    if (schema.contains("not")) {
        std::string ignored;
        if (validate_schema_type(schema["not"], value, path, ignored)) {
            error = path + " matches a forbidden schema";
            return false;
        }
    }

    return true;
}

bool validate_object_schema(const mcp::json& schema,
                            const mcp::json& value,
                            const std::string& path,
                            std::string& error) {
    if (!value.is_object()) {
        error = path + " must be an object";
        return false;
    }

    if (!validate_size_constraint(schema, "minProperties", value.size(), true, path,
                                  " has too few properties", error) ||
        !validate_size_constraint(schema, "maxProperties", value.size(), false, path,
                                  " has too many properties", error)) {
        return false;
    }

    if (schema.contains("required")) {
        for (const auto& required : schema["required"]) {
            const auto key = required.get<std::string>();
            if (!value.contains(key)) {
                error = "Missing required parameter '" + key + "'";
                return false;
            }
        }
    }

    if (schema.contains("dependentRequired")) {
        for (const auto& [key, names] : schema["dependentRequired"].items()) {
            if (!value.contains(key)) {
                continue;
            }
            for (const auto& name : names) {
                const auto needed = name.get<std::string>();
                if (!value.contains(needed)) {
                    error = "Missing required parameter '" + needed +
                            "' (required with '" + key + "')";
                    return false;
                }
            }
        }
    }

    if (schema.contains("properties")) {
        const auto& properties = schema["properties"];
        for (const auto& [key, property_schema] : properties.items()) {
            if (!value.contains(key)) {
                continue;
            }
            if (!validate_schema_type(property_schema, value[key], path + "." + key, error)) {
                return false;
            }
        }
    }

    if (schema.contains("additionalProperties")) {
        const auto& additional = schema["additionalProperties"];
        for (const auto& [key, item] : value.items()) {
            const bool declared = schema.contains("properties") &&
                                  schema["properties"].contains(key);
            if (declared) {
                continue;
            }
            if (additional.is_boolean() && !additional.get<bool>()) {
                error = "Unexpected parameter '" + key + "'";
                return false;
            }
            if (additional.is_object() &&
                !validate_schema_type(additional, item, path + "." + key, error)) {
                return false;
            }
        }
    }

    return true;
}

bool validate_schema_type(const mcp::json& schema,
                          const mcp::json& value,
                          const std::string& path,
                          std::string& error) {
    if (schema.is_boolean()) {
        if (schema.get<bool>()) {
            return true;
        }
        error = path + " is not allowed";
        return false;
    }
    if (!schema.is_object()) {
        throw validation_refused{path + " has an invalid JSON Schema"};
    }

    // First, so that another dialect is reported as such, not by its keywords.
    check_dialect(schema, path);

    // Keywords of 2020-12, draft-07 ("dependencies") and 2019-09
    // ("$recursiveRef") that constrain values and are not implemented.
    static const std::array<const char*, 16> unsupported_keywords = {
        "$ref", "$dynamicRef", "$recursiveRef", "contains", "dependencies",
        "dependentSchemas", "else", "if", "maxContains", "minContains",
        "patternProperties", "prefixItems", "propertyNames", "then",
        "unevaluatedItems", "unevaluatedProperties"
    };
    for (const char* keyword : unsupported_keywords) {
        if (schema.contains(keyword)) {
            throw validation_refused{
                path + " uses unsupported JSON Schema keyword '" + keyword + "'"};
        }
    }

    const auto pattern = check_keyword_values(schema, path);

    if (schema.contains("const") && value != schema["const"]) {
        error = path + " must equal the schema's const value";
        return false;
    }
    if (schema.contains("enum")) {
        bool matched = false;
        for (const auto& candidate : schema["enum"]) {
            if (candidate == value) {
                matched = true;
                break;
            }
        }
        if (!matched) {
            error = path + " must be one of the allowed values";
            return false;
        }
    }

    if (!validate_schema_combinators(schema, value, path, error)) {
        return false;
    }

    if (schema.contains("type")) {
        const auto& type = schema["type"];
        if (type.is_string()) {
            const auto expected_type = type.get<std::string>();
            if (!schema_type_matches(expected_type, value)) {
                error = path + " must be of type '" + expected_type + "'";
                return false;
            }
        } else if (std::none_of(type.begin(), type.end(), [&](const mcp::json& name) {
                       return schema_type_matches(name.get<std::string>(), value);
                   })) {
            error = path + " has the wrong type";
            return false;
        }
    }

    if (value.is_object()) {
        return validate_object_schema(schema, value, path, error);
    }

    if (value.is_array()) {
        if (!validate_size_constraint(schema, "minItems", value.size(), true, path,
                                      " has too few items", error) ||
            !validate_size_constraint(schema, "maxItems", value.size(), false, path,
                                      " has too many items", error)) {
            return false;
        }
        if (schema.value("uniqueItems", false)) {
            for (size_t i = 0; i < value.size(); ++i) {
                for (size_t j = i + 1; j < value.size(); ++j) {
                    if (value[i] == value[j]) {
                        error = path + " must contain unique items";
                        return false;
                    }
                }
            }
        }
        if (schema.contains("items")) {
            for (size_t i = 0; i < value.size(); ++i) {
                if (!validate_schema_type(schema["items"], value[i],
                                          path + "[" + std::to_string(i) + "]", error)) {
                    return false;
                }
            }
        }
        return true;
    }

    if (value.is_string()) {
        const auto string_value = value.get<std::string>();
        const size_t length = utf8_code_point_count(string_value);
        if (!validate_size_constraint(schema, "minLength", length, true, path,
                                      " is too short", error) ||
            !validate_size_constraint(schema, "maxLength", length, false, path,
                                      " is too long", error)) {
            return false;
        }
        if (pattern) {
            // libstdc++ matches recursively, so a long enough input overflows
            // the stack. Refuse it before std::regex sees it.
            if (string_value.size() > MCP_MAX_PATTERN_LENGTH) {
                throw validation_refused{
                    path + " is too long to check against the required pattern (limit " +
                    std::to_string(MCP_MAX_PATTERN_LENGTH) + " bytes)"};
            }
            try {
                if (!std::regex_search(string_value, *pattern)) {
                    error = path + " does not match the required pattern";
                    return false;
                }
            } catch (const std::regex_error&) {
                throw validation_refused{path + " has invalid pattern schema"};
            }
        }
        return true;
    }

    if (value.is_number()) {
        const double number = value.get<double>();
        if (schema.contains("minimum") &&
            number < schema["minimum"].get<double>()) {
            error = path + " is below the minimum";
            return false;
        }
        if (schema.contains("maximum") &&
            number > schema["maximum"].get<double>()) {
            error = path + " is above the maximum";
            return false;
        }
        if (schema.contains("exclusiveMinimum") &&
            number <= schema["exclusiveMinimum"].get<double>()) {
            error = path + " must be greater than the exclusive minimum";
            return false;
        }
        if (schema.contains("exclusiveMaximum") &&
            number >= schema["exclusiveMaximum"].get<double>()) {
            error = path + " must be less than the exclusive maximum";
            return false;
        }
        if (schema.contains("multipleOf")) {
            const double divisor = schema["multipleOf"].get<double>();
            if (std::abs(std::remainder(number, divisor)) >
                1e-9 * std::max(1.0, std::abs(number))) {
                error = path + " must be a multiple of the configured value";
                return false;
            }
        }
    }

    return true;
}

}  // namespace

namespace detail {

bool validate_tool_arguments(const mcp::json& schema,
                             const mcp::json& args,
                             std::string& error) {
    try {
        return validate_schema_type(schema, args, "arguments", error);
    } catch (const validation_refused& refused) {
        error = refused.message;
        return false;
    }
}

}  // namespace detail

}  // namespace mcp
