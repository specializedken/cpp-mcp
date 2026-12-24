/**
 * @file mcp_server_schema.cpp
 * @brief Checks tool arguments against a tool's input schema.
 */

#include "mcp_server_internal.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <regex>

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

bool validate_size_constraint(const mcp::json& schema, const char* keyword,
                              size_t actual, bool minimum, const std::string& path,
                              const char* failure, std::string& error) {
    if (!schema.contains(keyword)) {
        return true;
    }
    // JSON Schema bounds are non-negative integers, and 3.0 is one. A bound
    // that is not one fails closed rather than going silently unenforced.
    const auto& bound = schema[keyword];
    const double limit = bound.is_number() ? bound.get<double>() : -1;
    if (limit < 0 || std::trunc(limit) != limit) {
        throw validation_refused{path + " has invalid " + keyword + " schema"};
    }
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
        if (!schema["allOf"].is_array()) {
            throw validation_refused{path + " has invalid allOf schema"};
        }
        for (const auto& subschema : schema["allOf"]) {
            if (!validate_schema_type(subschema, value, path, error)) {
                return false;
            }
        }
    }

    if (schema.contains("anyOf")) {
        if (!schema["anyOf"].is_array() || schema["anyOf"].empty()) {
            throw validation_refused{path + " has invalid anyOf schema"};
        }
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
        if (!schema["oneOf"].is_array() || schema["oneOf"].empty()) {
            throw validation_refused{path + " has invalid oneOf schema"};
        }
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

    if (schema.contains("required") && !schema["required"].is_array()) {
        throw validation_refused{path + " has invalid required schema"};
    }
    if (schema.contains("required")) {
        // The whole list first: a missing property must not hide a bad entry.
        for (const auto& required : schema["required"]) {
            if (!required.is_string()) {
                throw validation_refused{path + " has non-string required property"};
            }
        }
        for (const auto& required : schema["required"]) {
            const auto key = required.get<std::string>();
            if (!value.contains(key)) {
                error = "Missing required parameter '" + key + "'";
                return false;
            }
        }
    }

    if (schema.contains("properties") && !schema["properties"].is_object()) {
        throw validation_refused{path + " has invalid properties schema"};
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
        if (!additional.is_boolean() && !additional.is_object()) {
            throw validation_refused{path + " has invalid additionalProperties schema"};
        }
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

    static const std::array<const char*, 13> unsupported_keywords = {
        "$ref", "$dynamicRef", "contains", "dependentSchemas", "else", "if",
        "maxContains", "minContains", "patternProperties", "prefixItems",
        "propertyNames", "then", "unevaluatedProperties"
    };
    for (const char* keyword : unsupported_keywords) {
        if (schema.contains(keyword)) {
            throw validation_refused{
                path + " uses unsupported JSON Schema keyword '" + keyword + "'"};
        }
    }

    if (schema.contains("const") && value != schema["const"]) {
        error = path + " must equal the schema's const value";
        return false;
    }
    if (schema.contains("enum")) {
        if (!schema["enum"].is_array() || schema["enum"].empty()) {
            throw validation_refused{path + " has invalid enum schema"};
        }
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
        bool matched = false;
        if (schema["type"].is_string()) {
            const auto expected_type = schema["type"].get<std::string>();
            if (!is_schema_type_name(expected_type)) {
                throw validation_refused{path + " has invalid type schema"};
            }
            matched = schema_type_matches(expected_type, value);
            if (!matched) {
                error = path + " must be of type '" + expected_type + "'";
                return false;
            }
        } else if (schema["type"].is_array() && !schema["type"].empty()) {
            for (const auto& type : schema["type"]) {
                if (!type.is_string() ||
                    !is_schema_type_name(type.get_ref<const std::string&>())) {
                    throw validation_refused{path + " has invalid type schema"};
                }
                if (schema_type_matches(type.get<std::string>(), value)) {
                    matched = true;
                }
            }
        } else {
            throw validation_refused{path + " has invalid type schema"};
        }
        if (!matched) {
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
        if (schema.contains("uniqueItems") && !schema["uniqueItems"].is_boolean()) {
            throw validation_refused{path + " has invalid uniqueItems schema"};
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
        if (schema.contains("pattern")) {
            if (!schema["pattern"].is_string()) {
                throw validation_refused{path + " has invalid pattern schema"};
            }
            // libstdc++ matches recursively, so a long enough input overflows
            // the stack. Refuse it before std::regex sees it.
            if (string_value.size() > MCP_MAX_PATTERN_LENGTH) {
                throw validation_refused{
                    path + " is too long to check against the required pattern (limit " +
                    std::to_string(MCP_MAX_PATTERN_LENGTH) + " bytes)"};
            }
            try {
                const std::regex pattern(schema["pattern"].get<std::string>());
                if (!std::regex_search(string_value, pattern)) {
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
        if (schema.contains("minimum") && schema["minimum"].is_number() &&
            number < schema["minimum"].get<double>()) {
            error = path + " is below the minimum";
            return false;
        }
        if (schema.contains("maximum") && schema["maximum"].is_number() &&
            number > schema["maximum"].get<double>()) {
            error = path + " is above the maximum";
            return false;
        }
        if (schema.contains("exclusiveMinimum") && schema["exclusiveMinimum"].is_number() &&
            number <= schema["exclusiveMinimum"].get<double>()) {
            error = path + " must be greater than the exclusive minimum";
            return false;
        }
        if (schema.contains("exclusiveMaximum") && schema["exclusiveMaximum"].is_number() &&
            number >= schema["exclusiveMaximum"].get<double>()) {
            error = path + " must be less than the exclusive maximum";
            return false;
        }
        if (schema.contains("multipleOf") && schema["multipleOf"].is_number()) {
            const double divisor = schema["multipleOf"].get<double>();
            if (divisor <= 0.0) {
                throw validation_refused{
                    path + " must be a multiple of the configured value"};
            }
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
