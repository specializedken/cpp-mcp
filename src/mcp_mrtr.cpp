/**
 * @file mcp_mrtr.cpp
 * @brief Internals of multi-round-trip requests (2026-07-28).
 */

#include "mcp_mrtr.h"

#include "mcp_server.h"

namespace mcp {
namespace detail {

const char* const kInputUnsupportedMessage =
    "The client's protocol version does not support input requests";
const char* const kInvalidStateMessage = "Invalid or expired requestState";

bool allows_input_required(const std::string& method) {
    return method == "tools/call" || method == "resources/read" ||
           method == "prompts/get";
}

void read_input_responses(const json& params, request_context& ctx) {
    if (!params.is_object()) {
        return;
    }
    const auto responses = params.find("inputResponses");
    if (responses != params.end()) {
        bool valid = responses->is_object();
        if (valid) {
            for (const auto& response : *responses) {
                valid = valid && response.is_object();
            }
        }
        if (!valid) {
            throw mcp_exception(error_code::invalid_params,
                                "Invalid inputResponses: expected an object of objects");
        }
        ctx.input_responses = *responses;
        ctx.is_retry = true;
    }
    if (params.contains("requestState")) {
        ctx.is_retry = true;
    }
}

namespace {

[[noreturn]] void bad_request(const std::string& key, const std::string& why) {
    throw mcp_exception(error_code::internal_error,
                        "Invalid input request '" + key + "': " + why);
}

// A capability is declared when its value is an object.
bool declares(const json& capabilities, const char* name) {
    return capabilities.is_object() && capabilities.contains(name) &&
           capabilities[name].is_object();
}

bool has_string(const json& object, const char* name) {
    return object.contains(name) && object[name].is_string();
}

void check_elicitation(const std::string& key, const json& params,
                       const json& capabilities, json& missing) {
    if (!has_string(params, "message")) {
        bad_request(key, "elicitation needs a string 'message'");
    }
    std::string mode = "form";
    if (params.contains("mode")) {
        if (!has_string(params, "mode")) {
            bad_request(key, "'mode' must be \"form\" or \"url\"");
        }
        mode = params["mode"].get<std::string>();
    }
    if (mode == "form") {
        if (!params.contains("requestedSchema") || !params["requestedSchema"].is_object()) {
            bad_request(key, "form elicitation needs an object 'requestedSchema'");
        }
    } else if (mode == "url") {
        if (!has_string(params, "url")) {
            bad_request(key, "url elicitation needs a string 'url'");
        }
    } else {
        bad_request(key, "'mode' must be \"form\" or \"url\"");
    }

    bool declared = false;
    if (declares(capabilities, "elicitation")) {
        const json& elicitation = capabilities["elicitation"];
        // An elicitation capability naming neither mode means form only.
        declared = declares(elicitation, mode.c_str()) ||
                   (mode == "form" && !elicitation.contains("form") &&
                    !elicitation.contains("url"));
    }
    if (!declared) {
        missing["elicitation"][mode] = json::object();
    }
}

void check_sampling(const std::string& key, const json& params,
                    const json& capabilities, json& missing) {
    if (!params.contains("messages") || !params["messages"].is_array()) {
        bad_request(key, "sampling needs an array 'messages'");
    }
    if (!params.contains("maxTokens") || !params["maxTokens"].is_number()) {
        bad_request(key, "sampling needs a number 'maxTokens'");
    }

    const bool declared = declares(capabilities, "sampling");
    const auto require = [&](const char* sub) {
        if (!declared || !declares(capabilities["sampling"], sub)) {
            missing["sampling"][sub] = json::object();
        }
    };
    if (params.contains("tools") || params.contains("toolChoice")) {
        require("tools");
    }
    if (params.contains("includeContext") && params["includeContext"] != "none") {
        require("context");
    }
    if (!declared && !missing.contains("sampling")) {
        missing["sampling"] = json::object();
    }
}

}  // namespace

json checked_input_requests(const json& requests, const json& capabilities) {
    if (requests.is_null()) {
        return json::object();
    }
    if (!requests.is_object()) {
        throw mcp_exception(error_code::internal_error,
                            "input_requests must be an object");
    }

    json missing = json::object();
    for (const auto& item : requests.items()) {
        const std::string& key = item.key();
        const json& request = item.value();
        if (!request.is_object() || !has_string(request, "method")) {
            bad_request(key, "expected an object with a string 'method'");
        }
        const std::string method = request["method"].get<std::string>();
        if (request.contains("params") && !request["params"].is_object()) {
            bad_request(key, "'params' must be an object");
        }
        if (method == "roots/list") {
            if (!declares(capabilities, "roots")) {
                missing["roots"] = json::object();
            }
            continue;
        }
        if (method != "elicitation/create" && method != "sampling/createMessage") {
            bad_request(key, "unknown method '" + method + "'");
        }
        if (!request.contains("params")) {
            bad_request(key, "'params' is required");
        }
        if (method == "elicitation/create") {
            check_elicitation(key, request["params"], capabilities, missing);
        } else {
            check_sampling(key, request["params"], capabilities, missing);
        }
    }

    if (!missing.empty()) {
        throw mcp_exception(error_code::missing_required_client_capability,
                            "Missing required client capability",
                            missing_required_client_capability_data(missing));
    }
    return requests;
}

}  // namespace detail
}  // namespace mcp
