/**
 * @file mcp_mrtr.cpp
 * @brief Internals of multi-round-trip requests (2026-07-28).
 */

#include "mcp_mrtr.h"

#include "mcp_server.h"

#ifdef MCP_SSL
#include <openssl/evp.h>
#endif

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

#ifdef MCP_SSL
std::string sha256_hex(const std::string& data) {
    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned int size = 0;
    if (EVP_Digest(data.data(), data.size(), digest, &size, EVP_sha256(), nullptr) != 1) {
        throw std::runtime_error("SHA-256 failed");
    }
    static const char* const digits = "0123456789abcdef";
    std::string out;
    out.reserve(size * 2);
    for (unsigned int i = 0; i < size; ++i) {
        out += digits[digest[i] >> 4];
        out += digits[digest[i] & 0x0f];
    }
    return out;
}
#endif

namespace {

constexpr int kStateVersion = 1;

const char* kind_name(state_caller::kind kind) {
    switch (kind) {
    case state_caller::kind::none:
        return "none";
    case state_caller::kind::principal:
        return "principal";
    case state_caller::kind::token:
        return "token";
    case state_caller::kind::unbindable:
        break;
    }
    return "unbindable";
}

// params without what a retry adds, keys sorted at every depth. json keeps
// the client's order; nlohmann::json sorts.
std::string canonical_params(const json& params) {
    json salient = params.is_object() ? params : json::object();
    salient.erase("_meta");
    salient.erase("inputResponses");
    salient.erase("requestState");
    return nlohmann::json(salient).dump();
}

// How the params are bound: their digest, or without OpenSSL themselves.
#ifdef MCP_SSL
constexpr const char* kParamsBinding = "sha256";
std::string bound_params(const json& params) { return sha256_hex(canonical_params(params)); }
#else
constexpr const char* kParamsBinding = "params";
std::string bound_params(const json& params) { return canonical_params(params); }
#endif

[[noreturn]] void cannot_seal(const std::string& why) {
    throw mcp_exception(error_code::internal_error,
                        "input_required carries a state " + why);
}

// One message for every cause, so a client learns nothing from the refusal.
[[noreturn]] void refuse_state(const char* cause) {
    LOG_WARNING("Refused requestState: ", cause);
    throw mcp_exception(error_code::invalid_params, kInvalidStateMessage);
}

const char* const kUnbindable =
    "the caller has a token and no principal, which needs a build with MCP_SSL";

}  // namespace

std::string seal_state(request_state_codec* codec, const state_binding& binding,
                       const json& value, unsigned int ttl_sec,
                       std::size_t max_bytes, std::size_t max_depth) {
    if (codec == nullptr) {
        cannot_seal("but configuration::request_state_codec is not set");
    }
    if (max_bytes == 0) {
        cannot_seal("but configuration::max_request_state_bytes is 0");
    }
    if (binding.caller.type == state_caller::kind::unbindable) {
        cannot_seal(std::string("but ") + kUnbindable);
    }

    std::string sealed;
    try {
        if (max_depth > 0 && json_nesting_exceeds(value.dump(), max_depth)) {
            cannot_seal("nested deeper than configuration::max_json_depth");
        }
        const json payload = {{"v", kStateVersion},
                              {"k", kind_name(binding.caller.type)},
                              {"sub", binding.caller.value},
                              {"exp", binding.now + static_cast<std::int64_t>(ttl_sec)},
                              {"m", binding.method},
                              {"b", kParamsBinding},
                              {"p", bound_params(binding.params)},
                              {"s", value}};
        sealed = codec->seal(payload.dump());
        // Anything but UTF-8 would be altered on its way out.
        static_cast<void>(json(sealed).dump());
    } catch (const mcp_exception&) {
        throw;
    } catch (const std::exception& e) {
        cannot_seal(std::string("that could not be sealed: ") + e.what());
    }
    if (sealed.empty()) {
        cannot_seal("and the codec returned nothing");
    }
    if (sealed.size() > max_bytes) {
        cannot_seal("of " + std::to_string(sealed.size()) +
                    " bytes, over configuration::max_request_state_bytes");
    }
    return sealed;
}

json open_state(request_state_codec* codec, const state_binding& binding,
                const json& sealed, std::size_t max_bytes, std::size_t max_depth) {
    if (!sealed.is_string()) {
        refuse_state("not a string");
    }
    if (codec == nullptr) {
        refuse_state("configuration::request_state_codec is not set");
    }
    const std::string& text = sealed.get_ref<const std::string&>();
    if (text.size() > max_bytes) {
        refuse_state("over configuration::max_request_state_bytes");
    }
    if (binding.caller.type == state_caller::kind::unbindable) {
        refuse_state(kUnbindable);
    }

    std::optional<std::string> payload;
    try {
        payload = codec->open(text);
    } catch (const std::exception&) {
        refuse_state("the codec threw");
    }
    if (!payload) {
        refuse_state("the codec did not open it");
    }
    // The application's value sits one level down.
    if (max_depth > 0 && json_nesting_exceeds(*payload, max_depth + 1)) {
        refuse_state("nested too deeply");
    }
    const json envelope = json::parse(*payload, nullptr, false);
    const auto holds = [&envelope](const char* name, const json& expected) {
        return envelope.contains(name) && envelope[name] == expected;
    };
    if (!envelope.is_object() || !holds("v", kStateVersion) || !envelope.contains("s") ||
        !envelope.contains("exp") || !envelope["exp"].is_number_integer()) {
        refuse_state("not a state of this format");
    }
    if (binding.now >= envelope["exp"].get<std::int64_t>()) {
        refuse_state("expired");
    }
    if (!holds("k", kind_name(binding.caller.type)) || !holds("sub", binding.caller.value)) {
        refuse_state("bound to another caller");
    }
    if (!holds("m", binding.method)) {
        refuse_state("bound to another method");
    }
    std::string params;
    try {
        params = bound_params(binding.params);
    } catch (const std::exception&) {
        refuse_state("the parameters could not be bound");
    }
    if (!holds("b", kParamsBinding) || !holds("p", params)) {
        refuse_state("bound to other parameters");
    }
    return envelope["s"];
}

}  // namespace detail
}  // namespace mcp
