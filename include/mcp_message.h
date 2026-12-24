/**
 * @file mcp_message.h
 * @brief Core definitions for the Model Context Protocol (MCP) framework
 *
 * This file contains the core structures and definitions for the MCP protocol.
 * Implements the 2025-03-26 protocol specification.
 */

#ifndef MCP_MESSAGE_H
#define MCP_MESSAGE_H

#include <algorithm>
#include <atomic>
#include <exception>
#include <string>
#include <vector>
#include <map>
#include <functional>
#include <memory>
#include <stdexcept>

// Include the JSON library for parsing and generating JSON
#include "json.hpp"

namespace mcp {

// Use the nlohmann json library
using json = nlohmann::ordered_json;

// Latest MCP protocol version this implementation supports.
constexpr const char* LATEST_MCP_VERSION = "2025-11-25";

// All MCP protocol versions accepted during initialize negotiation,
// newest-first. Order is significant for negotiation logging only.
inline const std::vector<std::string>& supported_mcp_versions() {
    static const std::vector<std::string> versions = {
        "2025-11-25",
        "2025-06-18",
        "2025-03-26",
    };
    return versions;
}

inline bool is_supported_version(const std::string& version) {
    if (version.empty()) return false;
    const auto& v = supported_mcp_versions();
    return std::find(v.begin(), v.end(), version) != v.end();
}

// The 2026-07-28 revision keeps its versions apart from the legacy list
// above: legacy versions are negotiated through initialize, modern ones are
// declared in each request's _meta, and the two lists answer different
// questions. Kept separate so neither path can pick up the other's entries
// by accident.
inline const std::vector<std::string>& modern_mcp_versions() {
    static const std::vector<std::string> versions = {
        "2026-07-28",
    };
    return versions;
}

inline bool is_modern_version(const std::string& version) {
    const auto& v = modern_mcp_versions();
    return std::find(v.begin(), v.end(), version) != v.end();
}

// Which protocol eras a server speaks. Legacy clients negotiate through
// initialize; modern ones declare their state in each request's _meta and
// are served statelessly. "both" serves the two concurrently on one
// endpoint: routing reacts only to modern _meta, so a legacy client never
// sees the difference.
enum class protocol_eras { legacy, modern, both };

// The versions a server in the given era supports: the modern ones first,
// then the legacy list when the era includes it (newest first). This is the
// one list server/discover reports and the one -32022 offers in its data,
// so a client probing either place gets the same answer.
inline std::vector<std::string> supported_mcp_versions(protocol_eras era) {
    std::vector<std::string> versions;
    if (era != protocol_eras::legacy) {
        const auto& modern = modern_mcp_versions();
        versions.insert(versions.end(), modern.begin(), modern.end());
    }
    if (era != protocol_eras::modern) {
        const auto& legacy = supported_mcp_versions();
        versions.insert(versions.end(), legacy.begin(), legacy.end());
    }
    return versions;
}

// True when JSON text nests objects and arrays deeper than `limit` levels.
// It scans the bytes once and parses nothing, so a server can refuse such text
// before json::parse: nlohmann's copy and dump recurse once per level, and a
// few KB nested a few thousand deep end a worker thread's stack. Brackets
// inside strings do not count; malformed text is left for the parser to
// refuse.
inline bool json_nesting_exceeds(const std::string& text, size_t limit) {
    size_t depth = 0;
    bool in_string = false;
    bool escaped = false;
    for (const char c : text) {
        if (in_string) {
            if (escaped) {
                escaped = false;
            } else if (c == '\\') {
                escaped = true;
            } else if (c == '"') {
                in_string = false;
            }
        } else if (c == '"') {
            in_string = true;
        } else if (c == '[' || c == '{') {
            if (++depth > limit) return true;
        } else if ((c == ']' || c == '}') && depth > 0) {
            --depth;
        }
    }
    return false;
}

// Backward-compat alias. Prefer LATEST_MCP_VERSION in new code.
constexpr const char* MCP_VERSION = LATEST_MCP_VERSION;

// MCP error codes (JSON-RPC 2.0 standard codes)
enum class error_code {
    parse_error = -32700,           // Invalid JSON
    invalid_request = -32600,       // Invalid Request object
    method_not_found = -32601,      // Method not found
    invalid_params = -32602,        // Invalid method parameters
    internal_error = -32603,        // Internal JSON-RPC error
    server_error_start = -32000,    // Server error start
    server_error_end = -32099,      // Server error end

    // The 2026-07-28 named codes. The -32020..-32099 range is reserved for
    // MCP, and only these three are defined so far; no other code in the
    // range may be emitted. (-32002 resource-not-found and -32042 are
    // retired with the older revisions: resource not found is -32602.)
    header_mismatch = -32020,                    // Modern HTTP header mismatch
    missing_required_client_capability = -32021, // A capability the processing needs is undeclared
    unsupported_protocol_version = -32022        // A _meta version the server does not serve
};

// MCP exception class
class mcp_exception : public std::runtime_error {
public:
    mcp_exception(error_code code, const std::string& message)
        : std::runtime_error(message), code_(code) {}

    // With an error data payload: the schema-defined shapes for the modern
    // codes ride in `data` and reach the client untouched. A null payload
    // attaches nothing, exactly like the two-argument form.
    mcp_exception(error_code code, const std::string& message, json data)
        : std::runtime_error(message), code_(code), data_(std::move(data)) {}

    error_code code() const { return code_; }

    // The payload attached to this exception, or null when it carries none.
    const json& data() const { return data_; }

private:
    error_code code_;
    json data_;
};

// Thrown by a tool, prompt or resource handler to ask the client for more
// input before the request can be completed (2026-07-28 multi-round-trip
// requests). The client retries the request with its answers, which the
// handler reads from request_context::input_responses.
//
// input_requests maps application-chosen keys to
// {"method": ..., "params": ...} objects, the method being
// elicitation/create, sampling/createMessage or roots/list; null or empty
// asks for nothing. state is handed back, verified, as
// request_context::request_state on the retry; null sends none. At least one
// of the two must be present.
//
// Only tools/call, resources/read and prompts/get of a 2026-07-28 request can
// ask. It is not an mcp_exception: a handler's catch (const std::exception&)
// around the throw would swallow it.
class input_required : public std::exception {
public:
    explicit input_required(json input_requests, json state = nullptr)
        : input_requests_(std::move(input_requests)), state_(std::move(state)) {}

    const json& input_requests() const noexcept { return input_requests_; }
    const json& state() const noexcept { return state_; }
    const char* what() const noexcept override { return "input required"; }

private:
    json input_requests_;
    json state_;
};

// The data shapes the 2026-07-28 schema defines for the modern error codes,
// built in one place so the server and its tests cannot drift apart.

// UnsupportedProtocolVersionError: the versions the server does serve, plus
// the requested version echoed back for the client's diagnostics.
inline json unsupported_protocol_version_data(const std::vector<std::string>& supported,
                                              const std::string& requested) {
    return json{{"supported", supported}, {"requested", requested}};
}

// MissingRequiredClientCapabilityError: the capabilities the request's
// processing needs but its _meta did not declare.
inline json missing_required_client_capability_data(const json& required_capabilities) {
    return json{{"requiredCapabilities", required_capabilities}};
}

// JSON-RPC 2.0 Request
struct request {
    std::string jsonrpc = "2.0";
    json id;
    std::string method;
    json params;
    
    // Create a request
    static request create(const std::string& method, const json& params = json::object()) {
        request req;
        req.jsonrpc = "2.0";
        req.id = generate_id();
        req.method = method;
        req.params = params;
        return req;
    }
    
    // Create a request with a specific ID
    static request create_with_id(const json& id, const std::string& method, const json& params = json::object()) {
        request req;
        req.jsonrpc = "2.0";
        req.id = id;
        req.method = method;
        req.params = params;
        return req;
    }
    
    // Create a notification (no response expected)
    static request create_notification(const std::string& method, const json& params = json::object()) {
        request req;
        req.jsonrpc = "2.0";
        req.id = nullptr;
        req.method = "notifications/" + method;
        req.params = params;
        return req;
    }
    
    // Check if this is a notification
    bool is_notification() const {
        return id.is_null();
    }
    
    // Convert to JSON
    json to_json() const {
        json j = {
            {"jsonrpc", jsonrpc},
            {"method", method}
        };
        
        if (!params.empty()) {
            j["params"] = params;
        }
        
        if (!is_notification()) {
            j["id"] = id;
        }
        
        return j;
    }

    static request from_json(const json& j) {
        request req;
        req.jsonrpc = j.value("jsonrpc", "2.0");
        req.id = j.contains("id") ? j["id"] : json(nullptr);
        req.method = j.value("method", "");
        req.params = j.contains("params") ? j["params"] : json::object();
        return req;
    }
    
private:
    // Generate a unique ID
    static json generate_id() {
        static std::atomic<int> next_id{1};
        return next_id.fetch_add(1, std::memory_order_relaxed);
    }
};

// JSON-RPC 2.0 Response
struct response {
    std::string jsonrpc = "2.0";
    json id;
    json result;
    json error;
    
    // Create a success response
    static response create_success(const json& req_id, const json& result_data = json::object()) {
        response res;
        res.jsonrpc = "2.0";
        res.id = req_id;
        res.result = result_data;
        return res;
    }
    
    // Create an error response
    static response create_error(const json& req_id, error_code code, const std::string& message, const json& data = json::object()) {
        response res;
        res.jsonrpc = "2.0";
        res.id = req_id;
        res.error = {
            {"code", static_cast<int>(code)},
            {"message", message}
        };
        
        if (!data.empty()) {
            res.error["data"] = data;
        }
        
        return res;
    }
    
    // Check if this is an error response
    bool is_error() const {
        return !error.empty();
    }
    
    // Convert to JSON
    json to_json() const {
        json j = {
            {"jsonrpc", jsonrpc},
            {"id", id}
        };
        
        if (is_error()) {
            j["error"] = error;
        } else {
            j["result"] = result;
        }
        
        return j;
    }

    static response from_json(const json& j) {
        response res;
        res.jsonrpc = j.value("jsonrpc", "2.0");
        res.id = j.contains("id") ? j["id"] : json(nullptr);
        if (j.contains("result")) res.result = j["result"];
        if (j.contains("error")) res.error = j["error"];
        return res;
    }
};

} // namespace mcp

#endif // MCP_MESSAGE_H