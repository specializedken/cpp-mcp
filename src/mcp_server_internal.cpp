/**
 * @file mcp_server_internal.cpp
 * @brief Helpers shared by the server's source files.
 */

#include "mcp_server_internal.h"

#include <algorithm>
#include <cctype>
#include <sstream>

namespace mcp {

using namespace detail;

namespace detail {

// MCP request ids are strings or integers; a notification omits the id
// member entirely, so null is not a valid id.
bool is_valid_jsonrpc_id(const mcp::json& id) {
    return id.is_string() || id.is_number_integer() || id.is_number_unsigned();
}

mcp::json request_id_or_null(const mcp::json& message) {
    if (message.is_object() && message.contains("id") && is_valid_jsonrpc_id(message["id"])) {
        return message["id"];
    }
    return nullptr;
}

// Serializes a message for the wire. Host data can hold invalid UTF-8, and a
// plain dump() throws on it, which loses the whole reply.
std::string wire(const mcp::json& message) {
    return message.dump(-1, ' ', false, mcp::json::error_handler_t::replace);
}

// One SSE frame for a JSON-RPC message: the framing every stream sink uses
// for notifications and responses — the session dispatcher's queue, a
// streamed POST reply's queue.
std::string sse_frame(const mcp::json& message) {
    std::stringstream ss;
    ss << "event: message\r\ndata: " << wire(message) << "\r\n\r\n";
    return ss.str();
}

// Methods the 2026-07-28 revision removed from the core: sessions and the
// initialize handshake, ping, session logging, roots notifications, resource
// subscriptions (subscriptions/listen replaces them) and the tasks extension.
// A modern request for one of them gets -32601. The transport-level removals
// (the GET stream, Mcp-Session-Id) are the transport's concern, stage 9.
bool is_removed_modern_method(const std::string& method) {
    static const std::vector<std::string> removed = {
        "initialize", "notifications/initialized", "ping", "logging/setLevel",
        "notifications/roots/list_changed", "resources/subscribe",
        "resources/unsubscribe", "tasks/list", "tasks/result",
        "notifications/elicitation/complete"};
    return std::find(removed.begin(), removed.end(), method) != removed.end();
}

// The HTTP status of a modern reply that went through process_request: the
// protocol errors with a mandated status, and nothing else. A handler's own
// errors (a tool failure, invalid params, an internal error) stay 200, the
// same as the legacy path.
int modern_status_for(const mcp::json& result) {
    if (result.is_object() && result.contains("error") && result["error"].is_object() &&
        result["error"].contains("code") && result["error"]["code"].is_number_integer()) {
        const int code = result["error"]["code"].get<int>();
        if (code == static_cast<int>(mcp::error_code::header_mismatch) ||
            code == static_cast<int>(mcp::error_code::missing_required_client_capability) ||
            code == static_cast<int>(mcp::error_code::unsupported_protocol_version)) {
            return 400;
        }
        if (code == static_cast<int>(mcp::error_code::method_not_found)) {
            return 404;
        }
    }
    return 200;
}

void set_jsonrpc_error(httplib::Response& res,
                       int status,
                       const mcp::json& id,
                       mcp::error_code code,
                       const std::string& message,
                       const mcp::json& data) {
    res.status = status;
    res.set_content(wire(mcp::response::create_error(id, code, message, data).to_json()),
                    "application/json");
}

// Escape one request-derived string before it reaches the logs. Control
// characters (which could forge a log line or paint a terminal) become
// visible \xNN text, and anything past 256 bytes is cut with a marker naming
// the original length so one hostile argument cannot bloat a line. Valid
// UTF-8 above 0x7F is left alone: it is printable text, not a control code.
// The cap is applied to the escaped output in whole units, so neither a
// \xNN escape nor a multi-byte UTF-8 sequence is ever split.
std::string log_safe(std::string_view value) {
    static constexpr size_t kMaxLoggedBytes = 256;

    std::string out;
    out.reserve(kMaxLoggedBytes + 24);
    bool cut = false;

    for (size_t i = 0; i < value.size(); ++i) {
        const unsigned char c = static_cast<unsigned char>(value[i]);
        if (c < 0x20 || c == 0x7F) {
            // One \xNN unit, copied whole or not at all.
            if (out.size() + 4 > kMaxLoggedBytes) {
                cut = true;
                break;
            }
            static const char hex[] = "0123456789abcdef";
            out += '\\';
            out += 'x';
            out += hex[(c >> 4) & 0x0F];
            out += hex[c & 0x0F];
        } else if (c >= 0x80) {
            // Copy the whole UTF-8 sequence as one unit so a cut cannot
            // split it; an invalid lead byte simply travels on its own.
            size_t seq_len = 1;
            if ((c & 0xE0) == 0xC0) seq_len = 2;
            else if ((c & 0xF0) == 0xE0) seq_len = 3;
            else if ((c & 0xF8) == 0xF0) seq_len = 4;
            if (i + seq_len > value.size() || out.size() + seq_len > kMaxLoggedBytes) {
                cut = true;
                break;
            }
            out.append(value, i, seq_len);
            i += seq_len - 1;
        } else {
            if (out.size() + 1 > kMaxLoggedBytes) {
                cut = true;
                break;
            }
            out += static_cast<char>(c);
        }
    }

    if (cut) {
        out += "...(";
        out += std::to_string(value.size());
        out += " bytes)";
    }
    return out;
}

// Session ids are truncated for the logs: the first 8 characters plus an
// ellipsis. A log reader must not be able to lift a usable session id out of
// the logs; 8 hex characters are far short of a full UUID and still enough
// to correlate lines that refer to the same session. The truncated id also
// goes through log_safe so a crafted id cannot smuggle control characters.
std::string log_session(const std::string& session_id) {
    const std::string truncated =
        session_id.size() > 8 ? session_id.substr(0, 8) + "..." : session_id;
    return log_safe(truncated);
}

// True when a Content-Type header is exactly the application/json media
// type: parameters such as charset are allowed, and the case does not
// matter.
bool content_type_is_json(const std::string& content_type) {
    const auto semicolon = content_type.find(';');
    std::string media = content_type.substr(0, semicolon);
    const auto first = media.find_first_not_of(" \t");
    const auto last = media.find_last_not_of(" \t");
    if (first == std::string::npos) {
        return false;
    }
    media = media.substr(first, last - first + 1);
    for (char& c : media) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return media == "application/json";
}

std::string mcp_exception_message(const mcp::mcp_exception& exception,
                                  bool expose_error_details,
                                  const std::string& fallback) {
    if (exception.code() == mcp::error_code::internal_error &&
        !expose_error_details) {
        return fallback;
    }
    return exception.what();
}

int64_t unix_now() {
    return static_cast<int64_t>(
        std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
}

}  // namespace detail

}  // namespace mcp
