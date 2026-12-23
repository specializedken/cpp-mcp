/**
 * @file mcp_server_internal.h
 * @brief What the server's source files share. Not installed.
 */

#ifndef MCP_SERVER_INTERNAL_H
#define MCP_SERVER_INTERNAL_H

#include <cstdint>
#include <map>
#include <string>
#include <string_view>

#include "mcp_server.h"

namespace mcp {
namespace detail {

// The reserved per-request _meta keys of the 2026-07-28 revision.
inline constexpr const char* kMetaProtocolVersion = "io.modelcontextprotocol/protocolVersion";
inline constexpr const char* kMetaClientCapabilities = "io.modelcontextprotocol/clientCapabilities";
inline constexpr const char* kMetaClientInfo = "io.modelcontextprotocol/clientInfo";
inline constexpr const char* kMetaLogLevel = "io.modelcontextprotocol/logLevel";
inline constexpr const char* kMetaServerInfo = "io.modelcontextprotocol/serverInfo";
inline constexpr const char* kMetaSubscriptionId = "io.modelcontextprotocol/subscriptionId";

// --- JSON-RPC messages

bool is_valid_jsonrpc_id(const json& id);
json request_id_or_null(const json& message);
// A message as text; invalid UTF-8 in it is replaced.
std::string wire(const json& message);
std::string sse_frame(const json& message);
// The message a client may see for an exception a handler threw.
std::string mcp_exception_message(const mcp_exception& exception,
                                  bool expose_error_details,
                                  const std::string& fallback);

// --- 2026-07-28

bool is_removed_modern_method(const std::string& method);
int modern_status_for(const json& result);
// The value of a header that mirrors a body field. False, with a reason, when
// it is malformed.
bool decode_mirrored_header(const std::string& raw, std::string& out,
                            std::string& reason);

// --- HTTP

bool content_type_is_json(const std::string& content_type);
void set_jsonrpc_error(httplib::Response& res, int status, const json& id,
                       error_code code, const std::string& message,
                       const json& data = json::object());

// --- Logging: client-supplied text and session ids, safe to print

std::string log_safe(std::string_view value);
std::string log_session(const std::string& session_id);

// --- Tools

bool validate_tool_arguments(const json& schema, const json& arguments,
                             std::string& error);

// --- Resources

// Whether uri matches the template, with the decoded captures in params.
bool match_uri_template(const std::string& tmpl, const std::string& uri,
                        std::map<std::string, std::string>& params);

// --- Time and threads

int64_t unix_now();

// Marks the current thread as running on a server's behalf for the scope's
// lifetime. Shutdown joins such threads, so stop() must know it is on one.
struct server_thread_scope {
    const server* previous;
    explicit server_thread_scope(const server* owner);
    ~server_thread_scope();
};

}  // namespace detail
}  // namespace mcp

#endif  // MCP_SERVER_INTERNAL_H
