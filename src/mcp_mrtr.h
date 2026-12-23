/**
 * @file mcp_mrtr.h
 * @brief Internals of multi-round-trip requests (2026-07-28).
 *
 * Not installed. The checks on what a retried request carries and on what an
 * input_required result sends live here, apart from the dispatch code.
 */

#ifndef MCP_MRTR_H
#define MCP_MRTR_H

#include <cstddef>
#include <cstdint>
#include <string>

#include "mcp_message.h"
#include "mcp_request_state.h"

namespace mcp {

struct request_context;

namespace detail {

// What a legacy client is told when a handler asks for input.
extern const char* const kInputUnsupportedMessage;
// The one message for every requestState the server will not take.
extern const char* const kInvalidStateMessage;

// The requests that may end with input_required, and that may carry
// inputResponses and requestState.
bool allows_input_required(const std::string& method);

// Checks inputResponses in params and copies them into ctx, and marks a
// retried request. Throws mcp_exception(invalid_params).
void read_input_responses(const json& params, request_context& ctx);

// The inputRequests to send, checked for shape and against what the client
// declared. Empty when there is nothing to ask. Throws mcp_exception:
// internal_error for a handler's mistake, -32021 for a missing capability.
json checked_input_requests(const json& requests, const json& capabilities);

// What a state is bound to besides the application's value.
struct state_binding {
    const state_caller& caller;
    const std::string& method;
    const json& params;  // the whole params; the retry fields are left out
    std::int64_t now;    // unix seconds
};

// The requestState for value. Throws mcp_exception(internal_error) when it
// cannot be protected or would not be accepted back.
std::string seal_state(request_state_codec* codec, const state_binding& binding,
                       const json& value, unsigned int ttl_sec,
                       std::size_t max_bytes, std::size_t max_depth);

// The application's value back from params' requestState. Any failure logs its
// cause and throws mcp_exception(invalid_params, kInvalidStateMessage).
json open_state(request_state_codec* codec, const state_binding& binding,
                const json& sealed, std::size_t max_bytes, std::size_t max_depth);

#ifdef MCP_SSL
// Lowercase hex. Throws std::runtime_error if OpenSSL fails.
std::string sha256_hex(const std::string& data);
#endif

}  // namespace detail
}  // namespace mcp

#endif  // MCP_MRTR_H
