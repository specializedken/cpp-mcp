/**
 * @file mcp_mrtr.h
 * @brief Internals of multi-round-trip requests (2026-07-28).
 *
 * Not installed. The checks on what a retried request carries and on what an
 * input_required result sends live here, apart from the dispatch code.
 */

#ifndef MCP_MRTR_H
#define MCP_MRTR_H

#include <string>

#include "mcp_message.h"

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

}  // namespace detail
}  // namespace mcp

#endif  // MCP_MRTR_H
