// Compile-only check: the public header must build for a project that
// compiles the library sources with its own build system and does not define
// the tuning macros the library's CMake normally passes. This file is built
// as an object library and never linked into a binary, so its view of the
// defaults cannot conflict with the configured values used elsewhere.
#undef MCP_MAX_SESSIONS
#undef MCP_SESSION_TIMEOUT
#undef MCP_SSE_KEEPALIVE_MS
#undef MCP_MAX_PATTERN_LENGTH

#include "mcp_server.h"

static_assert(MCP_MAX_SESSIONS == 64, "fallback matches the CMake default");
static_assert(MCP_SESSION_TIMEOUT == 300, "fallback matches the CMake default");
static_assert(MCP_SSE_KEEPALIVE_MS == 30000, "fallback matches the CMake default");
static_assert(MCP_MAX_PATTERN_LENGTH == 1024, "fallback matches the CMake default");
