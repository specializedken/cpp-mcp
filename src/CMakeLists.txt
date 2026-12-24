set(TARGET mcp)

add_library(${TARGET} STATIC
    ../include/mcp_client.h
    mcp_message.cpp
    ../include/mcp_message.h
    ../include/mcp_request_state.h
    mcp_mrtr.cpp
    mcp_request_state.cpp
    mcp_mrtr.h
    mcp_resource.cpp
    ../include/mcp_resource.h
    mcp_server.cpp
    mcp_server_dispatch.cpp
    mcp_server_http.cpp
    mcp_server_http_access.cpp
    mcp_server_internal.cpp
    mcp_server_internal.h
    mcp_server_legacy_sse.cpp
    mcp_server_messaging.cpp
    mcp_server_mirrored_headers.cpp
    mcp_server_registry.cpp
    mcp_server_schema.cpp
    mcp_server_sessions.cpp
    mcp_server_stdio.cpp
    mcp_server_subscriptions.cpp
    ../include/mcp_server.h
    mcp_tool.cpp
    ../include/mcp_tool.h
    mcp_stdio_client.cpp
    ../include/mcp_stdio_client.h
    mcp_sse_client.cpp
    ../include/mcp_sse_client.h
)

# Defaults when included as a subdirectory without the top-level CMakeLists.txt
if(NOT DEFINED MCP_MAX_SESSIONS)
    set(MCP_MAX_SESSIONS 64)
endif()
if(NOT DEFINED MCP_SESSION_TIMEOUT)
    set(MCP_SESSION_TIMEOUT 300)
endif()
if(NOT DEFINED MCP_SSE_KEEPALIVE_MS)
    set(MCP_SSE_KEEPALIVE_MS 30000)
endif()
if(NOT DEFINED MCP_MAX_PATTERN_LENGTH)
    set(MCP_MAX_PATTERN_LENGTH 1024)
endif()

target_include_directories(${TARGET} PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/../include
    ${CMAKE_CURRENT_SOURCE_DIR}/../common
)

target_compile_definitions(${TARGET} PUBLIC
    MCP_MAX_SESSIONS=${MCP_MAX_SESSIONS}
    MCP_SESSION_TIMEOUT=${MCP_SESSION_TIMEOUT}
    MCP_SSE_KEEPALIVE_MS=${MCP_SSE_KEEPALIVE_MS}
    MCP_MAX_PATTERN_LENGTH=${MCP_MAX_PATTERN_LENGTH}
)

target_link_libraries(${TARGET} PUBLIC ${CMAKE_THREAD_LIBS_INIT})

# If OpenSSL is found, link the OpenSSL libraries
if(OPENSSL_FOUND)
    target_link_libraries(${TARGET} PUBLIC ${OPENSSL_LIBRARIES})
endif()
