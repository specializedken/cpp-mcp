cmake_minimum_required(VERSION 3.14)

set(TEST_PROJECT_NAME "mcp_tests")

# Set C++ standard
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Find required packages
find_package(Threads REQUIRED)

# Fetch Google Test if not already available
include(FetchContent)
FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG v1.14.0
)
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

# Test sources
set(TEST_SOURCES
    mcp_test.cpp
    mcp_lifecycle_test.cpp
    mcp_stdio_test.cpp
    mcp_worker_hygiene_test.cpp
    mcp_streamed_post_test.cpp
    mcp_modern_core_test.cpp
    mcp_modern_http_test.cpp
    mcp_modern_stdio_test.cpp
    mcp_listen_http_test.cpp
    mcp_listen_stdio_test.cpp
    mcp_stdio_stall_test.cpp
    mcp_stdio_client_test.cpp
    mcp_mrtr_test.cpp
    mcp_sse_client_test.cpp
)

# Create test executable
add_executable(${TEST_PROJECT_NAME} ${TEST_SOURCES})

target_link_libraries(${TEST_PROJECT_NAME} PRIVATE
    mcp
    gtest
    gtest_main
    Threads::Threads
)

# Suppress warnings in test code for external library headers
target_compile_options(${TEST_PROJECT_NAME} PRIVATE -w)

if(APPLE)
    set_target_properties(${TEST_PROJECT_NAME} PROPERTIES LINK_FLAGS "-Wl,-no_warn_duplicate_libraries")
endif()

# If OpenSSL is found, link OpenSSL libraries
if(OPENSSL_FOUND)
    target_link_libraries(${TEST_PROJECT_NAME} PRIVATE ${OPENSSL_LIBRARIES})
endif()

# The server processes the stdio client tests spawn (POSIX only, like them)
if(NOT WIN32)
    add_executable(mcp_stdio_client_test_child stdio_client_test_child.cpp)
    add_dependencies(${TEST_PROJECT_NAME} mcp_stdio_client_test_child)
    target_compile_definitions(${TEST_PROJECT_NAME} PRIVATE
        MCP_STDIO_TEST_CHILD="$<TARGET_FILE:mcp_stdio_client_test_child>")
endif()

enable_testing()
add_test(NAME ${TEST_PROJECT_NAME} COMMAND ${TEST_PROJECT_NAME})

# Compile-only: the public header builds without the tuning macros the
# library's CMake defines, as it does for projects that compile the sources
# with their own build. An object library, never linked anywhere.
add_library(mcp_header_defaults_check OBJECT header_defaults_check.cpp)
target_link_libraries(mcp_header_defaults_check PRIVATE mcp)

add_custom_target(run_tests
    COMMAND ${CMAKE_CTEST_COMMAND} --verbose
    DEPENDS ${TEST_PROJECT_NAME}
)
