/**
 * @file stdio_server_example.cpp
 * @brief MCP server example using the stdio transport.
 *
 * The server reads newline-delimited JSON-RPC from stdin and writes it to
 * stdout, so nothing else may ever touch stdout: the logger writes to
 * stderr, and any stray print to cout would corrupt the pipe and crash the
 * MCP client. Hosts must ignore SIGPIPE (or handle EPIPE) so a closed
 * client does not kill the process.
 */

#include "mcp_server.h"
#include "mcp_tool.h"

#include <algorithm>
#include <chrono>
#include <ctime>
#include <iostream>

// Current-time tool: returns the server clock as text.
mcp::json get_time_handler(const mcp::json& /*params*/, const std::string& /*session_id*/) {
    const auto now = std::chrono::system_clock::now();
    const std::time_t now_t = std::chrono::system_clock::to_time_t(now);
    std::string time_str = std::ctime(&now_t);
    if (!time_str.empty() && time_str.back() == '\n') {
        time_str.pop_back();
    }
    return mcp::json::array({{{"type", "text"}, {"text", time_str}}});
}

// Echo tool: echoes its text, optionally uppercased or reversed.
mcp::json echo_handler(const mcp::json& params, const std::string& /*session_id*/) {
    std::string text = params.value("text", "");
    if (params.value("uppercase", false)) {
        std::transform(text.begin(), text.end(), text.begin(), ::toupper);
    }
    if (params.value("reverse", false)) {
        std::reverse(text.begin(), text.end());
    }
    return mcp::json::array({{{"type", "text"}, {"text", text}}});
}

// Calculator tool: add, subtract, multiply or divide two numbers.
mcp::json calculator_handler(const mcp::json& params, const std::string& /*session_id*/) {
    const std::string operation = params.value("operation", "");
    if (!params.contains("a") || !params.contains("b")) {
        throw mcp::mcp_exception(mcp::error_code::invalid_params,
                                 "Missing 'a' or 'b' parameter");
    }
    const double a = params["a"].get<double>();
    const double b = params["b"].get<double>();
    double result = 0.0;
    if (operation == "add") {
        result = a + b;
    } else if (operation == "subtract") {
        result = a - b;
    } else if (operation == "multiply") {
        result = a * b;
    } else if (operation == "divide") {
        if (b == 0.0) {
            throw mcp::mcp_exception(mcp::error_code::invalid_params,
                                     "Division by zero not allowed");
        }
        result = a / b;
    } else {
        throw mcp::mcp_exception(mcp::error_code::invalid_params,
                                 "Unknown operation: " + operation);
    }
    return mcp::json::array({{{"type", "text"}, {"text", std::to_string(result)}}});
}

// Hello tool: a canned greeting, the smallest useful tool.
mcp::json hello_handler(const mcp::json& params, const std::string& /*session_id*/) {
    const std::string name = params.value("name", "World");
    return mcp::json::array({{{"type", "text"}, {"text", "Hello, " + name + "!"}}});
}

int main() {
    mcp::server::configuration srv_conf;
    // host and port are ignored in stdio mode; the server never binds.
    mcp::server server(srv_conf);
    server.set_server_info("StdioExampleServer", "1.0.0");

    const mcp::json capabilities = {
        {"tools", mcp::json::object()},
        {"prompts", mcp::json::object()},
    };
    server.set_capabilities(capabilities);

    const mcp::tool time_tool = mcp::tool_builder("get_time")
        .with_description("Get current time")
        .build();
    const mcp::tool echo_tool = mcp::tool_builder("echo")
        .with_description("Echo input with optional transformations")
        .with_string_param("text", "Text to echo", false)
        .with_boolean_param("uppercase", "Convert to uppercase", false)
        .with_boolean_param("reverse", "Reverse the text", false)
        .build();
    const mcp::tool calc_tool = mcp::tool_builder("calculator")
        .with_description("Perform basic calculations")
        .with_string_param("operation",
                           "Operation to perform (add, subtract, multiply, divide)")
        .with_number_param("a", "First operand")
        .with_number_param("b", "Second operand")
        .build();
    const mcp::tool hello_tool = mcp::tool_builder("hello")
        .with_description("Say hello")
        .with_string_param("name", "Name to say hello to", false)
        .build();

    server.register_tool(time_tool, get_time_handler);
    server.register_tool(echo_tool, echo_handler);
    server.register_tool(calc_tool, calculator_handler);
    server.register_tool(hello_tool, hello_handler);

    // The fork has no prompt builder, so the prompt is a plain struct.
    mcp::prompt hello_prompt;
    hello_prompt.name = "hello_prompt";
    hello_prompt.description = "A prompt to generate a greeting";
    hello_prompt.arguments = {{"name", "The name to greet", true}};

    server.register_prompt(hello_prompt,
                           [](const mcp::json& args, const std::string& /*session_id*/) {
                               const std::string name = args.value("name", "World");
                               const mcp::json message = {
                                   {"role", "user"},
                                   {"content",
                                    mcp::json::array(
                                        {{{"type", "text"},
                                          {"text", "Please greet " + name +
                                                       " in a friendly way."}}})},
                               };
                               return mcp::json::array({message});
                           });

    // Logs go to std::cerr on purpose: anything on std::cout would corrupt
    // the JSON-RPC pipe.
    std::cerr << "Starting MCP server in STDIO mode..." << std::endl;
    std::cerr << "Awaiting JSON-RPC requests on stdin..." << std::endl;

    // Blocks until stdin closes or stop() is called from another thread.
    server.start_stdio();

    return 0;
}