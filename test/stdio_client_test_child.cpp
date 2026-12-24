/**
 * @file stdio_client_test_child.cpp
 * @brief The server processes mcp_stdio_client_test.cpp runs stdio_client against.
 *
 * Every mode answers initialize and reads the initialized notification, then
 * misbehaves (or not) as its name, the only argument, says. POSIX only.
 */

#include <algorithm>
#include <chrono>
#include <iostream>
#include <string>
#include <thread>

#include <sys/stat.h>
#include <unistd.h>

#include "json.hpp"

using json = nlohmann::ordered_json;

namespace {

// Long enough to outlast a test; the client ends the process when it stops
void linger() {
    std::this_thread::sleep_for(std::chrono::seconds(30));
}

bool read_message(json& message) {
    std::string line;
    if (!std::getline(std::cin, line)) {
        return false;
    }
    message = json::parse(line, nullptr, false);
    return true;
}

void reply(const json& request, const json& result) {
    std::cout << json{{"jsonrpc", "2.0"}, {"id", request["id"]}, {"result", result}}.dump()
              << std::endl;
}

// Pipes this process holds besides its standard streams
int inherited_pipes() {
    int count = 0;
    for (int fd = 3; fd < 1024; ++fd) {
        struct stat info;
        if (fstat(fd, &info) == 0 && S_ISFIFO(info.st_mode)) {
            ++count;
        }
    }
    return count;
}

// Answers every request. "stats" reports how many of the large notifications
// arrived, and how many lines were damaged.
void echo() {
    int received = 0;
    int corrupt = 0;
    json message;
    while (read_message(message)) {
        if (message.is_discarded()) {
            ++corrupt;
        } else if (!message.contains("id")) {
            const std::string data = message["params"].value("data", "");
            const bool intact = data.size() == 200000 &&
                std::count(data.begin(), data.end(), data.front()) ==
                    static_cast<std::ptrdiff_t>(data.size());
            ++(intact ? received : corrupt);
        } else if (message["method"] == "stats") {
            reply(message, {{"received", received}, {"corrupt", corrupt}});
        } else if (message["method"] == "pipes") {
            reply(message, {{"count", inherited_pipes()}});
        } else {
            reply(message, json::object());
        }
    }
}

} // namespace

int main(int argc, char** argv) {
    const std::string mode = argc > 1 ? argv[1] : "";

    json message;
    if (!read_message(message)) {
        return 1;
    }
    reply(message, {{"capabilities", json::object()}});
    if (!read_message(message)) {
        return 1;
    }

    if (mode == "echo") {
        echo();
    } else if (mode == "exit-on-request") {
        read_message(message);
    } else if (mode == "close-stdin") {
        // Writes to this process now fail while its stdout stays open
        close(STDIN_FILENO);
        linger();
    } else if (mode == "ask-back") {
        // Before answering, send a request of its own that has the same id
        if (read_message(message)) {
            std::cout << json{{"jsonrpc", "2.0"}, {"id", message["id"]}, {"method", "roots/list"}}.dump()
                      << std::endl;
            reply(message, {{"answered", true}});
        }
        read_message(message);
    } else if (mode == "stall") {
        linger();
    } else if (mode == "orphan") {
        // Exit, leaving a grandchild that holds the pipes open for a while
        if (fork() == 0) {
            std::this_thread::sleep_for(std::chrono::seconds(3));
        }
    }
    // Any other mode, "exit" among them, just leaves
    return 0;
}
