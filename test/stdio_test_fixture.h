/**
 * @file stdio_test_fixture.h
 * @brief Pipe-based fixture shared by the stdio transport test files.
 *
 * POSIX only. Each including translation unit gets its own copy (anonymous
 * namespace), so nothing here has external linkage.
 */

#ifndef MCP_STDIO_TEST_FIXTURE_H
#define MCP_STDIO_TEST_FIXTURE_H

#ifndef _WIN32

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <poll.h>
#include <unistd.h>

#include "mcp_message.h"
#include "mcp_server.h"
#include "mcp_tool.h"
#include "server_test_access.h"

using namespace mcp;
using json = nlohmann::ordered_json;

namespace {

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

static json rpc_frame(json id, const std::string& method, json params = json()) {
    json out = {{"jsonrpc", "2.0"}, {"id", id}, {"method", method}};
    if (!params.is_null()) out["params"] = params;
    return out;
}

static json notify_frame(const std::string& method, json params = json()) {
    json out = {{"jsonrpc", "2.0"}, {"method", method}};
    if (!params.is_null()) out["params"] = params;
    return out;
}

// An array nested `depth` levels deep, as JSON text.
static std::string nested_array(size_t depth) {
    std::string out;
    for (size_t i = 0; i < depth; ++i) out += "[";
    out += "1";
    for (size_t i = 0; i < depth; ++i) out += "]";
    return out;
}

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

class StdioTest : public ::testing::Test {
protected:
    void SetUp() override {
        ASSERT_EQ(0, pipe(in_pipe_));   // test writes in_pipe_[1]
        ASSERT_EQ(0, pipe(out_pipe_));  // server writes out_pipe_[1]
    }

    void TearDown() override {
        // Whatever state the test left the server in, both wake paths run:
        // closing the input ends the reader at EOF, and stop() covers a
        // reader still parked in poll(). The join is bounded; if both wake
        // paths fail the feature itself is broken and the suite-level
        // timeout is the backstop.
        close_input();
        if (srv_) {
            srv_->stop();
        }
        if (run_.valid() &&
            run_.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
            ADD_FAILURE() << "start_stdio did not return within 5s of teardown";
        }
        if (out_pipe_[1] >= 0) {
            close(out_pipe_[1]);
            out_pipe_[1] = -1;
        }
        srv_.reset();
    }

    // A plain server with an echo tool registered; stdio never binds a port.
    std::unique_ptr<server> make_server() {
        server::configuration conf;
        conf.name = "StdioTestServer";
        conf.version = "1.0.0";
        auto srv = std::make_unique<server>(conf);
        auto echo = tool_builder("echo")
            .with_description("Echo")
            .with_string_param("text", "text")
            .build();
        srv->register_tool(echo, [](const json& args, const std::string&) -> json {
            return json::array({{{"type", "text"}, {"text", args.value("text", "")}}});
        });
        return srv;
    }

    void run_stdio() {
        run_ = std::async(std::launch::async,
                          [this] { srv_->start_stdio(in_pipe_[0], out_pipe_[1]); });
    }

    void write_raw(const std::string& bytes) {
        size_t total = 0;
        while (total < bytes.size()) {
            const ssize_t n =
                ::write(in_pipe_[1], bytes.data() + total, bytes.size() - total);
            if (n > 0) {
                total += static_cast<size_t>(n);
                continue;
            }
            if (n < 0 && errno == EINTR) continue;
            ADD_FAILURE() << "write to stdio input failed: " << std::strerror(errno);
            return;
        }
    }

    void write_frame(const json& frame) { write_raw(frame.dump() + "\n"); }

    void close_input() {
        if (in_pipe_[1] >= 0) {
            close(in_pipe_[1]);
            in_pipe_[1] = -1;
        }
    }

    // Reads one complete line and parses it as JSON. Leftover bytes stay
    // buffered for the next call. Fails the test on timeout, EOF before a
    // full line, or unparseable content.
    json read_frame(int timeout_ms = 3000) {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(timeout_ms);
        for (;;) {
            const auto newline = rx_.find('\n');
            if (newline != std::string::npos) {
                const std::string line = rx_.substr(0, newline);
                rx_.erase(0, newline + 1);
                try {
                    return json::parse(line);
                } catch (const std::exception& e) {
                    ADD_FAILURE() << "stdio output is not JSON: " << e.what()
                                  << " in: " << line;
                    return json{};
                }
            }
            const auto remaining = deadline - std::chrono::steady_clock::now();
            if (remaining <= std::chrono::seconds(0)) {
                ADD_FAILURE() << "timed out after " << timeout_ms
                              << "ms waiting for a stdio reply";
                return json{};
            }
            struct pollfd pfd;
            pfd.fd = out_pipe_[0];
            pfd.events = POLLIN;
            pfd.revents = 0;
            const int rc = ::poll(
                &pfd, 1,
                static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                     remaining)
                                     .count()));
            if (rc < 0) {
                if (errno == EINTR) continue;
                ADD_FAILURE() << "poll failed: " << std::strerror(errno);
                return json{};
            }
            if (rc == 0) continue;  // re-check the deadline
            char buf[4096];
            const ssize_t n = ::read(out_pipe_[0], buf, sizeof(buf));
            if (n > 0) {
                rx_.append(buf, static_cast<size_t>(n));
            } else if (n == 0) {
                ADD_FAILURE() << "stdio output closed before a full line arrived";
                return json{};
            } else if (errno != EINTR) {
                ADD_FAILURE() << "read failed: " << std::strerror(errno);
                return json{};
            }
        }
    }

    // Asserts nothing arrives within the window; drains anything late so it
    // cannot confuse later assertions.
    void expect_quiet(int ms) {
        struct pollfd pfd;
        pfd.fd = out_pipe_[0];
        pfd.events = POLLIN;
        pfd.revents = 0;
        const int rc = ::poll(&pfd, 1, ms);
        if (rc > 0) {
            // Drain without ever blocking: the read end is blocking, so
            // each round polls with a zero timeout first.
            char buf[4096];
            for (;;) {
                struct pollfd again;
                again.fd = out_pipe_[0];
                again.events = POLLIN;
                again.revents = 0;
                if (::poll(&again, 1, 0) <= 0 ||
                    ::read(out_pipe_[0], buf, sizeof(buf)) <= 0) {
                    break;
                }
            }
            ADD_FAILURE() << "unexpected stdio output within " << ms << "ms";
        } else if (rc < 0 && errno != EINTR) {
            ADD_FAILURE() << "poll failed: " << std::strerror(errno);
        }
    }

    json initialize_frame(int id = 0) {
        return {{"jsonrpc", "2.0"}, {"id", id}, {"method", "initialize"},
                {"params",
                 {{"protocolVersion", "2025-03-26"},
                  {"clientInfo", {{"name", "StdioTestClient"}, {"version", "1"}}},
                  {"capabilities", json::object()}}}};
    }

    // initialize + notifications/initialized. The notification gets no
    // response, so this leaves the stream aligned.
    void handshake() {
        write_frame(initialize_frame());
        const json init_res = read_frame();
        EXPECT_TRUE(init_res.contains("result"))
            << "initialize failed: " << init_res.dump();
        write_frame(notify_frame("notifications/initialized"));
    }

    // Waits until start_stdio has admitted the session, so tests that act
    // immediately do not race its startup. Bounded: fails after 2s.
    void wait_stdio_active() {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!server_test_access::stdio_active(*srv_)) {
            if (std::chrono::steady_clock::now() > deadline) {
                ADD_FAILURE() << "start_stdio did not become active within 2s";
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    int in_pipe_[2] = {-1, -1};
    int out_pipe_[2] = {-1, -1};
    std::string rx_;
    std::unique_ptr<server> srv_;
    std::future<void> run_;
    // Session-cleanup hook counters for tests that register one.
    std::mutex cleanup_mutex_;
    std::atomic<int> cleanup_calls_{0};
    std::string cleanup_sid_;
};

} // namespace

#endif  // !_WIN32

#endif  // MCP_STDIO_TEST_FIXTURE_H
