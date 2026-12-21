/**
 * @file mcp_stdio_test.cpp
 * @brief Tests for the stdio transport (newline-delimited JSON-RPC).
 *
 * The server runs on its own thread over two pipes: the test writes frames
 * to the input pipe and reads replies from the output pipe. Every wait is
 * bounded — reads have deadlines, blocking handlers carry their own timeout
 * and are released by scope guards, and the fixture tears the server down
 * through both wake paths (EOF and stop()).
 *
 * POSIX only: the fixture is built on pipe() and poll(). The Windows path
 * of start_stdio is a blocking read and is exercised by documentation, not
 * here.
 */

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

#ifndef _WIN32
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
            char buf[4096];
            while (::read(out_pipe_[0], buf, sizeof(buf)) > 0) {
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

// ---------------------------------------------------------------------------
// Ported from the upstream stdio transport tests
// ---------------------------------------------------------------------------

TEST_F(StdioTest, NotificationsProduceNoOutput) {
    srv_ = make_server();
    run_stdio();

    // Notification-shaped frames carry no id and must never draw a reply.
    write_frame(notify_frame("ping"));
    write_frame(notify_frame("unknown_method"));
    write_frame(notify_frame("notifications/initialized"));
    expect_quiet(150);

    // The server is still alive and answering identified requests.
    write_frame(rpc_frame(1, "ping"));
    const json res = read_frame();
    EXPECT_EQ("2.0", res.value("jsonrpc", ""));
    EXPECT_EQ(1, res.value("id", 0));
    EXPECT_TRUE(res.contains("result"));
}

TEST_F(StdioTest, IdentifiedPingProducesResponse) {
    srv_ = make_server();
    run_stdio();

    write_frame(rpc_frame(1, "ping"));
    const json res = read_frame();
    EXPECT_EQ("2.0", res.value("jsonrpc", ""));
    EXPECT_EQ(1, res.value("id", 0));
    EXPECT_TRUE(res.contains("result"));
    EXPECT_EQ(3u, res.size());  // exactly jsonrpc, id, result
    expect_quiet(100);
}

TEST_F(StdioTest, InvalidEnvelopesPreserveSafeIdsAndRecover) {
    srv_ = make_server();
    run_stdio();

    // One row per malformed frame: the frame, the error code the fork's
    // shared validation produces, and the id the reply must carry. Params
    // failures are -32602 here because stdio answers with the same
    // parse_jsonrpc_message codes as handle_mcp_post (upstream expected
    // -32600 for all of them).
    struct case_row {
        const char* what;
        json frame;
        int code;
        json expected_id;  // json() is null
    };
    const json null_id = json();
    const std::vector<case_row> rows = {
        // Roots that are not objects: refused by the object gate.
        {"root null", json(), -32600, null_id},
        {"root true", json(true), -32600, null_id},
        {"root number", json(1), -32600, null_id},
        {"root string", json("request"), -32600, null_id},
        {"root array", json::array({1, 2}), -32600, null_id},
        // Bad jsonrpc member: refused before id, method or params.
        {"jsonrpc missing",
         {{"id", 1}, {"method", "ping"}},
         -32600, json(1)},
        {"jsonrpc 1.0",
         {{"jsonrpc", "1.0"}, {"id", 1}, {"method", "ping"}},
         -32600, json(1)},
        {"jsonrpc null",
         {{"jsonrpc", nullptr}, {"id", 1}, {"method", "ping"}},
         -32600, json(1)},
        {"jsonrpc number",
         {{"jsonrpc", 2}, {"id", 1}, {"method", "ping"}},
         -32600, json(1)},
        {"jsonrpc true",
         {{"jsonrpc", true}, {"id", 1}, {"method", "ping"}},
         -32600, json(1)},
        {"jsonrpc array",
         {{"jsonrpc", json::array()}, {"id", 1}, {"method", "ping"}},
         -32600, json(1)},
        {"jsonrpc object",
         {{"jsonrpc", json::object()}, {"id", 1}, {"method", "ping"}},
         -32600, json(1)},
        // Bad id: refused, and the reply id falls back to null.
        {"id null",
         {{"jsonrpc", "2.0"}, {"id", nullptr}, {"method", "ping"}},
         -32600, null_id},
        {"id true",
         {{"jsonrpc", "2.0"}, {"id", true}, {"method", "ping"}},
         -32600, null_id},
        {"id 1.5",
         {{"jsonrpc", "2.0"}, {"id", 1.5}, {"method", "ping"}},
         -32600, null_id},
        {"id 1.0",
         {{"jsonrpc", "2.0"}, {"id", 1.0}, {"method", "ping"}},
         -32600, null_id},
        {"id array",
         {{"jsonrpc", "2.0"}, {"id", json::array()}, {"method", "ping"}},
         -32600, null_id},
        {"id object",
         {{"jsonrpc", "2.0"}, {"id", json::object()}, {"method", "ping"}},
         -32600, null_id},
        // Bad method.
        {"method missing",
         {{"jsonrpc", "2.0"}, {"id", 1}},
         -32600, json(1)},
        {"method null",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", nullptr}},
         -32600, json(1)},
        {"method true",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", true}},
         -32600, json(1)},
        {"method number",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", 1}},
         -32600, json(1)},
        {"method 1.5",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", 1.5}},
         -32600, json(1)},
        {"method false",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", false}},
         -32600, json(1)},
        {"method array",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", json::array()}},
         -32600, json(1)},
        {"method object",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", json::object()}},
         -32600, json(1)},
        {"method empty",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", ""}},
         -32600, json(1)},
        // Bad params: the shared validator answers -32602, as on HTTP.
        {"params null",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "ping"}, {"params", nullptr}},
         -32602, json(1)},
        {"params false",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "ping"}, {"params", false}},
         -32602, json(1)},
        {"params number",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "ping"}, {"params", 1}},
         -32602, json(1)},
        {"params string",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "ping"}, {"params", "params"}},
         -32602, json(1)},
        {"params array",
         {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "ping"}, {"params", json::array()}},
         -32602, json(1)},
        // Two bad members: the jsonrpc gate runs first, so its code wins
        // and the invalid id still falls back to null.
        {"jsonrpc and id bad",
         {{"jsonrpc", "1.0"}, {"id", true}, {"method", "ping"}},
         -32600, null_id},
    };

    for (const auto& row : rows) {
        write_frame(row.frame);
        write_frame(rpc_frame(7, "ping"));

        const json err = read_frame();
        EXPECT_TRUE(err.contains("error")) << row.what << ": " << err.dump();
        EXPECT_FALSE(err.contains("result")) << row.what << ": " << err.dump();
        if (err.contains("error")) {
            EXPECT_EQ(row.code, err["error"].value("code", 0)) << row.what;
            EXPECT_TRUE(err["error"].contains("message"))
                << row.what << ": message must be a string";
            EXPECT_TRUE(err["error"]["message"].is_string()) << row.what;
        }
        EXPECT_TRUE(err.contains("id")) << row.what;
        EXPECT_EQ(row.expected_id, err.value("id", json())) << row.what;

        const json ping = read_frame();
        EXPECT_EQ(7, ping.value("id", 0)) << row.what << ": recovery ping";
        EXPECT_TRUE(ping.contains("result")) << row.what << ": recovery ping";
    }
}

TEST_F(StdioTest, ValidIdentifiedPingsAcceptOptionalObjectParams) {
    srv_ = make_server();
    run_stdio();

    write_frame(rpc_frame(-7, "ping"));
    write_frame(rpc_frame(2, "ping", json::object()));
    write_frame(rpc_frame("ping-id", "ping", json::object()));

    // Requests are dispatched to the thread pool, so the replies may come
    // back in any order; every id must still get exactly one result reply.
    std::vector<json> got;
    for (int i = 0; i < 3; ++i) {
        const json res = read_frame();
        ASSERT_TRUE(res.is_object()) << "expected a JSON object on stdout";
        EXPECT_TRUE(res.contains("result")) << res.dump();
        got.push_back(res.value("id", json()));
    }
    EXPECT_EQ(3u, got.size());
    for (const json& expected : {json(-7), json(2), json("ping-id")}) {
        EXPECT_NE(got.end(), std::find(got.begin(), got.end(), expected))
            << "missing reply for id " << expected.dump();
    }
}

TEST_F(StdioTest, InvalidJsonRemainsParseErrorAndRecovers) {
    srv_ = make_server();
    run_stdio();

    // A frame that is not complete JSON: parse error with a null id, then
    // the server keeps serving.
    write_raw("{\n");
    write_frame(rpc_frame(1, "ping"));

    const json err = read_frame();
    EXPECT_TRUE(err.contains("error"));
    EXPECT_EQ(-32700, err["error"].value("code", 0));
    EXPECT_TRUE(err.contains("id"));
    EXPECT_TRUE(err["id"].is_null());

    const json ping = read_frame();
    EXPECT_EQ(1, ping.value("id", 0));
    EXPECT_TRUE(ping.contains("result"));
}

TEST_F(StdioTest, StartStdioProcessing) {
    srv_ = make_server();
    run_stdio();

    write_frame(initialize_frame(0));
    const json init = read_frame();
    ASSERT_TRUE(init.contains("result")) << init.dump();
    EXPECT_EQ("2025-03-26", init["result"].value("protocolVersion", ""));
    EXPECT_EQ("StdioTestServer",
              init["result"]["serverInfo"].value("name", ""));

    write_frame(notify_frame("notifications/initialized"));

    write_frame(rpc_frame(1, "tools/call",
                          {{"name", "echo"}, {"arguments", {{"text", "hello"}}}}));
    const json call = read_frame();
    ASSERT_TRUE(call.contains("result")) << call.dump();
    ASSERT_TRUE(call["result"].contains("content"));
    EXPECT_EQ("hello", call["result"]["content"][0].value("text", ""));

    // The pseudo-session shows up with the documented remote address and
    // the client info from initialize.
    const auto sessions = srv_->get_sessions();
    ASSERT_EQ(1u, sessions.size());
    EXPECT_EQ("stdio", sessions[0].session_id);
    EXPECT_EQ("stdio", sessions[0].remote_addr);
    EXPECT_EQ("StdioTestClient", sessions[0].client_name);
}

TEST_F(StdioTest, NestingAtLimitWorksAndDeeperNestingDoesNotKillTheServer) {
    server::configuration conf;
    conf.name = "StdioTestServer";
    conf.version = "1.0.0";
    conf.max_json_depth = 4;
    srv_ = std::make_unique<server>(conf);
    run_stdio();

    // Nesting exactly at the limit passes: the frame object plus the params
    // object plus two array levels is four levels deep.
    write_frame(rpc_frame(1, "ping", {{"x", json::parse(nested_array(2))}}));
    const json ok = read_frame();
    EXPECT_EQ(1, ok.value("id", 0));
    EXPECT_TRUE(ok.contains("result"));

    // One level deeper is refused before parsing, with a null id.
    write_frame(rpc_frame(2, "ping", {{"x", json::parse(nested_array(3))}}));
    const json err = read_frame();
    EXPECT_TRUE(err.contains("error"));
    EXPECT_EQ(-32700, err["error"].value("code", 0));
    EXPECT_TRUE(err["id"].is_null());

    // The next frame is fine: the server never died.
    write_frame(rpc_frame(7, "ping"));
    const json next = read_frame();
    EXPECT_EQ(7, next.value("id", 0));
    EXPECT_TRUE(next.contains("result"));
}

TEST_F(StdioTest, OversizedLineIsRejectedAndServerKeepsServing) {
    server::configuration conf;
    conf.name = "StdioTestServer";
    conf.version = "1.0.0";
    conf.max_request_body_size = 128;
    srv_ = std::make_unique<server>(conf);
    run_stdio();

    // Exactly at the limit is not oversized: it reaches the parser and
    // fails there as invalid JSON.
    write_raw(std::string(128, 'x') + "\n");
    // One byte over the limit: refused whole, id null, and the next frame
    // starts aligned.
    write_raw(std::string(129, 'x') + "\n");
    write_frame(rpc_frame(9, "ping"));

    const json at_limit = read_frame();
    EXPECT_TRUE(at_limit.contains("error"));
    EXPECT_EQ(-32700, at_limit["error"].value("code", 0));

    const json too_large = read_frame();
    EXPECT_TRUE(too_large.contains("error"));
    EXPECT_EQ(-32600, too_large["error"].value("code", 0));
    EXPECT_EQ("Payload too large", too_large["error"].value("message", ""));
    EXPECT_TRUE(too_large["id"].is_null());

    const json ping = read_frame();
    EXPECT_EQ(9, ping.value("id", 0));
    EXPECT_TRUE(ping.contains("result"));
}

TEST_F(StdioTest, DeepToolArgumentStringIsRefusedAsToolError) {
    srv_ = make_server();
    auto deep = tool_builder("deep")
        .with_description("Deep")
        .with_string_param("text", "text")
        .build();
    srv_->register_tool(deep, [](const json&, const std::string&) -> json {
        return json::array({{{"type", "text"}, {"text", "unreachable"}}});
    });
    run_stdio();
    handshake();  // tools/call requires an initialized session

    // arguments arrives as a JSON string whose own contents nest deeper
    // than the limit. SEP-1303: tool input problems are CallToolResults
    // with isError, not protocol errors.
    write_frame(rpc_frame(1, "tools/call",
                          {{"name", "deep"},
                           {"arguments", nested_array(100)}}));
    const json res = read_frame();
    ASSERT_TRUE(res.contains("result")) << res.dump();
    EXPECT_TRUE(res["result"].value("isError", false));
    ASSERT_TRUE(res["result"].contains("content"));
    EXPECT_NE(std::string::npos,
              res["result"]["content"][0].value("text", "").find("nested deeper"));

    // The server keeps serving after the refusal.
    write_frame(rpc_frame(7, "ping"));
    const json ping = read_frame();
    EXPECT_EQ(7, ping.value("id", 0));
    EXPECT_TRUE(ping.contains("result"));
}

// ---------------------------------------------------------------------------
// Session lifecycle exemptions
// ---------------------------------------------------------------------------

TEST_F(StdioTest, SessionDoesNotExpire) {
    server::configuration conf;
    conf.name = "StdioTestServer";
    conf.version = "1.0.0";
    conf.session_timeout = 1;  // one second: expiry would fire fast
    srv_ = std::make_unique<server>(conf);
    auto echo = tool_builder("echo")
        .with_description("Echo")
        .with_string_param("text", "text")
        .build();
    srv_->register_tool(echo, [](const json& args, const std::string&) -> json {
        return json::array({{{"type", "text"}, {"text", args.value("text", "")}}});
    });
    run_stdio();
    handshake();

    // Idle past several expiry intervals. The maintenance thread runs in
    // stdio mode, so this is the loop that would close the session if the
    // exemption were missing.
    std::this_thread::sleep_for(std::chrono::seconds(3));

    const auto sessions = srv_->get_sessions();
    ASSERT_EQ(1u, sessions.size()) << "the stdio session expired";
    EXPECT_EQ("stdio", sessions[0].session_id);

    // And it still serves requests.
    write_frame(rpc_frame(5, "ping"));
    const json ping = read_frame();
    EXPECT_EQ(5, ping.value("id", 0));
    EXPECT_TRUE(ping.contains("result"));
}

TEST_F(StdioTest, SessionNotCountedAgainstMaxSessions) {
    server::configuration conf;
    conf.name = "StdioTestServer";
    conf.version = "1.0.0";
    conf.max_sessions = 1;  // room for exactly one non-stdio session
    srv_ = std::make_unique<server>(conf);
    run_stdio();
    handshake();

    EXPECT_TRUE(server_test_access::stdio_active(*srv_));
    // The stdio pseudo-session does not consume the only slot.
    EXPECT_TRUE(server_test_access::capacity_available(*srv_));

    // One simulated HTTP session fills the room; admission must now refuse.
    server_test_access::insert_test_dispatcher(*srv_, "http-fake");
    EXPECT_EQ(2u, server_test_access::dispatcher_count(*srv_));
    EXPECT_FALSE(server_test_access::capacity_available(*srv_));
}

// ---------------------------------------------------------------------------
// Concurrency and server-to-client messages
// ---------------------------------------------------------------------------

TEST_F(StdioTest, ConcurrentRequestsReplyAsTheyFinish) {
    server::configuration conf;
    conf.name = "StdioTestServer";
    conf.version = "1.0.0";
    conf.threadpool_size = 2;  // a parked call must not block the other worker
    srv_ = std::make_unique<server>(conf);
    auto echo = tool_builder("echo")
        .with_description("Echo")
        .with_string_param("text", "text")
        .build();
    srv_->register_tool(echo, [](const json& args, const std::string&) -> json {
        return json::array({{{"type", "text"}, {"text", args.value("text", "")}}});
    });

    // The slow tool signals it started, then waits for the release with a
    // bound, so a failing test cannot hang the suite.
    auto started = std::make_shared<std::promise<void>>();
    auto started_seen = started->get_future().share();
    auto release = std::make_shared<std::promise<void>>();
    auto released = release->get_future().share();
    auto slow = tool_builder("slow").with_description("Slow").build();
    srv_->register_tool(slow,
                        [started, started_seen, released](const json&,
                                                           const std::string&) -> json {
                            started->set_value();
                            released.wait_for(std::chrono::seconds(5));
                            return json::array(
                                {{{"type", "text"}, {"text", "slow-done"}}});
                        });

    run_stdio();
    handshake();

    // Release whatever the handler waits for when the test ends, before
    // TearDown stops the server.
    struct Releaser {
        std::shared_ptr<std::promise<void>> p;
        ~Releaser() {
            try {
                p->set_value();
            } catch (...) {
            }
        }
    } releaser{release};

    write_frame(rpc_frame(1, "tools/call", {{"name", "slow"}}));
    ASSERT_EQ(std::future_status::ready, started_seen.wait_for(std::chrono::seconds(2)))
        << "the slow tool never started";

    // The slow call is parked on a pool thread; a fast call must overtake
    // it and its reply must arrive first.
    write_frame(rpc_frame(2, "tools/call",
                          {{"name", "echo"}, {"arguments", {{"text", "fast"}}}}));
    const json fast = read_frame();
    EXPECT_EQ(2, fast.value("id", 0));
    ASSERT_TRUE(fast.contains("result")) << fast.dump();
    EXPECT_EQ("fast", fast["result"]["content"][0].value("text", ""));

    release->set_value();
    const json slow_res = read_frame();
    EXPECT_EQ(1, slow_res.value("id", 0));
    ASSERT_TRUE(slow_res.contains("result")) << slow_res.dump();
    EXPECT_EQ("slow-done", slow_res["result"]["content"][0].value("text", ""));
}

TEST_F(StdioTest, CancellationReachesTheHandler) {
    server::configuration conf;
    conf.name = "StdioTestServer";
    conf.version = "1.0.0";
    conf.threadpool_size = 2;  // the cancelled call and the notification must overlap
    srv_ = std::make_unique<server>(conf);

    auto started = std::make_shared<std::promise<void>>();
    auto started_seen = started->get_future().share();
    auto slow = tool_builder("slow").with_description("Slow").build();
    srv_->register_tool(slow,
                        [srv = srv_.get(), started, started_seen](
                            const json&, const std::string& sid) -> json {
                            // in_flight is registered before the handler
                            // runs, so once started is set the cancel can
                            // land. Poll with a bound.
                            started->set_value();
                            const auto deadline = std::chrono::steady_clock::now() +
                                                  std::chrono::seconds(4);
                            while (!srv->is_cancelled(json(42), sid) &&
                                   std::chrono::steady_clock::now() < deadline) {
                                std::this_thread::sleep_for(std::chrono::milliseconds(5));
                            }
                            const bool cancelled = srv->is_cancelled(json(42), sid);
                            return json::array(
                                {{{"type", "text"},
                                  {"text", cancelled ? "cancelled" : "not-cancelled"}}});
                        });

    run_stdio();
    handshake();

    write_frame(rpc_frame(42, "tools/call", {{"name", "slow"}}));
    ASSERT_EQ(std::future_status::ready, started_seen.wait_for(std::chrono::seconds(2)))
        << "the slow tool never started";

    // The notification is answered by nothing; the handler must observe it.
    write_frame(notify_frame("notifications/cancelled", {{"requestId", 42}}));
    const json res = read_frame();
    EXPECT_EQ(42, res.value("id", 0));
    ASSERT_TRUE(res.contains("result")) << res.dump();
    EXPECT_EQ("cancelled", res["result"]["content"][0].value("text", ""));
}

// A modern request needs no initialize, yet it keeps the in-flight
// bookkeeping: notifications/cancelled reaches it exactly like a legacy
// request, and the entry is gone once the handler returns.
TEST_F(StdioTest, ModernRequestIsCancellableOverStdio) {
    server::configuration conf;
    conf.name = "StdioTestServer";
    conf.version = "1.0.0";
    conf.threadpool_size = 2;  // the handler and the notification must overlap
    srv_ = std::make_unique<server>(conf);

    auto started = std::make_shared<std::promise<void>>();
    auto started_seen = started->get_future().share();
    srv_->register_method(
        "modern/wait",
        [srv = srv_.get(), started](const json&, const request_context& ctx) -> json {
            // in_flight is registered before the handler runs, so once
            // started is set the cancel can land. Poll with a bound.
            started->set_value();
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(4);
            while (!srv->is_cancelled(ctx) &&
                   std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            return {{"saw_cancel", srv->is_cancelled(ctx)}};
        });

    run_stdio();
    // No handshake: a modern request stands on its own _meta.

    write_frame(rpc_frame(42, "modern/wait",
                          {{"_meta",
                            {{"io.modelcontextprotocol/protocolVersion", "2026-07-28"},
                             {"io.modelcontextprotocol/clientCapabilities", json::object()}}}}));
    ASSERT_EQ(std::future_status::ready, started_seen.wait_for(std::chrono::seconds(2)))
        << "the modern handler never started";

    write_frame(notify_frame("notifications/cancelled", {{"requestId", 42}}));
    const json res = read_frame();
    EXPECT_EQ(42, res.value("id", 0));
    ASSERT_TRUE(res.contains("result")) << res.dump();
    EXPECT_TRUE(res["result"].value("saw_cancel", false));
    EXPECT_EQ(0u, server_test_access::in_flight_entries(*srv_, "stdio"));
}

// A modern request reaches stdio with no initialize at all: discover answers
// with the finished shape, and the per-request logLevel gates the
// notifications/message the handler sends (stage 8).
// A modern request over stdio belongs to no session: has_session() is false
// although session_id still carries the transport key ("stdio") that routes
// its replies and in-flight tracking.
TEST_F(StdioTest, ModernRequestReportsNoSessionOverStdio) {
    server::configuration conf;
    conf.name = "StdioTestServer";
    conf.version = "1.0.0";
    conf.threadpool_size = 2;
    srv_ = std::make_unique<server>(conf);
    srv_->register_method(
        "modern/who",
        [](const json&, const request_context& ctx) -> json {
            return {{"hasSession", ctx.has_session()},
                    {"sessionId", ctx.session_id},
                    {"modern", ctx.modern_request}};
        });
    run_stdio();
    write_frame(rpc_frame(60, "modern/who",
                          {{"_meta",
                            {{"io.modelcontextprotocol/protocolVersion", "2026-07-28"},
                             {"io.modelcontextprotocol/clientCapabilities", json::object()}}}}));
    const json res = read_frame();
    ASSERT_TRUE(res.contains("result")) << res.dump();
    EXPECT_TRUE(res["result"].value("modern", false));
    EXPECT_FALSE(res["result"].value("hasSession", true));
    EXPECT_EQ("stdio", res["result"].value("sessionId", ""));
}

TEST_F(StdioTest, ModernDiscoverAndLogLevelOverStdio) {
    server::configuration conf;
    conf.name = "StdioTestServer";
    conf.version = "1.0.0";
    conf.threadpool_size = 2;
    srv_ = std::make_unique<server>(conf);

    srv_->register_method(
        "modern/log",
        [srv = srv_.get()](const json&, const request_context& ctx) -> json {
            srv->send_log(ctx, "debug", "smoke", "hello");
            return {{"ok", true}};
        });

    run_stdio();
    // No handshake: a modern request stands on its own _meta.

    // discover first, the way a dual-era stdio client probes.
    write_frame(rpc_frame(50, "server/discover",
                          {{"_meta",
                            {{"io.modelcontextprotocol/protocolVersion", "2026-07-28"},
                             {"io.modelcontextprotocol/clientCapabilities", json::object()}}}}));
    const json discover = read_frame();
    EXPECT_EQ(50, discover.value("id", 0));
    ASSERT_TRUE(discover.contains("result")) << discover.dump();
    EXPECT_EQ("complete", discover["result"].value("resultType", ""));

    // With logLevel, the request's log rides ahead of the result.
    write_frame(rpc_frame(51, "modern/log",
                          {{"_meta",
                            {{"io.modelcontextprotocol/protocolVersion", "2026-07-28"},
                             {"io.modelcontextprotocol/clientCapabilities", json::object()},
                             {"io.modelcontextprotocol/logLevel", "debug"}}}}));
    const json logged = read_frame();
    ASSERT_TRUE(logged.contains("method")) << logged.dump();
    EXPECT_EQ("notifications/message", logged.value("method", ""));
    EXPECT_EQ("debug", logged["params"].value("level", ""));
    const json logged_res = read_frame();
    EXPECT_EQ(51, logged_res.value("id", 0));
    ASSERT_TRUE(logged_res.contains("result")) << logged_res.dump();

    // Without logLevel the server sends nothing for the request: the first
    // frame is the result, and nothing follows it.
    write_frame(rpc_frame(52, "modern/log",
                          {{"_meta",
                            {{"io.modelcontextprotocol/protocolVersion", "2026-07-28"},
                             {"io.modelcontextprotocol/clientCapabilities", json::object()}}}}));
    const json silent = read_frame();
    EXPECT_EQ(52, silent.value("id", 0));
    ASSERT_TRUE(silent.contains("result")) << silent.dump();
    expect_quiet(300);
}

TEST_F(StdioTest, QueueFullAnswersBusy) {
    server::configuration conf;
    conf.name = "StdioTestServer";
    conf.version = "1.0.0";
    conf.threadpool_size = 1;   // a single worker
    conf.max_queued_tasks = 1;  // a single queued slot
    srv_ = std::make_unique<server>(conf);
    auto echo = tool_builder("echo")
        .with_description("Echo")
        .with_string_param("text", "text")
        .build();
    srv_->register_tool(echo, [](const json& args, const std::string&) -> json {
        return json::array({{{"type", "text"}, {"text", args.value("text", "")}}});
    });

    auto started = std::make_shared<std::promise<void>>();
    auto started_seen = started->get_future().share();
    auto release = std::make_shared<std::promise<void>>();
    auto released = release->get_future().share();
    auto blocker = tool_builder("block").with_description("Block").build();
    srv_->register_tool(blocker,
                        [started, started_seen, released](const json&,
                                                           const std::string&) -> json {
                            started->set_value();
                            released.wait_for(std::chrono::seconds(5));
                            return json::array(
                                {{{"type", "text"}, {"text", "block-done"}}});
                        });

    run_stdio();
    handshake();

    struct Releaser {
        std::shared_ptr<std::promise<void>> p;
        ~Releaser() {
            try {
                p->set_value();
            } catch (...) {
            }
        }
    } releaser{release};

    // A occupies the only worker.
    write_frame(rpc_frame(1, "tools/call", {{"name", "block"}}));
    ASSERT_EQ(std::future_status::ready, started_seen.wait_for(std::chrono::seconds(2)))
        << "the blocking tool never started";

    // B fills the queue; the worker is busy, so B cannot start yet.
    write_frame(rpc_frame(2, "tools/call",
                          {{"name", "echo"}, {"arguments", {{"text", "b"}}}}));
    // C finds the queue full and must be answered immediately, keeping its
    // id: HTTP says 503 {"error":"Server busy"}, which stdio cannot express.
    write_frame(rpc_frame(3, "tools/call",
                          {{"name", "echo"}, {"arguments", {{"text", "c"}}}}));
    const json busy = read_frame();
    EXPECT_EQ(3, busy.value("id", 0));
    ASSERT_TRUE(busy.contains("error")) << busy.dump();
    EXPECT_EQ(-32603, busy["error"].value("code", 0));
    EXPECT_EQ("Server busy", busy["error"].value("message", ""));

    // Release the worker: A finishes, then B runs; both replies follow.
    release->set_value();
    const json a = read_frame();
    EXPECT_EQ(1, a.value("id", 0));
    ASSERT_TRUE(a.contains("result")) << a.dump();
    EXPECT_EQ("block-done", a["result"]["content"][0].value("text", ""));

    const json b = read_frame();
    EXPECT_EQ(2, b.value("id", 0));
    ASSERT_TRUE(b.contains("result")) << b.dump();
    EXPECT_EQ("b", b["result"]["content"][0].value("text", ""));
}

TEST_F(StdioTest, StdoutStaysCleanWithDebugLogging) {
    set_log_level(log_level::debug);

    // Capture the server's stderr through a pipe, the same way the session
    // logging tests do.
    int err_pipe[2];
    ASSERT_EQ(0, pipe(err_pipe));
    const int saved_fd2 = dup(2);
    ASSERT_GE(saved_fd2, 0);
    ASSERT_NE(-1, dup2(err_pipe[1], 2));
    close(err_pipe[1]);
    struct Fd2Restorer {
        int saved;
        ~Fd2Restorer() {
            dup2(saved, 2);
            close(saved);
        }
    };

    {
        // The restore must happen before the drain: EOF on the pipe needs
        // every write reference gone, and fd 2 holds one until the restore.
        Fd2Restorer restorer{saved_fd2};

        srv_ = make_server();
        auto chatty = tool_builder("chatty")
            .with_description("Chatty")
            .with_string_param("text", "text")
            .build();
        srv_->register_tool(chatty,
                            [srv = srv_.get()](const json&, const std::string& sid) -> json {
                                LOG_DEBUG("chatty marker fired");
                                srv->send_log(sid, "error", "chatty", json("a log line"));
                                return json::array(
                                    {{{"type", "text"}, {"text", "chatty"}}});
                            });
        run_stdio();
        handshake();

        write_frame(rpc_frame(1, "tools/call",
                              {{"name", "chatty"}, {"arguments", {{"text", "go"}}}}));

        // Every line on the output fd is a JSON-RPC message: first the log
        // notification the tool sent, then the tool result. Guards keep a
        // failing assertion a clean test failure instead of an exception
        // thrown out of the test body.
        const json log_note = read_frame();
        ASSERT_TRUE(log_note.is_object()) << "expected a JSON object on stdout";
        EXPECT_EQ("notifications/message", log_note.value("method", ""));
        const json log_params =
            log_note.contains("params") ? log_note["params"] : json::object();
        EXPECT_EQ("error", log_params.value("level", ""));
        EXPECT_FALSE(log_note.contains("id"));

        const json result = read_frame();
        ASSERT_TRUE(result.is_object()) << "expected a JSON object on stdout";
        EXPECT_EQ(1, result.value("id", 0));
        EXPECT_TRUE(result.contains("result"));
        expect_quiet(100);
    }

    std::string captured;
    char buf[4096];
    ssize_t n;
    while ((n = read(err_pipe[0], buf, sizeof(buf))) > 0) {
        captured.append(buf, static_cast<size_t>(n));
    }
    close(err_pipe[0]);
    EXPECT_NE(captured.find("chatty marker fired"), std::string::npos)
        << "debug logging must reach stderr, never the stdout stream";

    set_log_level(log_level::info);
}

TEST_F(StdioTest, SendProgressAndLogArriveBeforeResult) {
    srv_ = make_server();
    auto emitter = tool_builder("emit")
        .with_description("Emits")
        .with_string_param("text", "text")
        .build();
    srv_->register_tool(emitter,
                        [srv = srv_.get()](const json&, const std::string& sid) -> json {
                            srv->send_progress(sid, "tok-1", 1, 2, "halfway");
                            srv->send_log(sid, "error", "emit", json("oops"));
                            return json::array(
                                {{{"type", "text"}, {"text", "done"}}});
                        });
    run_stdio();
    handshake();

    write_frame(rpc_frame(1, "tools/call",
                          {{"name", "emit"}, {"arguments", {{"text", "go"}}}}));

    // Server-to-client notifications the tool sent arrive before its
    // result, in call order. Guards keep a failing assertion a clean test
    // failure instead of an exception thrown out of the test body.
    const json progress = read_frame();
    ASSERT_TRUE(progress.is_object()) << "expected a JSON object on stdout";
    EXPECT_EQ("notifications/progress", progress.value("method", ""));
    const json progress_params =
        progress.contains("params") ? progress["params"] : json::object();
    EXPECT_EQ("tok-1", progress_params.value("progressToken", ""));
    EXPECT_EQ(1, progress_params.value("progress", 0));
    EXPECT_EQ(2, progress_params.value("total", 0));
    EXPECT_EQ("halfway", progress_params.value("message", ""));

    const json log_note = read_frame();
    ASSERT_TRUE(log_note.is_object()) << "expected a JSON object on stdout";
    EXPECT_EQ("notifications/message", log_note.value("method", ""));
    const json log_params =
        log_note.contains("params") ? log_note["params"] : json::object();
    EXPECT_EQ("error", log_params.value("level", ""));
    EXPECT_EQ("emit", log_params.value("logger", ""));

    const json result = read_frame();
    EXPECT_EQ(1, result.value("id", 0));
    ASSERT_TRUE(result.contains("result"));
    EXPECT_EQ("done", result["result"]["content"][0].value("text", ""));
}

// A context tool on stdio sees the stdio session's identity and pushes through
// the context forms: send_log(ctx) and send_progress(ctx) must reach the stdio
// sink exactly like the session-id forms, and the principal stays empty
// because stdio sessions carry no auth.
TEST_F(StdioTest, ContextToolSeesStdioSessionAndPushes) {
    srv_ = make_server();
    auto probe = tool_builder("probe").with_description("Probe").build();
    srv_->register_tool(probe,
                        [srv = srv_.get()](const json&, const request_context& ctx) -> json {
                            srv->send_progress(ctx, "tok-ctx", 1, 2, "halfway");
                            srv->send_log(ctx, "error", "probe", json("oops"));
                            // The observations ride back in the result rather
                            // than being read across threads (the idiom of
                            // CancellationReachesTheHandler above).
                            return {{"sessionId", ctx.session_id},
                                    {"remoteAddr", ctx.remote_addr},
                                    {"hasSession", ctx.has_session()},
                                    {"principal", ctx.principal},
                                    {"protocolVersion", ctx.protocol_version},
                                    {"clientName", ctx.client_name}};
                        });
    run_stdio();
    handshake();

    write_frame(rpc_frame(1, "tools/call", {{"name", "probe"}}));

    // The context-form pushes arrive before the result, in call order.
    const json progress = read_frame();
    ASSERT_TRUE(progress.is_object()) << "expected a JSON object on stdout";
    EXPECT_EQ("notifications/progress", progress.value("method", ""));
    const json progress_params =
        progress.contains("params") ? progress["params"] : json::object();
    EXPECT_EQ("tok-ctx", progress_params.value("progressToken", ""));

    const json log_note = read_frame();
    ASSERT_TRUE(log_note.is_object()) << "expected a JSON object on stdout";
    EXPECT_EQ("notifications/message", log_note.value("method", ""));
    const json log_params =
        log_note.contains("params") ? log_note["params"] : json::object();
    EXPECT_EQ("error", log_params.value("level", ""));
    EXPECT_EQ("probe", log_params.value("logger", ""));

    const json result = read_frame();
    EXPECT_EQ(1, result.value("id", 0));
    ASSERT_TRUE(result.contains("result")) << result.dump();
    const json seen = result["result"]["content"];
    EXPECT_EQ("stdio", seen.value("sessionId", ""));
    EXPECT_EQ("stdio", seen.value("remoteAddr", ""));
    EXPECT_TRUE(seen.value("hasSession", false));
    EXPECT_EQ("", seen.value("principal", "unset"));
    EXPECT_FALSE(seen.value("protocolVersion", "").empty());
    EXPECT_EQ("StdioTestClient", seen.value("clientName", ""));
}

// ---------------------------------------------------------------------------
// Shutdown and admission
// ---------------------------------------------------------------------------

TEST_F(StdioTest, StopFromAnotherThreadReturnsPromptly) {
    srv_ = make_server();
    // Fixture members, not test-body locals: the cleanup hook runs inside
    // the server's teardown, and the members outlive every point the hook
    // can still fire from.
    cleanup_calls_ = 0;
    cleanup_sid_.clear();
    srv_->register_session_cleanup(
        "stdio-test", [this](const std::string& sid) {
            std::lock_guard<std::mutex> lock(cleanup_mutex_);
            cleanup_sid_ = sid;
            ++cleanup_calls_;
        });
    run_stdio();
    wait_stdio_active();

    // The reader is parked in poll(); stop() must wake it and wait for the
    // teardown, all within a second.
    const auto t0 = std::chrono::steady_clock::now();
    auto stopping = std::async(std::launch::async, [this] { srv_->stop(); });
    const auto ready =
        stopping.wait_for(std::chrono::seconds(1)) == std::future_status::ready;
    const auto elapsed = std::chrono::steady_clock::now() - t0;

    EXPECT_TRUE(ready) << "stop() did not finish within 1s";
    EXPECT_LT(elapsed, std::chrono::seconds(1)) << "stop() took "
                                                << elapsed.count() << "ms";
    EXPECT_EQ(std::future_status::ready,
              run_.wait_for(std::chrono::seconds(1)))
        << "start_stdio did not return after stop()";
    {
        std::lock_guard<std::mutex> lock(cleanup_mutex_);
        EXPECT_EQ(1, cleanup_calls_);
        EXPECT_EQ("stdio", cleanup_sid_);
    }
    expect_quiet(100);
}

TEST_F(StdioTest, ClosingInputFdReturns) {
    srv_ = make_server();
    run_stdio();

    write_frame(rpc_frame(1, "ping"));
    close_input();

    // The EOF drain answers the ping before the reader exits, so the
    // half-close pattern (write, close stdin, read the answers) works.
    const json ping = read_frame();
    EXPECT_EQ(1, ping.value("id", 0));
    EXPECT_TRUE(ping.contains("result"));

    EXPECT_EQ(std::future_status::ready,
              run_.wait_for(std::chrono::seconds(2)))
        << "start_stdio did not return after the input closed";
    // Teardown completed: the session is gone and nothing writes again.
    EXPECT_TRUE(srv_->get_sessions().empty());
    expect_quiet(100);
}

TEST_F(StdioTest, StartRefusedWhileStdioRuns) {
    srv_ = make_server();
    run_stdio();
    wait_stdio_active();

    // start() sees the server already running and refuses to bind HTTP.
    auto started = std::async(std::launch::async, [this] { return srv_->start(false); });
    ASSERT_EQ(std::future_status::ready, started.wait_for(std::chrono::seconds(1)));
    EXPECT_TRUE(started.get());  // "already running", nothing bound

    // A second start_stdio() returns at once instead of starting a second
    // reader.
    auto refused = std::async(std::launch::async,
                              [this] { srv_->start_stdio(in_pipe_[0], out_pipe_[1]); });
    EXPECT_EQ(std::future_status::ready, refused.wait_for(std::chrono::seconds(1)));

    // The original transport is untouched.
    write_frame(rpc_frame(1, "ping"));
    const json ping = read_frame();
    EXPECT_EQ(1, ping.value("id", 0));
    EXPECT_TRUE(ping.contains("result"));
}

TEST_F(StdioTest, SecondStartStdioAfterEofIsRefused) {
    srv_ = make_server();
    run_stdio();
    wait_stdio_active();

    write_frame(rpc_frame(1, "ping"));
    close_input();
    const json ping = read_frame();
    EXPECT_EQ(1, ping.value("id", 0));
    ASSERT_EQ(std::future_status::ready,
              run_.wait_for(std::chrono::seconds(2)))
        << "first transport did not return at EOF";

    // The done-promise is single-use: a second start_stdio on the same
    // server must refuse immediately and must not throw. The race the
    // admission re-check closes is not deterministic without sleeps, so
    // this covers the cheap deterministic case only.
    auto refused = std::async(std::launch::async,
                              [this] { srv_->start_stdio(in_pipe_[0], out_pipe_[1]); });
    EXPECT_EQ(std::future_status::ready, refused.wait_for(std::chrono::seconds(2)));
    EXPECT_NO_THROW(refused.get());
    expect_quiet(100);
}

// ---------------------------------------------------------------------------
// stop() raised from stdio callbacks: every one of those threads runs server
// code, so stop() from inside it must defer to its own thread instead of
// waiting for a shutdown that joins the caller.
// ---------------------------------------------------------------------------

TEST_F(StdioTest, StopFromToolHandlerDoesNotDeadlock) {
    srv_ = make_server();
    cleanup_calls_ = 0;
    cleanup_sid_.clear();
    srv_->register_session_cleanup(
        "stdio-test", [this](const std::string& sid) {
            std::lock_guard<std::mutex> lock(cleanup_mutex_);
            cleanup_sid_ = sid;
            ++cleanup_calls_;
        });
    // The tool stops the server from its pool worker. An inline stop() here
    // would run stop_impl on the worker, whose done-future wait needs the
    // reader's teardown, whose wait_idle waits for this very worker.
    auto stopper = tool_builder("stopper")
        .with_description("Stops the server")
        .build();
    srv_->register_tool(stopper, [this](const json&, const std::string&) -> json {
        srv_->stop();
        return json::array({{{"type", "text"}, {"text", "stopped"}}});
    });
    run_stdio();
    wait_stdio_active();
    handshake();

    write_frame(rpc_frame(1, "tools/call",
                          {{"name", "stopper"}, {"arguments", json::object()}}));

    // The deferred stop lets the task finish, so the reply still reaches the
    // wire before the transport goes down; then both returns are bounded.
    const json reply = read_frame();
    EXPECT_EQ(1, reply.value("id", 0));
    EXPECT_TRUE(reply.contains("result")) << reply.dump();
    EXPECT_EQ(std::future_status::ready,
              run_.wait_for(std::chrono::seconds(2)))
        << "start_stdio did not return after stop() from a tool handler";
    {
        std::lock_guard<std::mutex> lock(cleanup_mutex_);
        EXPECT_EQ(1, cleanup_calls_);
        EXPECT_EQ("stdio", cleanup_sid_);
    }
    expect_quiet(100);
}

TEST_F(StdioTest, StopFromNotificationHandlerDoesNotDeadlock) {
    srv_ = make_server();
    cleanup_calls_ = 0;
    cleanup_sid_.clear();
    srv_->register_session_cleanup(
        "stdio-test", [this](const std::string& sid) {
            std::lock_guard<std::mutex> lock(cleanup_mutex_);
            cleanup_sid_ = sid;
            ++cleanup_calls_;
        });
    // Notifications run inline on the reader thread, so a stop() here runs
    // on that same thread: inline it would wait for a teardown only this
    // thread can perform.
    srv_->register_notification("test/stop", [this](const json&, const std::string&) {
        srv_->stop();
    });
    run_stdio();
    wait_stdio_active();

    write_frame(notify_frame("test/stop"));

    EXPECT_EQ(std::future_status::ready,
              run_.wait_for(std::chrono::seconds(2)))
        << "start_stdio did not return after stop() from a notification handler";
    {
        std::lock_guard<std::mutex> lock(cleanup_mutex_);
        EXPECT_EQ(1, cleanup_calls_);
        EXPECT_EQ("stdio", cleanup_sid_);
    }
    expect_quiet(100);
}

TEST_F(StdioTest, StopFromCleanupHookAtEofDoesNotDeadlock) {
    srv_ = make_server();
    cleanup_calls_ = 0;
    cleanup_sid_.clear();
    // The cleanup hook runs inside the reader's own teardown. On the EOF
    // path an inline stop() there waits for a done-future only this thread
    // sets; the deferred path hands shutdown to its own thread.
    srv_->register_session_cleanup(
        "stdio-test", [this](const std::string& sid) {
            {
                std::lock_guard<std::mutex> lock(cleanup_mutex_);
                cleanup_sid_ = sid;
                ++cleanup_calls_;
            }
            srv_->stop();
        });
    run_stdio();
    wait_stdio_active();

    write_frame(rpc_frame(1, "ping"));
    close_input();

    // EOF drains the ping, teardown runs the hook, whose stop() defers, and
    // the transport still returns with the session closed exactly once.
    const json ping = read_frame();
    EXPECT_EQ(1, ping.value("id", 0));
    EXPECT_TRUE(ping.contains("result"));
    EXPECT_EQ(std::future_status::ready,
              run_.wait_for(std::chrono::seconds(2)))
        << "start_stdio did not return after stop() from a cleanup hook";
    {
        std::lock_guard<std::mutex> lock(cleanup_mutex_);
        EXPECT_EQ(1, cleanup_calls_);
        EXPECT_EQ("stdio", cleanup_sid_);
    }
    expect_quiet(100);
}

} // namespace

#endif  // !_WIN32