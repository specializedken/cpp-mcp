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

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <future>
#include <memory>
#include <string>
#include <thread>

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

    for (const json& expected_id : {json(-7), json(2), json("ping-id")}) {
        const json res = read_frame();
        EXPECT_EQ(expected_id, res.value("id", json()));
        EXPECT_TRUE(res.contains("result"));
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

} // namespace

#endif  // !_WIN32