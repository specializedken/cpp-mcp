/**
 * @file mcp_modern_stdio_test.cpp
 * @brief The 2026-07-28 protocol over the stdio transport (stage 10).
 *
 * Same pipe fixture as the legacy stdio tests (stdio_test_fixture.h). Every
 * wait is bounded: replies by read_frame (3 s), silence by expect_quiet
 * (at most 400 ms), handler gates by a deadline and a scope guard that
 * releases them, teardown by the fixture (5 s). No ports are bound.
 */

#include "stdio_test_fixture.h"

#include <fcntl.h>

#include <set>

#ifndef _WIN32

namespace {

const char* const kVer = "io.modelcontextprotocol/protocolVersion";
const char* const kCaps = "io.modelcontextprotocol/clientCapabilities";
const char* const kLogLevel = "io.modelcontextprotocol/logLevel";

// Modern per-request _meta, optionally with a logLevel.
json modern_meta(const std::string& log_level = "", const std::string& version = "2026-07-28") {
    json meta = {{kVer, version}, {kCaps, json::object()}};
    if (!log_level.empty()) meta[kLogLevel] = log_level;
    return meta;
}

// params with modern _meta merged in.
json modern_params(json params = json::object(), const std::string& log_level = "") {
    params["_meta"] = modern_meta(log_level);
    return params;
}

// A one-shot gate a handler waits on; open() is idempotent and the guard
// opens it on scope exit so a failing assertion cannot strand a worker.
struct gate {
    std::promise<void> p;
    std::shared_future<void> f{p.get_future().share()};
    std::atomic<bool> opened{false};
    void open() {
        if (!opened.exchange(true)) p.set_value();
    }
    bool wait(int ms) const {
        return f.wait_for(std::chrono::milliseconds(ms)) == std::future_status::ready;
    }
};

// Redirects fd 2 into a pipe for the lifetime of the object; the pipe is
// read non-blocking, so drain() never waits.
class stderr_capture {
public:
    stderr_capture() {
        int fds[2];
        if (pipe(fds) != 0) return;
        saved_ = dup(2);
        read_fd_ = fds[0];
        ::fcntl(read_fd_, F_SETFL, ::fcntl(read_fd_, F_GETFL) | O_NONBLOCK);
        dup2(fds[1], 2);
        close(fds[1]);
    }
    ~stderr_capture() {
        if (saved_ >= 0) {
            dup2(saved_, 2);
            close(saved_);
        }
        if (read_fd_ >= 0) close(read_fd_);
    }
    // Everything written to stderr since the last drain.
    std::string drain() {
        std::string out;
        char buf[4096];
        ssize_t n;
        while (read_fd_ >= 0 && (n = ::read(read_fd_, buf, sizeof(buf))) > 0) {
            out.append(buf, static_cast<size_t>(n));
        }
        return out;
    }

private:
    int saved_ = -1;
    int read_fd_ = -1;
};

class ModernStdioTest : public StdioTest {
protected:
    // Handler gates and flags live in the fixture, which outlives the worker
    // threads: TearDown opens the gate first, then stops the server.
    void TearDown() override {
        hold_.open();
        StdioTest::TearDown();
    }
    // The reader handles notifications inline, but the test only knows it
    // has done so once the effect is visible: wait (2 s, polling) until the
    // cancel has landed on the pending record of request `id`.
    void wait_cancel_landed(int id) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!server_test_access::stdio_pending_cancelled(*srv_, json(id).dump())) {
            if (std::chrono::steady_clock::now() > deadline) {
                ADD_FAILURE() << "the cancel for request " << id << " never landed";
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    void wait_started() {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!started_ && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_TRUE(started_.load()) << "request 1 never started";
    }
    gate hold_;
    std::atomic<bool> started_{false};
    std::atomic<bool> ran_{false};

    std::unique_ptr<server> make_modern_server(protocol_eras era = protocol_eras::both,
                                               size_t pool = 4) {
        server::configuration conf;
        conf.name = "StdioTestServer";
        conf.version = "1.0.0";
        conf.protocol_eras = era;
        conf.threadpool_size = pool;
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
};

// A client that never sends initialize: discover, then list and call.
TEST_F(ModernStdioTest, DiscoverFirstClientServesListAndCall) {
    srv_ = make_modern_server();
    run_stdio();

    write_frame(rpc_frame(1, "server/discover", modern_params()));
    const json discover = read_frame();
    EXPECT_EQ(1, discover.value("id", 0));
    ASSERT_TRUE(discover.contains("result")) << discover.dump();
    EXPECT_EQ("complete", discover["result"].value("resultType", ""));
    ASSERT_TRUE(discover["result"].contains("supportedVersions"));
    EXPECT_EQ("2026-07-28", discover["result"]["supportedVersions"][0]);
    EXPECT_EQ("StdioTestServer",
              discover["result"]["_meta"]["io.modelcontextprotocol/serverInfo"].value("name", ""));

    write_frame(rpc_frame(2, "tools/list", modern_params()));
    const json list = read_frame();
    EXPECT_EQ(2, list.value("id", 0));
    ASSERT_TRUE(list.contains("result")) << list.dump();
    EXPECT_EQ("complete", list["result"].value("resultType", ""));
    ASSERT_EQ(1u, list["result"]["tools"].size());
    EXPECT_EQ("echo", list["result"]["tools"][0].value("name", ""));

    write_frame(rpc_frame(
        3, "tools/call",
        modern_params({{"name", "echo"}, {"arguments", {{"text", "hi"}}}})));
    const json call = read_frame();
    EXPECT_EQ(3, call.value("id", 0));
    ASSERT_TRUE(call.contains("result")) << call.dump();
    EXPECT_EQ("complete", call["result"].value("resultType", ""));
    EXPECT_EQ("hi", call["result"]["content"][0].value("text", ""));

    expect_quiet(150);
    // The process never initialized: no session was created for it.
    EXPECT_TRUE(srv_->get_active_sessions().empty());
}

// A modern error the client must not fall back from.
TEST_F(ModernStdioTest, UnsupportedModernVersionProbeGetsMinus32022) {
    srv_ = make_modern_server();
    run_stdio();

    write_frame(rpc_frame(1, "server/discover",
                          {{"_meta", modern_meta("", "2099-01-01")}}));
    const json res = read_frame();
    EXPECT_EQ(1, res.value("id", 0));
    ASSERT_TRUE(res.contains("error")) << res.dump();
    EXPECT_EQ(-32022, res["error"].value("code", 0));
    EXPECT_EQ("2099-01-01", res["error"]["data"].value("requested", ""));
    const json supported = res["error"]["data"]["supported"];
    EXPECT_NE(std::find(supported.begin(), supported.end(), json("2026-07-28")),
              supported.end());
}

// Under the modern era a legacy version in _meta is a recognised modern
// refusal too, listing only the modern versions.
TEST_F(ModernStdioTest, ModernEraRefusesLegacyVersionProbeWithSupported) {
    srv_ = make_modern_server(protocol_eras::modern);
    run_stdio();

    write_frame(rpc_frame(1, "server/discover",
                          {{"_meta", modern_meta("", "2025-11-25")}}));
    const json res = read_frame();
    ASSERT_TRUE(res.contains("error")) << res.dump();
    EXPECT_EQ(-32022, res["error"].value("code", 0));
    EXPECT_EQ(json::array({"2026-07-28"}), res["error"]["data"]["supported"]);
}

// A legacy client that sends initialize first keeps legacy semantics: a
// later request carrying modern _meta rides the legacy path (D7).
TEST_F(ModernStdioTest, InitializeFirstClientStaysLegacy) {
    srv_ = make_modern_server();
    run_stdio();
    handshake();

    write_frame(rpc_frame(
        1, "tools/call",
        {{"name", "echo"}, {"arguments", {{"text", "legacy"}}}}));
    const json legacy = read_frame();
    ASSERT_TRUE(legacy.contains("result")) << legacy.dump();
    EXPECT_FALSE(legacy["result"].contains("resultType"));

    write_frame(rpc_frame(
        2, "tools/call",
        modern_params({{"name", "echo"}, {"arguments", {{"text", "meta"}}}})));
    const json meta = read_frame();
    ASSERT_TRUE(meta.contains("result")) << meta.dump();
    EXPECT_FALSE(meta["result"].contains("resultType"))
        << "a modern-_meta request after initialize must ride the legacy path";
    EXPECT_EQ("meta", meta["result"]["content"][0].value("text", ""));

    const auto sessions = srv_->get_sessions();
    ASSERT_EQ(1u, sessions.size());
    EXPECT_EQ(2u, sessions[0].tool_call_count);
}

TEST_F(ModernStdioTest, ModernEraRefusesInitializeWithSupported) {
    srv_ = make_modern_server(protocol_eras::modern);
    run_stdio();

    write_frame(initialize_frame(1));
    const json res = read_frame();
    EXPECT_EQ(1, res.value("id", 0));
    ASSERT_TRUE(res.contains("error")) << res.dump();
    EXPECT_EQ(json::array({"2026-07-28"}), res["error"]["data"]["supported"]);
}

// A legacy-only server ignores modern _meta: the probe draws a non-modern
// error, which is the client's cue to fall back to initialize.
TEST_F(ModernStdioTest, LegacyEraDiscoverProbeGetsLegacyAnswer) {
    srv_ = make_modern_server(protocol_eras::legacy);
    run_stdio();

    write_frame(rpc_frame(1, "server/discover", modern_params()));
    const json res = read_frame();
    ASSERT_TRUE(res.contains("error")) << res.dump();
    const int code = res["error"].value("code", 0);
    EXPECT_NE(-32022, code);
    EXPECT_NE(-32020, code);
    EXPECT_EQ(-32600, code);
    EXPECT_FALSE(res["error"].contains("data") &&
                 res["error"]["data"].contains("supported"));

    // And the fallback works.
    write_frame(initialize_frame(2));
    const json init = read_frame();
    EXPECT_TRUE(init.contains("result")) << init.dump();
}

// A slow call then a fast one: the fast reply is written first, and each
// reply carries its own id.
TEST_F(ModernStdioTest, InterleavedModernRequestsReplyByCompletion) {
    srv_ = make_modern_server();
    auto slow = tool_builder("slow").with_description("Slow").build();
    srv_->register_tool(slow, [this](const json&, const std::string&) -> json {
        hold_.wait(4000);
        return json::array({{{"type", "text"}, {"text", "slow-done"}}});
    });
    run_stdio();

    write_frame(rpc_frame(1, "tools/call", modern_params({{"name", "slow"}})));
    write_frame(rpc_frame(2, "tools/list", modern_params()));

    const json first = read_frame();
    EXPECT_EQ(2, first.value("id", 0)) << first.dump();
    ASSERT_TRUE(first.contains("result"));
    EXPECT_TRUE(first["result"].contains("tools"));

    hold_.open();
    const json second = read_frame();
    EXPECT_EQ(1, second.value("id", 0)) << second.dump();
    ASSERT_TRUE(second.contains("result"));
    EXPECT_EQ("slow-done", second["result"]["content"][0].value("text", ""));
}

// One id namespace per process: refused while the first is in flight, a
// legacy-shaped and a modern request collide the same way, and the id is
// free again once the reply is out.
TEST_F(ModernStdioTest, DuplicateIdRefusedWhileRunningAndReusedAfter) {
    srv_ = make_modern_server();
    auto slow = tool_builder("slow").with_description("Slow").build();
    srv_->register_tool(slow, [this](const json&, const std::string&) -> json {
        started_ = true;
        hold_.wait(4000);
        return json::array({{{"type", "text"}, {"text", "slow-done"}}});
    });
    run_stdio();

    write_frame(rpc_frame(7, "tools/call", modern_params({{"name", "slow"}})));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!started_ && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    ASSERT_TRUE(started_.load());

    write_frame(rpc_frame(7, "tools/list", modern_params()));
    const json dup = read_frame();
    EXPECT_EQ(7, dup.value("id", 0));
    ASSERT_TRUE(dup.contains("error")) << dup.dump();
    EXPECT_EQ(-32600, dup["error"].value("code", 0));

    hold_.open();
    const json done = read_frame();
    EXPECT_EQ(7, done.value("id", 0));
    ASSERT_TRUE(done.contains("result")) << done.dump();

    write_frame(rpc_frame(7, "tools/list", modern_params()));
    const json again = read_frame();
    EXPECT_EQ(7, again.value("id", 0));
    EXPECT_TRUE(again.contains("result")) << again.dump();
    EXPECT_EQ(0u, server_test_access::in_flight_total(*srv_));
}

// Broadcasts reach only initialized sessions; a process that never
// initialized receives none (decision 3, broadcast half).
TEST_F(ModernStdioTest, BroadcastsSkipAProcessThatNeverInitialized) {
    srv_ = make_modern_server();
    run_stdio();
    wait_stdio_active();

    write_frame(rpc_frame(1, "server/discover", modern_params()));
    ASSERT_TRUE(read_frame().contains("result"));

    srv_->broadcast_notification(request::create_notification("tools/list_changed"));
    srv_->broadcast_log("emergency", "test", json("nobody asked"));
    expect_quiet(300);
}

// Debug logging goes to stderr only: every stdout line stays a JSON-RPC
// message while the server handles modern traffic.
TEST_F(ModernStdioTest, StdoutStaysCleanAtDebugInModernMode) {
    struct level_restorer {
        ~level_restorer() { set_log_level(log_level::info); }
    } restorer;
    set_log_level(log_level::debug);

    srv_ = make_modern_server();
    auto noisy = tool_builder("noisy").with_description("Noisy").build();
    srv_->register_tool(noisy, [srv = srv_.get()](const json&, const request_context& ctx) -> json {
        LOG_DEBUG("noisy marker fired");
        srv->send_log(ctx, "info", "noisy", json("a line"));
        return json::array({{{"type", "text"}, {"text", "ok"}}});
    });
    run_stdio();

    write_frame(rpc_frame(1, "server/discover", modern_params()));
    EXPECT_TRUE(read_frame().contains("result"));
    write_frame(rpc_frame(2, "tools/call", modern_params({{"name", "noisy"}}, "debug")));
    const json note = read_frame();
    EXPECT_EQ("notifications/message", note.value("method", ""));
    const json res = read_frame();
    EXPECT_EQ(2, res.value("id", 0));
    EXPECT_TRUE(res.contains("result"));
    write_frame(rpc_frame(3, "no/such/method", modern_params()));
    const json err = read_frame();
    EXPECT_EQ(-32601, err["error"].value("code", 0));
    expect_quiet(150);
}

// Decisions 2 and 3: a process that never initialized a legacy session gets
// no server request and no session-addressed notification, whichever way
// the server tries to send one. The same calls reach a legacy client.
TEST_F(ModernStdioTest, NoServerRequestsOrUnsolicitedOutputToModernClient) {
    srv_ = make_modern_server();
    run_stdio();
    wait_stdio_active();
    write_frame(rpc_frame(1, "server/discover", modern_params()));
    ASSERT_TRUE(read_frame().contains("result"));

    auto fire = [this] {
        request ping = request::create("ping");
        ping.id = "s2c-1";
        srv_->send_request("stdio", ping);
        srv_->broadcast_notification(request::create_notification("tools/list_changed"));
        srv_->broadcast_log("emergency", "test", json("unsolicited"));
        srv_->send_log("stdio", "emergency", "test", json("session form"));
        srv_->send_progress("stdio", "tok", 1, 2, "session form");
    };

    {
        stderr_capture err;
        fire();
        expect_quiet(300);
        const std::string logged = err.drain();
        EXPECT_NE(std::string::npos, logged.find("dropped a server-initiated request"))
            << logged;
    }

    // Handshake: the same five calls now reach the client. The two
    // broadcasts and the session-form log/progress are notifications, the
    // first is the request.
    handshake();
    write_frame(rpc_frame(2, "ping"));
    ASSERT_TRUE(read_frame().contains("result"));
    fire();
    const json req = read_frame();
    EXPECT_EQ("ping", req.value("method", ""));
    EXPECT_EQ("s2c-1", req.value("id", ""));
    EXPECT_EQ("notifications/tools/list_changed",
              read_frame().value("method", "")) ;
    EXPECT_EQ("notifications/message", read_frame().value("method", ""));
    EXPECT_EQ("notifications/message", read_frame().value("method", ""));
    EXPECT_EQ("notifications/progress", read_frame().value("method", ""));
    expect_quiet(150);
}

// A handler on a modern request that uses the session-id forms writes
// nothing (it has no request id to tie them to); the context forms still
// reach the client.
TEST_F(ModernStdioTest, ModernHandlerSessionFormsWriteNothingContextFormsWork) {
    srv_ = make_modern_server();
    auto probe = tool_builder("probe").with_description("Probe").build();
    srv_->register_tool(probe, [srv = srv_.get()](const json&, const request_context& ctx) -> json {
        srv->send_progress(ctx.session_id, "tok", 1, 2, "session form");
        srv->send_log(ctx.session_id, "emergency", "probe", json("session form"));
        srv->send_progress(ctx, "tok", 2, 2, "ctx form");
        srv->send_log(ctx, "error", "probe", json("ctx form"));
        return json::array({{{"type", "text"}, {"text", "ok"}}});
    });
    run_stdio();

    write_frame(rpc_frame(1, "tools/call", modern_params({{"name", "probe"}}, "debug")));
    const json progress = read_frame();
    EXPECT_EQ("notifications/progress", progress.value("method", ""));
    EXPECT_EQ("ctx form", progress["params"].value("message", ""));
    const json log = read_frame();
    EXPECT_EQ("notifications/message", log.value("method", ""));
    EXPECT_EQ("ctx form", log["params"].value("data", ""));
    const json res = read_frame();
    EXPECT_EQ(1, res.value("id", 0));
    EXPECT_TRUE(res.contains("result"));
    expect_quiet(150);
}

// notifications/initialized alone does not make the process legacy: it
// needs an answered initialize first, and under the modern era it never does.
TEST_F(ModernStdioTest, StrayInitializedNotificationDoesNotMakeProcessLegacy) {
    srv_ = make_modern_server();
    run_stdio();
    wait_stdio_active();

    write_frame(notify_frame("notifications/initialized"));
    write_frame(rpc_frame(1, "tools/list", modern_params()));
    const json list = read_frame();
    ASSERT_TRUE(list.contains("result")) << list.dump();
    EXPECT_EQ("complete", list["result"].value("resultType", ""))
        << "the process must still serve modern requests statelessly";
    EXPECT_TRUE(srv_->get_active_sessions().empty());
    srv_->broadcast_notification(request::create_notification("tools/list_changed"));
    expect_quiet(300);
}

TEST_F(ModernStdioTest, ModernEraIgnoresInitializedNotificationAfterRefusedInitialize) {
    srv_ = make_modern_server(protocol_eras::modern);
    run_stdio();
    wait_stdio_active();

    write_frame(initialize_frame(1));
    ASSERT_TRUE(read_frame().contains("error"));
    write_frame(notify_frame("notifications/initialized"));
    write_frame(rpc_frame(2, "tools/list", modern_params()));
    const json list = read_frame();
    ASSERT_TRUE(list.contains("result")) << list.dump();
    EXPECT_EQ("complete", list["result"].value("resultType", ""));
    EXPECT_TRUE(srv_->get_active_sessions().empty());
    request ping = request::create("ping");
    ping.id = "s2c";
    srv_->send_request("stdio", ping);
    expect_quiet(300);
}

// Decision 4: after the client cancels a modern request, nothing more is
// written for it: no progress, no log, no reply. `early` cancels before the
// handler has emitted anything.
class CancelFixture : public ModernStdioTest {
protected:
    void install(bool early) {
        srv_ = make_modern_server(protocol_eras::both, 2);
        started_seen_ = started_.get_future().share();
        finished_seen_ = finished_.get_future().share();
        srv_->register_method(
            "modern/work",
            [this, early](const json&, const request_context& ctx) -> json {
                if (!early) {
                    srv_->send_progress(ctx, "tok", 1, 3, "before");
                    srv_->send_log(ctx, "error", "work", json("before"));
                }
                started_.set_value();
                const auto deadline =
                    std::chrono::steady_clock::now() + std::chrono::seconds(4);
                while (!srv_->is_cancelled(ctx) &&
                       std::chrono::steady_clock::now() < deadline) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(2));
                }
                saw_cancel_ = srv_->is_cancelled(ctx);
                // Everything below is after the cancel.
                srv_->send_progress(ctx, "tok", 2, 3, "after");
                srv_->send_log(ctx, "error", "work", json("after"));
                srv_->send_log(ctx.session_id, "error", "work", json("after, session form"));
                finished_.set_value();
                return {{"done", true}};
            });
    }
    std::promise<void> started_, finished_;
    std::shared_future<void> started_seen_, finished_seen_;
    std::atomic<bool> saw_cancel_{false};
};

TEST_F(CancelFixture, CancelledModernRequestSendsNothingFurther) {
    install(false);
    run_stdio();
    write_frame(rpc_frame(9, "modern/work", modern_params(json::object(), "debug")));
    ASSERT_EQ(std::future_status::ready, started_seen_.wait_for(std::chrono::seconds(2)));

    EXPECT_EQ("notifications/progress", read_frame().value("method", ""));
    EXPECT_EQ("notifications/message", read_frame().value("method", ""));

    write_frame(notify_frame("notifications/cancelled", {{"requestId", 9}}));
    ASSERT_EQ(std::future_status::ready, finished_seen_.wait_for(std::chrono::seconds(4)));
    EXPECT_TRUE(saw_cancel_.load());
    expect_quiet(400);  // no progress, no log, no response
    EXPECT_EQ(0u, server_test_access::in_flight_total(*srv_));
    EXPECT_EQ(0u, server_test_access::stdio_pending_total(*srv_));

    // The id is reusable and the process unharmed.
    write_frame(rpc_frame(9, "tools/list", modern_params()));
    const json again = read_frame();
    EXPECT_EQ(9, again.value("id", 0));
    EXPECT_TRUE(again.contains("result")) << again.dump();
}

TEST_F(CancelFixture, CancelBeforeAnyOutputSendsNothing) {
    install(true);
    run_stdio();
    write_frame(rpc_frame(9, "modern/work", modern_params(json::object(), "debug")));
    ASSERT_EQ(std::future_status::ready, started_seen_.wait_for(std::chrono::seconds(2)));
    write_frame(notify_frame("notifications/cancelled", {{"requestId", 9}}));
    ASSERT_EQ(std::future_status::ready, finished_seen_.wait_for(std::chrono::seconds(4)));
    expect_quiet(400);
}

// A cancel for an id nobody is running is ignored, and a completed request
// still gets its reply when the cancel arrives late.
TEST_F(ModernStdioTest, CancelForUnknownOrFinishedRequestIsIgnored) {
    srv_ = make_modern_server();
    run_stdio();
    write_frame(notify_frame("notifications/cancelled", {{"requestId", 999}}));
    write_frame(rpc_frame(1, "tools/list", modern_params()));
    ASSERT_TRUE(read_frame().contains("result"));
    write_frame(notify_frame("notifications/cancelled", {{"requestId", 1}}));
    write_frame(rpc_frame(2, "tools/list", modern_params()));
    const json second = read_frame();
    EXPECT_EQ(2, second.value("id", 0));
    EXPECT_TRUE(second.contains("result"));
    expect_quiet(150);
    EXPECT_EQ(0u, server_test_access::stdio_pending_total(*srv_));
}

// A request still waiting in the pool queue is cancelled too: the handler
// never runs and nothing is written for it. A legacy request in the same
// spot still runs and replies, but sees the cancel.
TEST_F(ModernStdioTest, CancelBeforeStartDropsQueuedRequest) {
    srv_ = make_modern_server(protocol_eras::both, 1);
    srv_->register_method("modern/hold", [this](const json&, const request_context&) -> json {
        started_ = true;
        hold_.wait(4000);
        return {{"held", true}};
    });
    srv_->register_method("modern/queued", [this](const json&, const request_context&) -> json {
        ran_ = true;
        return {{"queued", true}};
    });
    run_stdio();
    write_frame(rpc_frame(1, "modern/hold", modern_params()));
    wait_started();  // request 1 holds the only worker, so 2 is truly queued
    write_frame(rpc_frame(2, "modern/queued", modern_params()));
    write_frame(notify_frame("notifications/cancelled", {{"requestId", 2}}));
    wait_cancel_landed(2);
    // Replies are written by the single worker, in order, after the gate.
    hold_.open();
    const json first = read_frame();
    EXPECT_EQ(1, first.value("id", 0));
    expect_quiet(400);
    EXPECT_FALSE(ran_.load());
    EXPECT_EQ(0u, server_test_access::stdio_pending_total(*srv_));
    EXPECT_EQ(0u, server_test_access::in_flight_total(*srv_));
}

TEST_F(ModernStdioTest, CancelBeforeStartIsNotLostForLegacyRequests) {
    srv_ = make_modern_server(protocol_eras::both, 1);
    auto holder = tool_builder("hold").with_description("Hold").build();
    srv_->register_tool(holder, [this](const json&, const std::string&) -> json {
        started_ = true;
        hold_.wait(4000);
        return json::array({{{"type", "text"}, {"text", "held"}}});
    });
    auto watch = tool_builder("watch").with_description("Watch").build();
    srv_->register_tool(watch, [srv = srv_.get()](const json&, const std::string& sid) -> json {
        return json::array({{{"type", "text"},
                             {"text", srv->is_cancelled(json(2), sid) ? "cancelled" : "not-cancelled"}}});
    });
    run_stdio();
    handshake();
    write_frame(rpc_frame(1, "tools/call", {{"name", "hold"}}));
    wait_started();
    write_frame(rpc_frame(2, "tools/call", {{"name", "watch"}}));
    write_frame(notify_frame("notifications/cancelled", {{"requestId", 2}}));
    wait_cancel_landed(2);
    hold_.open();
    EXPECT_EQ(1, read_frame().value("id", 0));
    const json second = read_frame();
    EXPECT_EQ(2, second.value("id", 0));
    ASSERT_TRUE(second.contains("result")) << second.dump();  // legacy still replies
    EXPECT_EQ("cancelled", second["result"]["content"][0].value("text", ""));
}

// An id is in flight from the moment it is read: a duplicate of a queued
// request is refused at once, whichever era either request belongs to.
TEST_F(ModernStdioTest, DuplicateIdRefusedWhileQueued) {
    srv_ = make_modern_server(protocol_eras::both, 1);
    srv_->register_method("modern/hold", [this](const json&, const request_context&) -> json {
        hold_.wait(4000);
        return {{"held", true}};
    });
    run_stdio();
    write_frame(rpc_frame(1, "modern/hold", modern_params()));
    write_frame(rpc_frame(2, "tools/list", modern_params()));  // queued behind 1
    write_frame(rpc_frame(2, "tools/list", modern_params()));  // duplicate of the queued one
    const json dup = read_frame();
    EXPECT_EQ(2, dup.value("id", 0));
    ASSERT_TRUE(dup.contains("error")) << dup.dump();
    EXPECT_EQ(-32600, dup["error"].value("code", 0));
    write_frame(rpc_frame(1, "ping"));  // a legacy-shaped request reusing a running id
    const json dup2 = read_frame();
    EXPECT_EQ(1, dup2.value("id", 0));
    ASSERT_TRUE(dup2.contains("error")) << dup2.dump();

    hold_.open();
    const json a = read_frame();
    const json b = read_frame();
    std::set<int> ids = {a.value("id", 0), b.value("id", 0)};
    EXPECT_EQ((std::set<int>{1, 2}), ids);
    EXPECT_TRUE(a.contains("result") && b.contains("result"));
}

// The client must not answer, and the server asked nothing: the response is
// ignored with a stderr warning while the process is not legacy. A legacy
// session legitimately answers sampling and roots requests: no warning there.
TEST_F(ModernStdioTest, ClientResponseIsIgnoredWithWarning) {
    srv_ = make_modern_server();
    run_stdio();
    wait_stdio_active();
    {
        stderr_capture err;
        write_frame({{"jsonrpc", "2.0"}, {"id", 5}, {"result", json::object()}});
        write_frame({{"jsonrpc", "2.0"}, {"id", 6},
                     {"error", {{"code", -32601}, {"message", "no"}}}});
        expect_quiet(300);
        const std::string logged = err.drain();
        EXPECT_NE(std::string::npos, logged.find("ignoring a JSON-RPC response")) << logged;
    }
    write_frame(rpc_frame(1, "tools/list", modern_params()));
    EXPECT_TRUE(read_frame().contains("result"));

    handshake();
    {
        stderr_capture err;
        write_frame({{"jsonrpc", "2.0"}, {"id", 7}, {"result", json::object()}});
        expect_quiet(300);
        EXPECT_EQ(std::string::npos, err.drain().find("ignoring a JSON-RPC response"));
    }
}

// Closing stdin cancels nothing: a modern request in flight at EOF runs to
// completion, its reply is written, and only then does start_stdio return.
TEST_F(ModernStdioTest, EofLetsInFlightModernRequestFinishAndReply) {
    srv_ = make_modern_server(protocol_eras::both, 2);
    std::atomic<bool> saw_cancel{false};
    srv_->register_method("modern/slow", [this, &saw_cancel](const json&, const request_context& ctx) -> json {
        started_ = true;
        hold_.wait(4000);
        saw_cancel = srv_->is_cancelled(ctx);
        return {{"slow", true}};
    });
    run_stdio();
    write_frame(rpc_frame(1, "modern/slow", modern_params()));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!started_ && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    ASSERT_TRUE(started_.load());

    close_input();
    // Still draining: the handler has not finished, so start_stdio is waiting.
    EXPECT_EQ(std::future_status::timeout, run_.wait_for(std::chrono::milliseconds(300)));

    hold_.open();
    const json reply = read_frame();
    EXPECT_EQ(1, reply.value("id", 0));
    ASSERT_TRUE(reply.contains("result")) << reply.dump();
    EXPECT_EQ("complete", reply["result"].value("resultType", ""));
    EXPECT_EQ(std::future_status::ready, run_.wait_for(std::chrono::seconds(2)));
    EXPECT_FALSE(saw_cancel.load()) << "EOF must not cancel an in-flight request";
}

} // namespace

#endif  // !_WIN32
