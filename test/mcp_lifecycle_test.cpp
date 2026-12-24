#include "mcp_server.h"
#include "mcp_sse_client.h"
#include "server_test_access.h"
#include <algorithm>
#include <fstream>
#include <gtest/gtest.h>
#ifndef _WIN32
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace mcp {
} // namespace mcp

namespace {
using namespace mcp;

json initialize_request() {
    return {{"jsonrpc", "2.0"},
            {"id", 1},
            {"method", "initialize"},
            {"params",
             {{"protocolVersion", MCP_VERSION},
              {"capabilities", json::object()},
              {"clientInfo", {{"name", "LifecycleTest"}, {"version", "1"}}}}}};
}

json rpc_request(const std::string &method, const json &params = json::object(),
                 const json &id = 1) {
    json out = {{"jsonrpc", "2.0"}, {"method", method}, {"params", params}};
    if (!id.is_null()) out["id"] = id;
    return out;
}

class LifecycleTest : public ::testing::Test {
  protected:
    void SetUp() override {
        static int next_port = 9500;
        conf.host = "127.0.0.1";
        conf.port = next_port++;
        conf.max_sessions = 2;
        conf.session_timeout = 0;
        conf.threadpool_size = 2;
        conf.http_thread_pool_size = 4;
        // Legacy HTTP+SSE tests (/message posts, the SSE stream helper and
        // the sse_client reconnect test) need the endpoint, off by default.
        conf.enable_legacy_sse_transport = true;
        srv = std::make_unique<server>(conf);
        ASSERT_TRUE(srv->start(false));
        cli = std::make_unique<httplib::Client>(conf.host, conf.port);
        cli->set_read_timeout(3);
    }
    void TearDown() override {
        if (srv) {
            srv->stop();
        }
    }

    httplib::Result initialize(const json &req = initialize_request()) {
        return cli->Post("/mcp", req.dump(), "application/json");
    }
    std::string initialized_session() {
        auto response = initialize();
        if (!response || response->status != 200 || !response->has_header("Mcp-Session-Id")) {
            return {};
        }
        const auto sid = response->get_header_value("Mcp-Session-Id");
        const auto initialized = rpc_request("notifications/initialized", json::object(), nullptr);
        auto notice = cli->Post("/mcp", {{"Mcp-Session-Id", sid}}, initialized.dump(),
                                "application/json");
        return notice && notice->status == 202 ? sid : std::string{};
    }
    // Calls that block until their handler returns need their own connection.
    std::future<httplib::Result> post_async(const std::string &path, const std::string &sid,
                                            const json &body) {
        return std::async(std::launch::async, [this, path, sid, body] {
            httplib::Client client(conf.host, conf.port);
            client.set_read_timeout(10);
            return client.Post(path, {{"Mcp-Session-Id", sid}}, body.dump(),
                               "application/json");
        });
    }
    server::configuration conf;
    std::mutex cleanup_mutex;
    std::condition_variable cleanup_cv;
    std::vector<std::string> cleaned;
    std::unique_ptr<server> srv;
    std::unique_ptr<httplib::Client> cli;
};

TEST_F(LifecycleTest, InvalidInitializeDoesNotConsumeSessionCapacity) {
    for (int i = 0; i < 6; ++i) {
        auto req = initialize_request();
        if (i % 2 == 0)
            req["params"].erase("protocolVersion");
        else
            req["params"]["clientInfo"]["name"] = 42;
        auto res = initialize(req);
        ASSERT_TRUE(res);
        EXPECT_EQ(200, res->status);
        EXPECT_EQ(-32602, json::parse(res->body)["error"]["code"]);
        EXPECT_FALSE(res->has_header("Mcp-Session-Id"));
        EXPECT_TRUE(srv->get_sessions().empty());
    }
    auto first = initialize();
    auto second = initialize();
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    EXPECT_TRUE(first->has_header("Mcp-Session-Id"));
    EXPECT_TRUE(second->has_header("Mcp-Session-Id"));
    auto overflow = initialize();
    ASSERT_TRUE(overflow);
    EXPECT_EQ(503, overflow->status);
}

TEST_F(LifecycleTest, ThrowingOpenHookReleasesInitializeReservation) {
    srv->register_session_open(
        "test", [](const std::string &) { throw std::runtime_error("host hook failed"); });
    for (int i = 0; i < 4; ++i) {
        auto res = initialize();
        ASSERT_TRUE(res);
        EXPECT_EQ(500, res->status);
        EXPECT_FALSE(res->has_header("Mcp-Session-Id"));
        EXPECT_TRUE(srv->get_sessions().empty());
    }
    srv->register_session_open("test", session_open_handler{});
    auto valid = initialize();
    ASSERT_TRUE(valid);
    EXPECT_EQ(200, valid->status);
    EXPECT_TRUE(valid->has_header("Mcp-Session-Id"));
}

TEST_F(LifecycleTest, StopCleansEachSessionExactlyOnceAndCanRestart) {
    srv->register_session_cleanup("registration-key", [this](const std::string &id) {
        // Both calls must be safe while stop invokes host cleanup.
        (void)srv->get_sessions();
        cleaned.push_back(id);
        if (!srv->is_running())
            srv->stop();
    });
    auto a = initialize();
    auto b = initialize();
    ASSERT_TRUE(a);
    ASSERT_TRUE(b);
    const auto sid_a = a->get_header_value("Mcp-Session-Id");
    const auto sid_b = b->get_header_value("Mcp-Session-Id");
    auto deleted = cli->Delete("/mcp", httplib::Headers{{"Mcp-Session-Id", sid_a}});
    ASSERT_TRUE(deleted);
    EXPECT_EQ(200, deleted->status);
    srv->stop();
    srv->stop();
    EXPECT_EQ((std::vector<std::string>{sid_a, sid_b}), cleaned);
    EXPECT_TRUE(srv->get_sessions().empty());
    EXPECT_TRUE(srv->session_protocol_version(sid_b).empty());
    ASSERT_TRUE(srv->start(false));
    auto c = initialize();
    ASSERT_TRUE(c);
    ASSERT_EQ(200, c->status);
    srv->stop();
    ASSERT_EQ(3u, cleaned.size());
    EXPECT_EQ(c->get_header_value("Mcp-Session-Id"), cleaned.back());
    EXPECT_TRUE(srv->get_sessions().empty());
}

TEST_F(LifecycleTest, ReconnectingSseClientsDoNotAccumulateFinishedThreads) {
    srv->register_session_cleanup("test", [this](const std::string &id) {
        std::lock_guard<std::mutex> lock(cleanup_mutex);
        cleaned.push_back(id);
        cleanup_cv.notify_all();
    });
    for (size_t i = 0; i < 8; ++i) {
        std::vector<std::shared_future<void>> completions;
        {
            sse_client client("http://127.0.0.1:" + std::to_string(conf.port));
            client.set_timeout(2);
            ASSERT_TRUE(client.initialize("reconnecting", "1"));
            EXPECT_LE(server_test_access::heartbeat_count(*srv), 1u);
            completions = server_test_access::heartbeat_completions(*srv);
        }
        {
            std::unique_lock<std::mutex> lock(cleanup_mutex);
            ASSERT_TRUE(cleanup_cv.wait_for(lock, std::chrono::seconds(3),
                                            [&] { return cleaned.size() == i + 1; }));
        }
        for (auto &done : completions) {
            ASSERT_EQ(std::future_status::ready, done.wait_for(std::chrono::seconds(3)));
        }
    }
    srv->stop();
    EXPECT_EQ(0u, server_test_access::heartbeat_count(*srv));
    EXPECT_EQ(8u, cleaned.size());
}

TEST_F(LifecycleTest, DisconnectingStreamableGetKeepsSessionAndPushChannelUsable) {
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    auto dispatcher = server_test_access::dispatcher(*srv, sid);
    const httplib::Headers headers = {{"Mcp-Session-Id", sid}, {"Accept", "text/event-stream"}};

    std::string first_chunk;
    auto first = cli->Get("/mcp", headers, [&](const char *data, size_t n) {
        first_chunk.append(data, n);
        return false; // Cancel this GET without terminating the MCP session.
    });
    EXPECT_EQ(":\n\n", first_chunk);
    EXPECT_FALSE(dispatcher->wait_for_close(std::chrono::seconds(2)));
    ASSERT_TRUE(dispatcher->send_event("event: message\ndata: reconnected\n\n"));

    httplib::Client reconnect(conf.host, conf.port);
    reconnect.set_read_timeout(3);
    std::string received;
    auto second = reconnect.Get("/mcp", headers, [&](const char *data, size_t n) {
        received.append(data, n);
        return received.find("reconnected") == std::string::npos;
    });
    EXPECT_NE(std::string::npos, received.find("reconnected"));
    EXPECT_FALSE(dispatcher->is_closed());
    const auto sessions = srv->get_sessions();
    ASSERT_EQ(1u, sessions.size());
    EXPECT_EQ(sid, sessions.front().session_id);
    auto ping = cli->Post("/mcp", {{"Mcp-Session-Id", sid}},
                          rpc_request("ping").dump(), "application/json");
    ASSERT_TRUE(ping);
    EXPECT_EQ(200, ping->status);
}

// A size bound can arrive as a signed literal, a parsed unsigned value, or an
// integral float such as Python's json.dumps(64.0). All mean the same limit.
TEST_F(LifecycleTest, SchemaSizeLimitsAcceptEveryIntegerEncoding) {
    struct case_data {
        const char *keyword;
        const char *value_type;
        int limit;
        json invalid;
        json valid;
        bool root_bound = false;
    };
    const std::vector<case_data> cases = {
        {"minLength", "string", 3, {{"x", "a"}}, {{"x", "abc"}}},
        {"maxLength", "string", 1, {{"x", "abc"}}, {{"x", "a"}}},
        {"minItems", "array", 3, {{"x", json::array({1})}},
         {{"x", json::array({1, 2, 3})}}},
        {"maxItems", "array", 1, {{"x", json::array({1, 2, 3})}},
         {{"x", json::array({1})}}},
        {"minProperties", "object", 2, {{"x", 1}}, {{"x", 1}, {"y", 2}}, true},
        {"maxProperties", "object", 1, {{"x", 1}, {"y", 2}}, {{"x", 1}}, true},
    };
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    int id = 20;
    for (const auto &test : cases) {
        const auto schema_with = [&](const json &bound) {
            json schema = {{"type", "object"}};
            if (test.root_bound) {
                schema[test.keyword] = bound;
            } else {
                schema["properties"] = {{"x", {{"type", test.value_type},
                                              {test.keyword, bound}}}};
            }
            return schema;
        };
        const std::vector<std::pair<std::string, json>> encodings = {
            {"literal", schema_with(test.limit)},
            {"parsed", json::parse(schema_with(test.limit).dump())},
            {"float", schema_with(static_cast<double>(test.limit))},
        };
        for (const auto &[encoding, schema] : encodings) {
            SCOPED_TRACE(std::string(test.keyword) + " " + encoding);
            tool entry;
            entry.name = std::string(test.keyword) + "-" + encoding;
            entry.description = "size constraint regression";
            entry.parameters_schema = schema;
            int calls = 0;
            srv->register_tool(entry, [&](const json &, const std::string &) -> json {
                ++calls;
                return json::array();
            });
            const auto call = [&](const json &args) {
                auto response = cli->Post("/mcp", {{"Mcp-Session-Id", sid}},
                    rpc_request("tools/call", {{"name", entry.name}, {"arguments", args}}, id++).dump(),
                    "application/json");
                if (!response || response->status != 200) return json::object();
                return json::parse(response->body);
            };
            auto bad = call(test.invalid);
            ASSERT_TRUE(bad.contains("result"));
            EXPECT_TRUE(bad["result"].value("isError", false));
            EXPECT_EQ(0, calls);
            auto good = call(test.valid);
            ASSERT_TRUE(good.contains("result"));
            EXPECT_FALSE(good["result"].value("isError", true));
            EXPECT_EQ(1, calls);
        }
    }
}

// stop() must not return while an accepted legacy callback is running: a host
// frees what its callbacks use as soon as stop() returns. Requests still queued
// are dropped rather than run with their side effects after shutdown began.
TEST_F(LifecycleTest, StopWaitsForRunningLegacyCallbacksAndDropsQueuedOnes) {
    // One pool worker, so the notification queues behind the held method.
    srv->stop();
    conf.threadpool_size = 1;
    srv = std::make_unique<server>(conf);
    ASSERT_TRUE(srv->start(false));
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    struct shared_state {
        std::promise<void> entered, release, hook_ran, stop_returned;
        std::atomic<bool> stop_returned_while_held{false};
        std::atomic<bool> notification_ran{false};
    };
    auto state = std::make_shared<shared_state>();
    auto entered = state->entered.get_future();
    auto hook_ran = state->hook_ran.get_future();
    auto release = state->release.get_future().share();
    auto stop_returned = state->stop_returned.get_future().share();
    srv->register_method("review/hold", [state, release, stop_returned](const json &,
                                                                        const std::string &) {
        state->entered.set_value();
        release.wait();
        // Always a timeout when stop() is correct: it cannot return while
        // this callback is still running.
        state->stop_returned_while_held =
            stop_returned.wait_for(std::chrono::milliseconds(200)) == std::future_status::ready;
        return json::object();
    });
    srv->register_notification("notifications/review", [state](const json &, const std::string &) {
        state->notification_ran = true;
    });
    srv->register_session_cleanup("review",
                                   [state](const std::string &) { state->hook_ran.set_value(); });
    std::future<void> stopped;
    struct release_on_exit {
        std::shared_ptr<shared_state> state;
        ~release_on_exit() {
            try {
                state->release.set_value();
            } catch (const std::future_error &) {
            }
        }
    } guard{state};

    auto hold = cli->Post("/message?session_id=" + sid, rpc_request("review/hold").dump(),
                          "application/json");
    ASSERT_TRUE(hold);
    ASSERT_EQ(202, hold->status);
    ASSERT_EQ(std::future_status::ready, entered.wait_for(std::chrono::seconds(3)));
    auto queued = cli->Post("/message?session_id=" + sid,
                            rpc_request("notifications/review", json::object(), nullptr).dump(),
                            "application/json");
    ASSERT_TRUE(queued);
    ASSERT_EQ(202, queued->status);
    stopped = std::async(std::launch::async, [this, state] {
        srv->stop();
        state->stop_returned.set_value();
    });
    // Cleanup hooks run before stop() waits, so a hook can cancel callbacks.
    EXPECT_EQ(std::future_status::ready, hook_ran.wait_for(std::chrono::seconds(3)));
    state->release.set_value();
    ASSERT_EQ(std::future_status::ready, stopped.wait_for(std::chrono::seconds(3)));
    EXPECT_FALSE(state->stop_returned_while_held);
    EXPECT_FALSE(state->notification_ran);
    EXPECT_TRUE(srv->get_sessions().empty());
}

// A handler may wait for its session's cleanup hook to cancel it. stop() must
// run that hook before it waits for the handler, or neither ever finishes.
TEST_F(LifecycleTest, StopRunsCleanupHooksBeforeWaitingForCallbacks) {
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    struct shared_state {
        std::promise<void> entered, cancel;
        std::atomic<bool> cancelled{false};
    };
    auto state = std::make_shared<shared_state>();
    auto entered = state->entered.get_future();
    auto cancel = state->cancel.get_future().share();
    srv->register_method("review/wait", [state, cancel](const json &, const std::string &) {
        state->entered.set_value();
        state->cancelled =
            cancel.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
        return json::object();
    });
    srv->register_session_cleanup("cancel", [state](const std::string &) {
        try {
            state->cancel.set_value();
        } catch (const std::future_error &) {
        }
    });
    auto call = post_async("/mcp", sid, rpc_request("review/wait"));
    ASSERT_EQ(std::future_status::ready, entered.wait_for(std::chrono::seconds(3)));
    auto stopped = std::async(std::launch::async, [this] { srv->stop(); });
    EXPECT_EQ(std::future_status::ready, stopped.wait_for(std::chrono::seconds(3)));
    EXPECT_TRUE(state->cancelled);
}

// Once stop() closes the listener no notifications/cancelled can arrive, so
// is_cancelled() must report the shutdown itself to handlers that poll it.
TEST_F(LifecycleTest, StopCancelsCallbacksThatPollIsCancelled) {
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    struct shared_state {
        std::promise<void> entered;
        std::atomic<bool> cancelled{false};
    };
    auto state = std::make_shared<shared_state>();
    auto entered = state->entered.get_future();
    server *raw = srv.get();
    srv->register_method("review/poll", [state, raw](const json &, const std::string &session) {
        state->entered.set_value();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!state->cancelled && std::chrono::steady_clock::now() < deadline) {
            state->cancelled = raw->is_cancelled(2, session);
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return json::object();
    });
    auto accepted = cli->Post("/message?session_id=" + sid,
                              rpc_request("review/poll", json::object(), 2).dump(),
                              "application/json");
    ASSERT_TRUE(accepted);
    ASSERT_EQ(202, accepted->status);
    ASSERT_EQ(std::future_status::ready, entered.wait_for(std::chrono::seconds(3)));
    auto stopped = std::async(std::launch::async, [this] { srv->stop(); });
    EXPECT_EQ(std::future_status::ready, stopped.wait_for(std::chrono::seconds(3)));
    EXPECT_TRUE(state->cancelled);
}

// start(true) serves from the caller's thread. A stop() from another thread
// must still wait for HTTP callbacks that are running.
TEST_F(LifecycleTest, BlockingStopWaitsForRunningHttpCallbacks) {
    srv->stop();
    srv = std::make_unique<server>(conf);
    struct shared_state {
        std::promise<void> entered, release;
    };
    auto state = std::make_shared<shared_state>();
    auto entered = state->entered.get_future();
    auto release = state->release.get_future().share();
    srv->register_method("review/hold", [state, release](const json &, const std::string &) {
        state->entered.set_value();
        release.wait();
        return json::object();
    });
    auto serving = std::async(std::launch::async, [this] { return srv->start(true); });
    std::future<void> stopped;
    std::future<httplib::Result> call;
    struct stop_on_exit {
        server &srv;
        std::shared_ptr<shared_state> state;
        ~stop_on_exit() {
            try {
                state->release.set_value();
            } catch (const std::future_error &) {
            }
            srv.stop();
        }
    } guard{*srv, state};

    // Nothing signals when a blocking start() is accepting, so retry.
    std::string sid;
    for (int attempt = 0; attempt < 100 && sid.empty(); ++attempt) {
        sid = initialized_session();
        if (sid.empty()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }
    ASSERT_FALSE(sid.empty());
    call = post_async("/mcp", sid, rpc_request("review/hold"));
    ASSERT_EQ(std::future_status::ready, entered.wait_for(std::chrono::seconds(3)));
    stopped = std::async(std::launch::async, [this] { srv->stop(); });
    EXPECT_EQ(std::future_status::timeout, stopped.wait_for(std::chrono::milliseconds(300)));
    state->release.set_value();
    ASSERT_EQ(std::future_status::ready, stopped.wait_for(std::chrono::seconds(3)));
    ASSERT_EQ(std::future_status::ready, serving.wait_for(std::chrono::seconds(3)));
    EXPECT_TRUE(serving.get());
}

TEST_F(LifecycleTest, CleanupHookCanRequestStopFromHttpWorker) {
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    auto returned = std::make_shared<std::promise<void>>();
    auto returned_future = returned->get_future();
    srv->register_session_cleanup("stop-from-hook", [this, returned](const std::string &) {
        srv->stop();
        try {
            returned->set_value();
        } catch (const std::future_error &) {
        }
    });
    auto deleted = cli->Delete("/mcp", httplib::Headers{{"Mcp-Session-Id", sid}});
    ASSERT_TRUE(deleted);
    EXPECT_EQ(200, deleted->status);
    ASSERT_EQ(std::future_status::ready, returned_future.wait_for(std::chrono::seconds(3)));
    srv->stop(); // Outside a callback this also waits for deferred shutdown.
    EXPECT_FALSE(srv->is_running());
}

TEST_F(LifecycleTest, LegacyMethodCanRequestStopFromPoolWorker) {
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    auto returned = std::make_shared<std::promise<bool>>();
    auto returned_future = returned->get_future();
    srv->register_method("review/stop", [this, returned](const json &, const std::string &) {
        srv->stop();
        // The deferred shutdown is still running, but the server is already
        // no longer running from the caller's point of view.
        returned->set_value(srv->is_running());
        return json::object();
    });
    auto accepted = cli->Post("/message?session_id=" + sid,
                              rpc_request("review/stop").dump(), "application/json");
    ASSERT_TRUE(accepted);
    EXPECT_EQ(202, accepted->status);
    ASSERT_EQ(std::future_status::ready, returned_future.wait_for(std::chrono::seconds(3)));
    EXPECT_FALSE(returned_future.get());
    ASSERT_TRUE(server_test_access::wait_for_stop_completion(*srv));
    EXPECT_TRUE(srv->get_sessions().empty());
    ASSERT_TRUE(srv->start(false));
    EXPECT_FALSE(initialized_session().empty());
    srv->stop();
    EXPECT_FALSE(srv->is_running());
    EXPECT_TRUE(srv->get_sessions().empty());
}

// A session whose only traffic is an open GET stream is in use. With the 30 s
// keepalive and 30 s timeout defaults, the reaper closed it whenever a tick
// fell between the keepalive deadline and the stream's next activity update.
TEST_F(LifecycleTest, OpenGetStreamKeepsIdleSessionAlive) {
    srv->stop();
    conf.session_timeout = 1;
    srv = std::make_unique<server>(conf);
    ASSERT_TRUE(srv->start(false));
    auto reaped = std::make_shared<std::promise<void>>();
    auto reaped_future = reaped->get_future().share();
    srv->register_session_cleanup("reaped", [reaped](const std::string &) {
        try {
            reaped->set_value();
        } catch (const std::future_error &) {
        }
    });
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    httplib::Client stream(conf.host, conf.port);
    stream.set_read_timeout(60);
    auto get = std::async(std::launch::async, [&] {
        return stream.Get("/mcp", httplib::Headers{{"Mcp-Session-Id", sid}, {"Accept", "text/event-stream"}},
                          [](const char *, size_t) { return true; });
    });
    // Far longer than the 1 s timeout, far shorter than the 30 s keepalive.
    EXPECT_EQ(std::future_status::timeout, reaped_future.wait_for(std::chrono::seconds(3)));
    stream.stop();
    get.wait();
    // With no stream the session is idle again, and it must still expire.
    EXPECT_EQ(std::future_status::ready, reaped_future.wait_for(std::chrono::seconds(5)));
}

// Session expiry against running requests. The timeout is 1 s. A handler blocks
// until the test lets it go, and "a sweep ran after the call was overdue" is
// observed through idle canary sessions rather than by sleeping.
class SessionExpiryTest : public LifecycleTest {
  protected:
    void SetUp() override {
        LifecycleTest::SetUp();
        conf.session_timeout = 1;
        conf.max_sessions = 8;
        restart();
    }
    void TearDown() override {
        open_gate(); // A failed assertion must not leave stop() waiting.
        LifecycleTest::TearDown();
    }
    void restart() {
        srv->stop();
        srv = std::make_unique<server>(conf);
        srv->register_session_cleanup("record", [this](const std::string &id) {
            std::lock_guard<std::mutex> lock(cleanup_mutex);
            cleaned.push_back(id);
            cleanup_cv.notify_all();
        });
        srv->register_method("expiry/hold", [this](const json &, const std::string &) {
            std::unique_lock<std::mutex> lock(cleanup_mutex);
            ++entered;
            cleanup_cv.notify_all();
            cleanup_cv.wait_for(lock, std::chrono::seconds(30), [&] { return gate_open; });
            return json{{"held", true}};
        });
        ASSERT_TRUE(srv->start(false));
    }
    void open_gate() {
        std::lock_guard<std::mutex> lock(cleanup_mutex);
        gate_open = true;
        cleanup_cv.notify_all();
    }
    bool wait_entered(int count) {
        std::unique_lock<std::mutex> lock(cleanup_mutex);
        return cleanup_cv.wait_for(lock, std::chrono::seconds(5),
                                   [&] { return entered >= count; });
    }
    bool was_cleaned(const std::string &sid) { // Caller holds cleanup_mutex.
        return std::find(cleaned.begin(), cleaned.end(), sid) != cleaned.end();
    }
    bool cleaned_now(const std::string &sid) {
        std::lock_guard<std::mutex> lock(cleanup_mutex);
        return was_cleaned(sid);
    }
    bool wait_cleaned(const std::string &sid) {
        std::unique_lock<std::mutex> lock(cleanup_mutex);
        return cleanup_cv.wait_for(lock, std::chrono::seconds(8),
                                   [&] { return was_cleaned(sid); });
    }
    // Two idle sessions one after the other: the sweep that took the first has
    // finished by the time the second goes, and anything idle since before this
    // call was overdue in it.
    void outlast_timeout() {
        for (int i = 0; i < 2; ++i) {
            auto res = initialize();
            ASSERT_TRUE(res);
            ASSERT_TRUE(res->has_header("Mcp-Session-Id"));
            ASSERT_TRUE(wait_cleaned(res->get_header_value("Mcp-Session-Id")));
        }
    }
    int ping_status(const std::string &sid) {
        auto res = cli->Post("/mcp", {{"Mcp-Session-Id", sid}}, rpc_request("ping").dump(),
                             "application/json");
        return res ? res->status : 0;
    }
    std::future<httplib::Result> post_streamed(const std::string &sid) {
        const auto body =
            rpc_request("expiry/hold", {{"_meta", {{"progressToken", sid}}}}, 7);
        return std::async(std::launch::async, [this, sid, body] {
            httplib::Client client(conf.host, conf.port);
            client.set_read_timeout(30);
            return client.Post("/mcp",
                               {{"Mcp-Session-Id", sid},
                                {"Accept", "application/json, text/event-stream"}},
                               body.dump(), "application/json");
        });
    }
    static void expect_held_reply(std::future<httplib::Result> &call) {
        ASSERT_EQ(std::future_status::ready, call.wait_for(std::chrono::seconds(5)));
        auto res = call.get();
        ASSERT_TRUE(res);
        EXPECT_EQ(200, res->status);
        EXPECT_NE(std::string::npos, res->body.find("\"held\":true")) << res->body;
    }
    int entered = 0;      // guarded by cleanup_mutex
    bool gate_open = false; // guarded by cleanup_mutex
};

TEST_F(SessionExpiryTest, RunningCallKeepsItsSession) {
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    auto call = post_async("/mcp", sid, rpc_request("expiry/hold"));
    ASSERT_TRUE(wait_entered(1));
    ASSERT_NO_FATAL_FAILURE(outlast_timeout());
    EXPECT_FALSE(cleaned_now(sid));
    open_gate();
    expect_held_reply(call);
    EXPECT_EQ(200, ping_status(sid));
}

TEST_F(SessionExpiryTest, RunningStreamedCallKeepsItsSession) {
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    auto call = post_streamed(sid);
    ASSERT_TRUE(wait_entered(1));
    ASSERT_NO_FATAL_FAILURE(outlast_timeout());
    EXPECT_FALSE(cleaned_now(sid));
    open_gate();
    expect_held_reply(call);
    EXPECT_EQ(200, ping_status(sid));
}

TEST_F(SessionExpiryTest, CallQueuedForAPoolThreadKeepsItsSession) {
    conf.threadpool_size = 1;
    restart();
    const auto running = initialized_session();
    const auto queued = initialized_session();
    ASSERT_FALSE(running.empty());
    ASSERT_FALSE(queued.empty());
    auto first = post_streamed(running);
    ASSERT_TRUE(wait_entered(1));
    auto second = post_streamed(queued);
    ASSERT_NO_FATAL_FAILURE(outlast_timeout());
    EXPECT_FALSE(cleaned_now(queued));
    open_gate();
    expect_held_reply(first);
    expect_held_reply(second);
    EXPECT_EQ(200, ping_status(queued));
}

// An open legacy SSE stream refreshes the activity time by itself, so the
// session here has none: what a stream stuck in a write looks like.
TEST_F(SessionExpiryTest, RunningLegacyMessageCallKeepsItsSession) {
    const std::string sid = "streamless";
    server_test_access::insert_test_dispatcher(*srv, sid);
    auto dispatcher = server_test_access::dispatcher(*srv, sid);
    const auto path = "/message?session_id=" + sid;
    const auto post = [&](const json &body) {
        auto res = cli->Post(path, body.dump(), "application/json");
        return res ? res->status : 0;
    };
    const auto reaches = [&](size_t events) {
        const auto give_up = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (dispatcher->queue_size() < events) {
            if (std::chrono::steady_clock::now() > give_up) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        return true;
    };
    ASSERT_EQ(202, post(initialize_request()));
    ASSERT_TRUE(reaches(1));
    ASSERT_EQ(202,
              post(rpc_request("notifications/initialized", json::object(), nullptr)));
    const auto give_up = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (srv->get_active_sessions().empty() && std::chrono::steady_clock::now() < give_up) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ASSERT_EQ(202, post(rpc_request("expiry/hold", json::object(), 2)));
    ASSERT_TRUE(wait_entered(1));
    ASSERT_NO_FATAL_FAILURE(outlast_timeout());
    EXPECT_FALSE(cleaned_now(sid));
    open_gate();
    ASSERT_TRUE(reaches(2)); // The reply.
    EXPECT_EQ(202, post(rpc_request("ping", json::object(), 3)));
    EXPECT_TRUE(reaches(3));
    EXPECT_TRUE(wait_cleaned(sid)); // Idle again, it expires.
}

TEST_F(SessionExpiryTest, SlowSessionOpenHookKeepsTheNewSession) {
    srv->register_session_open("slow", [this](const std::string &) {
        std::unique_lock<std::mutex> lock(cleanup_mutex);
        if (entered++ > 0) return; // The canaries initialize normally.
        cleanup_cv.notify_all();
        cleanup_cv.wait_for(lock, std::chrono::seconds(30), [&] { return gate_open; });
    });
    auto call = std::async(std::launch::async, [this] {
        httplib::Client client(conf.host, conf.port);
        client.set_read_timeout(30);
        return client.Post("/mcp", initialize_request().dump(), "application/json");
    });
    ASSERT_TRUE(wait_entered(1));
    ASSERT_NO_FATAL_FAILURE(outlast_timeout());
    open_gate();
    auto res = call.get();
    ASSERT_TRUE(res);
    ASSERT_TRUE(res->has_header("Mcp-Session-Id"));
    EXPECT_EQ(200, ping_status(res->get_header_value("Mcp-Session-Id")));
}

// The idle clock restarts when the call ends: the session neither goes at the
// next sweep nor stays for good.
TEST_F(SessionExpiryTest, SessionExpiresAFullTimeoutAfterItsCallEnds) {
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    auto call = post_async("/mcp", sid, rpc_request("expiry/hold"));
    ASSERT_TRUE(wait_entered(1));
    ASSERT_NO_FATAL_FAILURE(outlast_timeout());
    const auto released = std::chrono::steady_clock::now();
    open_gate();
    expect_held_reply(call);
    ASSERT_TRUE(wait_cleaned(sid));
    EXPECT_GE(std::chrono::steady_clock::now() - released, std::chrono::seconds(1));
    EXPECT_EQ(404, ping_status(sid));
}

TEST_F(SessionExpiryTest, DeleteDuringACallStillClosesTheSession) {
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    auto call = post_async("/mcp", sid, rpc_request("expiry/hold"));
    ASSERT_TRUE(wait_entered(1));
    auto deleted = cli->Delete("/mcp", httplib::Headers{{"Mcp-Session-Id", sid}});
    ASSERT_TRUE(deleted);
    EXPECT_EQ(200, deleted->status);
    EXPECT_TRUE(cleaned_now(sid));
    EXPECT_EQ(404, ping_status(sid));
    open_gate();
    expect_held_reply(call);
}

// Cancellations are kept only for running requests, and only while they run,
// so a stream of cancels for made-up ids cannot grow the server's memory.
TEST_F(LifecycleTest, CancelMarksOnlyRunningRequests) {
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    struct shared_state {
        std::promise<void> entered, release;
        std::atomic<bool> cancelled{false};
    };
    auto state = std::make_shared<shared_state>();
    auto entered = state->entered.get_future();
    auto release = state->release.get_future().share();
    server *raw = srv.get();
    srv->register_method("review/hold", [state, release, raw](const json &,
                                                              const std::string &session) {
        state->entered.set_value();
        release.wait();
        state->cancelled = raw->is_cancelled(7, session);
        return json::object();
    });
    const auto cancel = [&](int id) {
        auto res = cli->Post("/mcp", {{"Mcp-Session-Id", sid}},
                             rpc_request("notifications/cancelled", {{"requestId", id}}, nullptr)
                                 .dump(),
                             "application/json");
        return res ? res->status : 0;
    };
    for (int id = 100; id < 200; ++id) {
        ASSERT_EQ(202, cancel(id));
    }
    EXPECT_FALSE(srv->is_cancelled(150, sid));

    auto call = post_async("/mcp", sid, rpc_request("review/hold", json::object(), 7));
    ASSERT_EQ(std::future_status::ready, entered.wait_for(std::chrono::seconds(3)));
    EXPECT_FALSE(srv->is_cancelled(7, sid));
    EXPECT_EQ(202, cancel(7));
    EXPECT_TRUE(srv->is_cancelled(7, sid));
    state->release.set_value();
    ASSERT_EQ(std::future_status::ready, call.wait_for(std::chrono::seconds(3)));
    EXPECT_TRUE(state->cancelled);
    EXPECT_FALSE(srv->is_cancelled(7, sid)); // Finished requests are forgotten.
}

// Two requests sharing an id in one session would fight over a single
// in-flight slot, and whichever finished first would erase the other's
// cancellation state. The duplicate is refused at once, the running request
// keeps its slot, and the id frees again once it finished. The same id in
// two different sessions stays allowed.
TEST_F(LifecycleTest, DuplicateInFlightRequestIdIsRejected) {
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    struct shared_state {
        std::promise<void> entered, release;
        std::atomic<int> probe_calls{0};
    };
    auto state = std::make_shared<shared_state>();
    auto entered = state->entered.get_future();
    auto release = state->release.get_future().share();
    srv->register_method("review/hold", [state, release](const json &, const std::string &) {
        state->entered.set_value();
        release.wait();
        return json::object();
    });
    srv->register_method("review/probe", [state](const json &, const std::string &) {
        ++state->probe_calls;
        return json::object();
    });

    auto call = post_async("/mcp", sid, rpc_request("review/hold", json::object(), 7));
    ASSERT_EQ(std::future_status::ready, entered.wait_for(std::chrono::seconds(3)));

    // Same id while the first request runs: refused, handler never called.
    auto dup = cli->Post("/mcp", {{"Mcp-Session-Id", sid}},
                         rpc_request("review/probe", json::object(), 7).dump(),
                         "application/json");
    ASSERT_TRUE(dup);
    EXPECT_EQ(200, dup->status);
    auto dup_body = json::parse(dup->body);
    EXPECT_EQ(-32600, dup_body["error"]["code"]);
    EXPECT_EQ(7, dup_body["id"]);
    EXPECT_EQ(0, state->probe_calls.load());

    // Cancelling the running request still works.
    auto cancel = cli->Post("/mcp", {{"Mcp-Session-Id", sid}},
                            rpc_request("notifications/cancelled", {{"requestId", 7}}, nullptr)
                                .dump(),
                            "application/json");
    ASSERT_TRUE(cancel);
    EXPECT_EQ(202, cancel->status);
    EXPECT_TRUE(srv->is_cancelled(7, sid));

    // The same id in another session is unaffected.
    const auto other = initialized_session();
    ASSERT_FALSE(other.empty());
    auto other_call = cli->Post("/mcp", {{"Mcp-Session-Id", other}},
                                rpc_request("review/probe", json::object(), 7).dump(),
                                "application/json");
    ASSERT_TRUE(other_call);
    EXPECT_EQ(200, other_call->status);
    EXPECT_TRUE(json::parse(other_call->body).contains("result"));
    EXPECT_EQ(1, state->probe_calls.load());

    state->release.set_value();
    ASSERT_EQ(std::future_status::ready, call.wait_for(std::chrono::seconds(3)));

    // The id is free again once the first request finished.
    auto reuse = cli->Post("/mcp", {{"Mcp-Session-Id", sid}},
                           rpc_request("review/probe", json::object(), 7).dump(),
                           "application/json");
    ASSERT_TRUE(reuse);
    EXPECT_EQ(200, reuse->status);
    EXPECT_TRUE(json::parse(reuse->body).contains("result"));
    EXPECT_EQ(2, state->probe_calls.load());
}

// A logging/setLevel that lands after its session closed must not recreate
// per-session state that nothing will ever remove.
TEST_F(LifecycleTest, SetLevelForClosedSessionLeavesNoState) {
    const auto before = server_test_access::log_level_entries(*srv);
    request req;
    req.jsonrpc = "2.0";
    req.id = 1;
    req.method = "logging/setLevel";
    req.params = {{"level", "debug"}};
    server_test_access::process(*srv, req, "closed-session");
    EXPECT_EQ(before, server_test_access::log_level_entries(*srv));
}

// Reads a legacy /sse stream on its own thread.
struct legacy_stream {
    httplib::Client client;
    std::mutex m;
    std::condition_variable cv;
    std::string received;
    bool done = false;
    std::thread reader;

    legacy_stream(const std::string &host, int port) : client(host, port) {
        client.set_read_timeout(10);
        reader = std::thread([this] {
            client.Get("/sse", [this](const char *data, size_t n) {
                std::lock_guard<std::mutex> lock(m);
                received.append(data, n);
                cv.notify_all();
                return !done;
            });
            std::lock_guard<std::mutex> lock(m);
            done = true;
            cv.notify_all();
        });
    }
    ~legacy_stream() {
        {
            std::lock_guard<std::mutex> lock(m);
            done = true;
        }
        client.stop();
        reader.join();
    }
    bool wait_for(const std::string &text) {
        std::unique_lock<std::mutex> lock(m);
        return cv.wait_for(lock, std::chrono::seconds(3),
                           [&] { return received.find(text) != std::string::npos; });
    }
    std::string endpoint() {
        if (!wait_for("session_id=")) {
            return {};
        }
        std::lock_guard<std::mutex> lock(m);
        const auto start = received.find("/message?");
        return received.substr(start, received.find('\r', start) - start);
    }
};

// Handler results with invalid UTF-8 must still reach the client. Serializing
// them threw: Streamable HTTP answered 500 and legacy SSE never answered.
TEST_F(LifecycleTest, InvalidUtf8InResultIsReplacedNotDropped) {
    srv->register_method("review/bytes", [](const json &, const std::string &) {
        return json{{"text", std::string("bad \xff byte")}};
    });
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    auto res = cli->Post("/mcp", {{"Mcp-Session-Id", sid}},
                         rpc_request("review/bytes", json::object(), 5).dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(200, res->status);
    EXPECT_NE(std::string::npos, res->body.find("bad \xEF\xBF\xBD byte"));

    legacy_stream sse(conf.host, conf.port);
    const auto endpoint = sse.endpoint();
    ASSERT_FALSE(endpoint.empty());
    const auto post = [&](const json &body) {
        auto r = cli->Post(endpoint, body.dump(), "application/json");
        return r ? r->status : 0;
    };
    ASSERT_EQ(202, post(initialize_request()));
    ASSERT_TRUE(sse.wait_for("\"id\":1"));
    ASSERT_EQ(202, post(rpc_request("notifications/initialized", json::object(), nullptr)));
    ASSERT_EQ(202, post(rpc_request("review/bytes", json::object(), 6)));
    EXPECT_TRUE(sse.wait_for("\"id\":6"));
}

// The legacy message endpoint applies the same rule as Streamable HTTP: an
// explicit null id is an invalid request, not a notification.
TEST_F(LifecycleTest, LegacyMessageRejectsNullId) {
    legacy_stream sse(conf.host, conf.port);
    const auto endpoint = sse.endpoint();
    ASSERT_FALSE(endpoint.empty());
    std::atomic<int> calls{0};
    srv->register_method("review/probe", [&calls](const json &, const std::string &) {
        ++calls;
        return json::object();
    });
    const auto post = [&](const json &body) {
        auto r = cli->Post(endpoint, body.dump(), "application/json");
        return r;
    };
    ASSERT_EQ(202, post(initialize_request())->status);
    ASSERT_TRUE(sse.wait_for("\"id\":1"));
    ASSERT_EQ(202, post(rpc_request("notifications/initialized", json::object(), nullptr))->status);

    json null_id = {{"jsonrpc", "2.0"}, {"id", nullptr}, {"method", "review/probe"}};
    auto res = post(null_id);
    ASSERT_TRUE(res);
    EXPECT_EQ(400, res->status);
    auto body = json::parse(res->body);
    EXPECT_EQ("2.0", body["jsonrpc"]);
    EXPECT_EQ(-32600, body["error"]["code"]);
    EXPECT_TRUE(body["id"].is_null());
    EXPECT_EQ(0, calls.load());

    // A message without an id member is still a notification.
    ASSERT_EQ(202, post(rpc_request("notifications/probe", json::object(), nullptr))->status);
}

// ===========================================================================
// Registry concurrency
//
// Registering a tool, resource or prompt -- or changing the server info --
// while requests are in flight must be safe: a reader must not observe half
// updated state, and replacing a registration must not destroy the handler
// that is running. Each test here hammers one part of the registry from
// several threads while another thread mutates it. A data race shows up as
// a ThreadSanitizer report; a destroyed running handler shows up as a crash.
// ===========================================================================

// Tuned for concurrency tests: unlimited sessions (the initialize test
// creates many), enough HTTP workers for several client threads, and its own
// port range so it never collides with the LifecycleTest ports above.
class RegistryRaceTest : public ::testing::Test {
  protected:
    void SetUp() override {
        static int next_port = 9600;
        conf.host = "127.0.0.1";
        conf.port = next_port++;
        conf.max_sessions = 0; // unlimited
        conf.session_timeout = 0;
        conf.http_thread_pool_size = 16;
        conf.threadpool_size = 4;
        srv = std::make_unique<server>(conf);
        ASSERT_TRUE(srv->start(false));
    }
    void TearDown() override {
        if (srv) {
            srv->stop();
        }
    }

    // Initialize one session over Streamable HTTP and mark it initialized.
    std::string initialize_session(httplib::Client& cli) {
        auto res = cli.Post("/mcp", initialize_request().dump(), "application/json");
        if (!res || res->status != 200 || !res->has_header("Mcp-Session-Id")) {
            return {};
        }
        const auto sid = res->get_header_value("Mcp-Session-Id");
        auto notice = cli.Post("/mcp", {{"Mcp-Session-Id", sid}},
                               rpc_request("notifications/initialized", json::object(), nullptr)
                                   .dump(),
                               "application/json");
        return notice && notice->status == 202 ? sid : std::string{};
    }

    server::configuration conf;
    std::unique_ptr<server> srv;
};

TEST_F(RegistryRaceTest, ConcurrentRegisterToolsWhileCalling) {
    tool base;
    base.name = "race-base";
    base.description = "replaced while being called";
    base.parameters_schema = {{"type", "object"}};
    srv->register_tool(base, [](const json&, const std::string&) -> json {
        return json::array();
    });

    httplib::Client admin(conf.host, conf.port);
    admin.set_connection_timeout(2);
    admin.set_read_timeout(5);
    const auto sid = initialize_session(admin);
    ASSERT_FALSE(sid.empty());

    std::atomic<bool> registering{true};
    std::atomic<int> failures{0};

    // Half the threads call the tool that keeps being replaced, the other
    // half list while the registry grows. Every client gets its own thread
    // and its own connection: httplib clients are not safe to share.
    auto worker = [&](int idx) {
        httplib::Client client(conf.host, conf.port);
        client.set_connection_timeout(2);
        client.set_read_timeout(5);
        const bool call = idx % 2 == 0;
        int id = (idx + 1) * 10000000; // disjoint per thread, unique in flight
        while (registering.load()) {
            json req = {{"jsonrpc", "2.0"},
                        {"method", call ? "tools/call" : "tools/list"},
                        {"params", call ? json{{"name", "race-base"}} : json::object()},
                        {"id", ++id}};
            auto res = client.Post("/mcp", {{"Mcp-Session-Id", sid}}, req.dump(),
                                   "application/json");
            if (!res || res->status != 200) {
                ++failures;
                continue;
            }
            auto body = json::parse(res->body, nullptr, false);
            if (body.is_discarded() || !body.contains("result")) {
                ++failures;
                continue;
            }
            if (call && body["result"].value("isError", true)) {
                ++failures;
            }
        }
    };

    std::vector<std::thread> threads;
    for (int i = 0; i < 8; ++i) {
        threads.emplace_back(worker, i);
    }

    // Grow the registry while the calls run, then keep replacing one tool.
    std::set<std::string> expected;
    expected.insert("race-base");
    for (int i = 0; i < 200; ++i) {
        tool t;
        t.name = "race-" + std::to_string(i);
        t.description = "registered while the server runs";
        t.parameters_schema = {{"type", "object"}};
        srv->register_tool(t, [](const json&, const std::string&) -> json {
            return json::array();
        });
        expected.insert(t.name);
    }
    for (int i = 0; i < 200; ++i) {
        srv->register_tool(base, [](const json&, const std::string&) -> json {
            return json::array();
        });
    }
    registering = false;
    for (auto& th : threads) {
        th.join();
    }

    EXPECT_EQ(0, failures.load());
    EXPECT_EQ(expected.size(), srv->get_tools().size());

    // The final listing holds every tool exactly once.
    auto res = admin.Post("/mcp", {{"Mcp-Session-Id", sid}},
                          rpc_request("tools/list").dump(), "application/json");
    ASSERT_TRUE(res);
    ASSERT_EQ(200, res->status);
    auto tools = json::parse(res->body)["result"]["tools"];
    ASSERT_EQ(expected.size(), tools.size());
    std::set<std::string> listed;
    for (const auto& t : tools) {
        listed.insert(t["name"].get<std::string>());
    }
    EXPECT_EQ(expected, listed);
}

TEST_F(RegistryRaceTest, ReplacingRunningToolKeepsOldHandler) {
    httplib::Client admin(conf.host, conf.port);
    admin.set_connection_timeout(2);
    admin.set_read_timeout(5);
    const auto sid = initialize_session(admin);
    ASSERT_FALSE(sid.empty());

    struct shared_state {
        std::promise<void> entered;
        std::promise<void> release;
    };
    auto state = std::make_shared<shared_state>();
    auto entered = state->entered.get_future();
    auto release = state->release.get_future().share();

    tool swap;
    swap.name = "swap";
    swap.description = "handler replaced while running";
    swap.parameters_schema = {{"type", "object"}};
    srv->register_tool(swap, [state, release](const json&, const std::string&) -> json {
        state->entered.set_value();
        release.wait();
        return json::array({{{"type", "text"}, {"text", "old"}}});
    });

    auto call = std::async(std::launch::async, [this, sid] {
        httplib::Client client(conf.host, conf.port);
        client.set_connection_timeout(2);
        client.set_read_timeout(5);
        return client.Post("/mcp", {{"Mcp-Session-Id", sid}},
                           rpc_request("tools/call", {{"name", "swap"}}, 7).dump(),
                           "application/json");
    });
    // Declared after the future: if an assertion below fails, this still
    // releases the blocked handler instead of hanging the test.
    struct release_on_exit {
        std::shared_ptr<shared_state> state;
        ~release_on_exit() {
            try {
                state->release.set_value();
            } catch (const std::future_error&) {
            }
        }
    } guard{state};

    ASSERT_EQ(std::future_status::ready, entered.wait_for(std::chrono::seconds(3)));

    // Replace the tool while its old handler is still running: the running
    // handler must finish with its own result, untouched by the replacement.
    srv->register_tool(swap, [](const json&, const std::string&) -> json {
        return json::array({{{"type", "text"}, {"text", "new"}}});
    });

    state->release.set_value();
    ASSERT_EQ(std::future_status::ready, call.wait_for(std::chrono::seconds(3)));
    auto res = call.get();
    ASSERT_TRUE(res);
    ASSERT_EQ(200, res->status);
    auto body = json::parse(res->body);
    ASSERT_TRUE(body.contains("result"));
    EXPECT_FALSE(body["result"].value("isError", true));
    ASSERT_EQ(1u, body["result"]["content"].size());
    EXPECT_EQ("old", body["result"]["content"][0]["text"]);

    // A fresh call runs the replacement handler.
    auto next = admin.Post("/mcp", {{"Mcp-Session-Id", sid}},
                           rpc_request("tools/call", {{"name", "swap"}}, 8).dump(),
                           "application/json");
    ASSERT_TRUE(next);
    ASSERT_EQ(200, next->status);
    auto next_body = json::parse(next->body);
    ASSERT_TRUE(next_body.contains("result"));
    ASSERT_EQ(1u, next_body["result"]["content"].size());
    EXPECT_EQ("new", next_body["result"]["content"][0]["text"]);
}

TEST_F(RegistryRaceTest, ConcurrentRegisterResourceWhileReading) {
    const std::string uri = "race://item";
    auto initial = std::make_shared<text_resource>(uri, "item", "text/plain", "race");
    initial->set_text("v0");
    srv->register_resource(uri, initial);

    httplib::Client admin(conf.host, conf.port);
    admin.set_connection_timeout(2);
    admin.set_read_timeout(5);
    const auto sid = initialize_session(admin);
    ASSERT_FALSE(sid.empty());

    std::atomic<bool> registering{true};
    std::atomic<int> failures{0};
    auto worker = [&](int idx) {
        httplib::Client client(conf.host, conf.port);
        client.set_connection_timeout(2);
        client.set_read_timeout(5);
        // Disjoint per thread: concurrent requests sharing an id in one
        // session are rejected as duplicates while they are in flight.
        int id = (idx + 1) * 10000000;
        while (registering.load()) {
            auto res = client.Post("/mcp", {{"Mcp-Session-Id", sid}},
                                   rpc_request("resources/read", {{"uri", uri}}, ++id).dump(),
                                   "application/json");
            if (!res || res->status != 200) {
                ++failures;
                continue;
            }
            auto body = json::parse(res->body, nullptr, false);
            if (body.is_discarded() || !body.contains("result") ||
                !body["result"].contains("contents") ||
                body["result"]["contents"].empty()) {
                ++failures;
            }
        }
    };
    std::vector<std::thread> threads;
    for (int i = 0; i < 4; ++i) {
        threads.emplace_back(worker, i);
    }

    // Replace the resource under the readers' feet. The test keeps no
    // reference of its own beyond the current one, so the old code can free
    // a resource while a reader is inside read().
    for (int i = 0; i < 1000; ++i) {
        auto res = std::make_shared<text_resource>(uri, "item", "text/plain", "race");
        res->set_text("v" + std::to_string(i + 1));
        srv->register_resource(uri, res);
    }
    registering = false;
    for (auto& th : threads) {
        th.join();
    }

    EXPECT_EQ(0, failures.load());

    // After the churn the newest registration is what readers see.
    auto res = admin.Post("/mcp", {{"Mcp-Session-Id", sid}},
                          rpc_request("resources/read", {{"uri", uri}}, 999999).dump(),
                          "application/json");
    ASSERT_TRUE(res);
    ASSERT_EQ(200, res->status);
    auto body = json::parse(res->body);
    ASSERT_TRUE(body.contains("result"));
    auto contents = body["result"]["contents"];
    ASSERT_EQ(1u, contents.size());
    EXPECT_EQ("v1000", contents[0]["text"]);
}

TEST_F(RegistryRaceTest, ConcurrentRegisterPromptWhileGetting) {
    prompt greet;
    greet.name = "race-greet";
    greet.description = "replaced while read";
    srv->register_prompt(greet, [](const json&, const std::string&) -> json {
        return {{"messages", json::array({{{"role", "user"}, {"content", "v0"}}})}};
    });

    httplib::Client admin(conf.host, conf.port);
    admin.set_connection_timeout(2);
    admin.set_read_timeout(5);
    const auto sid = initialize_session(admin);
    ASSERT_FALSE(sid.empty());

    std::atomic<bool> registering{true};
    std::atomic<int> failures{0};
    auto worker = [&](int idx) {
        httplib::Client client(conf.host, conf.port);
        client.set_connection_timeout(2);
        client.set_read_timeout(5);
        // Disjoint per thread: concurrent requests sharing an id in one
        // session are rejected as duplicates while they are in flight.
        int id = (idx + 1) * 10000000;
        while (registering.load()) {
            auto res = client.Post("/mcp", {{"Mcp-Session-Id", sid}},
                                   rpc_request("prompts/get", {{"name", "race-greet"}}, ++id)
                                       .dump(),
                                   "application/json");
            if (!res || res->status != 200) {
                ++failures;
                continue;
            }
            auto body = json::parse(res->body, nullptr, false);
            if (body.is_discarded() || !body.contains("result") ||
                !body["result"].contains("messages")) {
                ++failures;
            }
        }
    };
    std::vector<std::thread> threads;
    for (int i = 0; i < 4; ++i) {
        threads.emplace_back(worker, i);
    }

    for (int i = 0; i < 1000; ++i) {
        const std::string tag = "v" + std::to_string(i + 1);
        srv->register_prompt(greet, [tag](const json&, const std::string&) -> json {
            return {{"messages", json::array({{{"role", "user"}, {"content", tag}}})}};
        });
    }
    registering = false;
    for (auto& th : threads) {
        th.join();
    }

    EXPECT_EQ(0, failures.load());

    // After the churn the newest handler is what readers get.
    auto res = admin.Post("/mcp", {{"Mcp-Session-Id", sid}},
                          rpc_request("prompts/get", {{"name", "race-greet"}}, 999999).dump(),
                          "application/json");
    ASSERT_TRUE(res);
    ASSERT_EQ(200, res->status);
    auto body = json::parse(res->body);
    ASSERT_TRUE(body.contains("result"));
    ASSERT_EQ(1u, body["result"]["messages"].size());
    EXPECT_EQ("v1000", body["result"]["messages"][0]["content"]);
}

TEST_F(RegistryRaceTest, InfoSettersConcurrentWithInitialize) {
    std::atomic<bool> running{true};
    std::atomic<int> failures{0};
    auto worker = [&] {
        httplib::Client client(conf.host, conf.port);
        client.set_connection_timeout(2);
        client.set_read_timeout(5);
        while (running.load()) {
            // Every initialize opens a new session, so the fixed request id
            // is never a duplicate within one session.
            auto res = client.Post("/mcp", initialize_request().dump(), "application/json");
            if (!res || res->status != 200) {
                ++failures;
                continue;
            }
            auto body = json::parse(res->body, nullptr, false);
            if (body.is_discarded() || !body.contains("result")) {
                ++failures;
                continue;
            }
            const auto& result = body["result"];
            const bool ok = result.contains("protocolVersion") &&
                            result["protocolVersion"].is_string() &&
                            !result["protocolVersion"].get<std::string>().empty() &&
                            result.contains("serverInfo") && result["serverInfo"].is_object() &&
                            result["serverInfo"].contains("name") &&
                            result["serverInfo"]["name"].is_string() &&
                            !result["serverInfo"]["name"].get<std::string>().empty() &&
                            result.contains("capabilities");
            if (!ok) {
                ++failures;
            }
        }
    };
    std::thread a(worker), b(worker);

    // The values change while initialize reads them, so only the structure
    // of the answer is assertable; the pass criterion is a clean TSan run.
    for (int i = 0; i < 500; ++i) {
        srv->set_server_info("race-info", "1." + std::to_string(i));
        srv->set_capabilities({{"probe", i}});
        srv->set_instructions("instructions " + std::to_string(i));
    }
    running = false;
    a.join();
    b.join();

    EXPECT_EQ(0, failures.load());
}

// Destroying a server after stop() must not run the whole shutdown again.
TEST_F(LifecycleTest, StopAfterCompletedShutdownDoesNothing) {
    testing::internal::CaptureStderr();
    srv->stop();
    srv->stop();
    srv.reset();
    const auto log = testing::internal::GetCapturedStderr();
    size_t stops = 0;
    for (auto at = log.find("MCP server stopped"); at != std::string::npos;
         at = log.find("MCP server stopped", at + 1)) {
        ++stops;
    }
    EXPECT_EQ(1u, stops);
}

void destroy_server_from_its_own_callback() {
    server::configuration conf;
    conf.host = "127.0.0.1";
    conf.port = 9590;
    conf.session_timeout = 0;
    auto *srv = new server(conf);
    srv->register_method("review/destroy", [srv](const json &, const std::string &) {
        delete srv;
        return json::object();
    });
    if (!srv->start(false)) {
        return;
    }
    httplib::Client cli(conf.host, conf.port);
    auto init = cli.Post("/mcp", initialize_request().dump(), "application/json");
    if (!init) {
        return;
    }
    const httplib::Headers session = {
        {"Mcp-Session-Id", init->get_header_value("Mcp-Session-Id")}};
    cli.Post("/mcp", session,
             rpc_request("notifications/initialized", json::object(), nullptr).dump(),
             "application/json");
    cli.Post("/mcp", session, rpc_request("review/destroy").dump(), "application/json");
}

// Destruction joins every server thread, so it cannot run on one of them.
// Abort with the reason rather than free state those threads still use.
TEST(LifecycleDeathTest, DestroyingServerFromItsOwnCallbackAborts) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_DEATH(destroy_server_from_its_own_callback(), "destroyed from one of its own threads");
}

#ifndef _WIN32
TEST(FileResourceTimestamp, DetectsSameSecondEditAndUnchangedFile) {
    char path[] = "/tmp/cpp-mcp-mtime-XXXXXX";
    const int fd = mkstemp(path);
    ASSERT_GE(fd, 0);
    close(fd);
    struct remove_file {
        const char *path;
        ~remove_file() { unlink(path); }
    } cleanup{path};
    {
        std::ofstream out(path);
        out << "before";
    }
    timespec times[2] = {{1712345678, 100000000}, {1712345678, 100000000}};
    ASSERT_EQ(0, utimensat(AT_FDCWD, path, times, 0));
    file_resource resource(path);
    EXPECT_EQ("before", resource.read()["text"]);
    EXPECT_FALSE(resource.is_modified());
    {
        std::ofstream out(path);
        out << "after";
    }
    times[0].tv_nsec = times[1].tv_nsec = 200000000;
    ASSERT_EQ(0, utimensat(AT_FDCWD, path, times, 0));
    EXPECT_TRUE(resource.is_modified());
    EXPECT_EQ("after", resource.read()["text"]);
    EXPECT_FALSE(resource.is_modified());
}
#endif

// A resource object is shared by every request that touches it, yet the
// mutable bookkeeping inside the resource classes (text_, modified_,
// last_modified_) used to be written by const read() without any lock.
// Hammering one object from several threads while it is being updated must
// stay race-free: every read returns a well-formed result.
TEST(ResourceConcurrency, ConcurrentReadsDuringSetText) {
    text_resource res("race://text", "race-text", "text/plain");
    res.set_text("v0");

    // All threads wait on the same gate so the readers and the writer are
    // guaranteed to overlap instead of running one after another.
    std::atomic<bool> start{false};
    std::atomic<int> reader_failures{0};
    constexpr int kReaderIterations = 5000;
    constexpr int kWriterIterations = 2000;

    auto reader = [&]() {
        while (!start.load()) {
            std::this_thread::yield();
        }
        for (int i = 0; i < kReaderIterations; ++i) {
            const json result = res.read();
            // The content changes under us while the writer runs, so only
            // the shape of the result can be asserted.
            if (!result.contains("uri") || result["uri"] != "race://text" ||
                !result.contains("text") || !result["text"].is_string()) {
                ++reader_failures;
            }
        }
    };

    std::vector<std::thread> readers;
    for (int t = 0; t < 4; ++t) {
        readers.emplace_back(reader);
    }
    std::thread writer([&]() {
        while (!start.load()) {
            std::this_thread::yield();
        }
        for (int i = 0; i < kWriterIterations; ++i) {
            res.set_text("v" + std::to_string(i));
        }
    });

    start = true;
    for (auto &t : readers) {
        t.join();
    }
    writer.join();

    EXPECT_EQ(0, reader_failures.load());
    EXPECT_EQ("v1999", res.get_text());
    EXPECT_NO_THROW(res.read());
    EXPECT_FALSE(res.is_modified());
}

#ifndef _WIN32
TEST(ResourceConcurrency, ConcurrentReadsDuringFileRewrite) {
    char path[] = "/tmp/cpp-mcp-resource-rewrite-XXXXXX";
    const int fd = mkstemp(path);
    ASSERT_GE(fd, 0);
    close(fd);
    struct remove_file {
        const char *path;
        ~remove_file() { unlink(path); }
    } cleanup{path};
    {
        std::ofstream out(path);
        out << "v0";
    }
    file_resource res(path);

    std::atomic<bool> start{false};
    std::atomic<int> reader_failures{0};
    constexpr int kReaderIterations = 500;
    constexpr int kWriterIterations = 200;

    auto reader = [&]() {
        while (!start.load()) {
            std::this_thread::yield();
        }
        for (int i = 0; i < kReaderIterations; ++i) {
            try {
                const json result = res.read();
                // The file is rewritten concurrently, so the content may be
                // torn; only the shape of the result must hold.
                if (!result.contains("uri") || !result.contains("text") ||
                    !result["text"].is_string()) {
                    ++reader_failures;
                }
            } catch (const mcp_exception &) {
                ++reader_failures;
            }
        }
    };

    std::vector<std::thread> readers;
    for (int t = 0; t < 4; ++t) {
        readers.emplace_back(reader);
    }
    std::thread writer([&]() {
        while (!start.load()) {
            std::this_thread::yield();
        }
        for (int i = 1; i <= kWriterIterations; ++i) {
            std::ofstream out(path);
            out << "v" << i;
        }
    });

    start = true;
    for (auto &t : readers) {
        t.join();
    }
    writer.join();

    EXPECT_EQ(0, reader_failures.load());
    EXPECT_EQ("v200", res.read()["text"]);
    EXPECT_FALSE(res.is_modified());
}
#endif

#ifndef _WIN32
// httplib checks the peer itself before asking for more of the stream, and does
// not call the provider again when it is gone. A client that hangs up at once
// used to keep its session, and the slot, for as long as the heartbeat ran.
TEST_F(LifecycleTest, SseClientThatHangsUpAtOnceLeavesNoSession) {
    srv->register_session_cleanup("test", [this](const std::string &id) {
        std::lock_guard<std::mutex> lock(cleanup_mutex);
        cleaned.push_back(id);
        cleanup_cv.notify_all();
    });
    const size_t rounds = 5; // More than max_sessions, which is 2.
    for (size_t i = 0; i < rounds; ++i) {
        const int fd = socket(AF_INET, SOCK_STREAM, 0);
        ASSERT_NE(-1, fd);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(static_cast<uint16_t>(conf.port));
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        ASSERT_EQ(0, connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)));
        const std::string request = "GET /sse HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n";
        ASSERT_EQ(static_cast<ssize_t>(request.size()),
                  send(fd, request.data(), request.size(), 0));
        close(fd);

        std::unique_lock<std::mutex> lock(cleanup_mutex);
        ASSERT_TRUE(cleanup_cv.wait_for(lock, std::chrono::seconds(3),
                                        [&] { return cleaned.size() == i + 1; }))
            << "round " << i;
    }
}
#endif

TEST_F(LifecycleTest, HeadOnTheSseEndpointCreatesNoSession) {
    // More than max_sessions, which is 2.
    for (int i = 0; i < 5; ++i) {
        auto head = cli->Head("/sse");
        ASSERT_TRUE(head);
        EXPECT_EQ(405, head->status);
        EXPECT_EQ("GET, OPTIONS", head->get_header_value("Allow"));
    }
    EXPECT_TRUE(srv->get_sessions().empty());

    sse_client client("http://127.0.0.1:" + std::to_string(conf.port));
    client.set_timeout(2);
    EXPECT_TRUE(client.initialize("after-head", "1"));
}

TEST_F(LifecycleTest, HeadIsSubjectToOriginAndAuthChecksFirst) {
    auto foreign = cli->Head("/sse", httplib::Headers{{"Origin", "http://evil.example"}});
    ASSERT_TRUE(foreign);
    EXPECT_EQ(403, foreign->status);

    srv->set_auth_handler([](const std::string &, const std::string &) { return false; });
    for (const char *path : {"/sse", "/mcp"}) {
        auto head = cli->Head(path);
        ASSERT_TRUE(head);
        EXPECT_EQ(401, head->status) << path;
    }
}

TEST_F(LifecycleTest, HeadDoesNotSupersedeTheLiveGetStream) {
    const auto sid = initialized_session();
    ASSERT_FALSE(sid.empty());
    auto dispatcher = server_test_access::dispatcher(*srv, sid);
    const httplib::Headers headers = {{"Mcp-Session-Id", sid}, {"Accept", "text/event-stream"}};

    std::promise<void> opened;
    auto received = std::async(std::launch::async, [&] {
        httplib::Client stream(conf.host, conf.port);
        stream.set_read_timeout(3);
        std::string text;
        bool first = true;
        stream.Get("/mcp", headers, [&](const char *data, size_t n) {
            text.append(data, n);
            if (first) {
                first = false;
                opened.set_value();
            }
            return text.find("after-head") == std::string::npos;
        });
        return text;
    });
    ASSERT_EQ(std::future_status::ready,
              opened.get_future().wait_for(std::chrono::seconds(3)));

    auto head = cli->Head("/mcp", headers);
    ASSERT_TRUE(head);
    EXPECT_EQ(405, head->status);
    EXPECT_EQ("GET, POST, DELETE, OPTIONS", head->get_header_value("Allow"));

    ASSERT_TRUE(dispatcher->send_event("event: message\ndata: after-head\n\n"));
    EXPECT_NE(std::string::npos, received.get().find("after-head"));
}
} // namespace
