/**
 * @file mcp_listen_stdio_test.cpp
 * @brief subscriptions/listen over the stdio transport.
 *
 * Same pipe fixture as the other stdio tests (stdio_test_fixture.h). Every
 * wait is bounded: messages by read_frame (3 s), silence by expect_quiet
 * (at most 200 ms), server state by polling with a 2 s deadline, teardown by
 * the fixture (5 s). No ports are bound.
 */

#include "stdio_test_fixture.h"

#include "mcp_resource.h"

#include <map>

#ifndef _WIN32

namespace {

const char* const kSubId = "io.modelcontextprotocol/subscriptionId";

json listen_frame(const json& id, const json& filter,
                  const std::string& version = "2026-07-28") {
    return rpc_frame(id, "subscriptions/listen",
                     {{"notifications", filter},
                      {"_meta",
                       {{"io.modelcontextprotocol/protocolVersion", version},
                        {"io.modelcontextprotocol/clientCapabilities", json::object()},
                        {"io.modelcontextprotocol/logLevel", "debug"}}}});
}

json cancel_frame(const json& id) {
    return notify_frame("notifications/cancelled", {{"requestId", id}});
}

const json kTools = {{"toolsListChanged", true}};
const json kEverything = {{"toolsListChanged", true},
                          {"promptsListChanged", true},
                          {"resourcesListChanged", true},
                          {"resourceSubscriptions", {"file:///a.txt"}}};

class ListenStdioTest : public StdioTest {
protected:
    void start(const std::function<void(server::configuration&)>& tweak = nullptr) {
        server::configuration conf;
        conf.name = "StdioListenServer";
        conf.version = "1.0.0";
        if (tweak) tweak(conf);
        srv_ = std::make_unique<server>(conf);
        register_tool("echo");
        register_prompt("greet");
        auto res = std::make_shared<text_resource>("file:///a.txt", "a", "text/plain", "a");
        res->set_text("hello");
        srv_->register_resource("file:///a.txt", res);
        run_stdio();
        wait_stdio_active();
    }

    void register_tool(const std::string& name) {
        srv_->register_tool(tool_builder(name).with_description(name).build(),
                            [](const json&, const std::string&) -> json {
                                return json::array();
                            });
    }
    void register_prompt(const std::string& name) {
        srv_->register_prompt(prompt{name, "", {}},
                              [](const json&, const std::string&) -> json {
                                  return {{"messages", json::array()}};
                              });
    }

    json listen(const json& id, const json& filter) {
        write_frame(listen_frame(id, filter));
        return read_frame();
    }

    bool wait_subscriptions(size_t n) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (server_test_access::subscription_count(*srv_) != n) {
            if (std::chrono::steady_clock::now() > deadline) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return true;
    }

    static void expect_event(const json& message, const std::string& method,
                             const json& id) {
        EXPECT_EQ(message.value("method", ""), method) << message.dump();
        EXPECT_FALSE(message.contains("id")) << message.dump();
        if (message.contains("params")) {
            EXPECT_EQ(message["params"]["_meta"][kSubId], id) << message.dump();
        }
    }

    // The final result and then the server's cancel, both naming the listen.
    void expect_teardown(const json& result, const json& id) {
        EXPECT_EQ(result["id"], id) << result.dump();
        EXPECT_EQ(result["result"]["resultType"], "complete");
        EXPECT_EQ(result["result"]["_meta"][kSubId], id);
        const json cancel = read_frame();
        expect_event(cancel, "notifications/cancelled", id);
        EXPECT_EQ(cancel["params"]["requestId"], id) << cancel.dump();
    }
};

TEST_F(ListenStdioTest, AcknowledgmentCarriesTheIdAndTheAgreedSubset) {
    start();
    for (const json& id : {json(1), json("two")}) {
        const json ack = listen(id, {{"toolsListChanged", true},
                                     {"promptsListChanged", false},
                                     {"resourceSubscriptions", {"file:///a.txt", "nope:"}}});
        expect_event(ack, "notifications/subscriptions/acknowledged", id);
        EXPECT_EQ(ack["params"]["notifications"],
                  json({{"toolsListChanged", true},
                        {"resourceSubscriptions", {"file:///a.txt"}}}));
    }
    EXPECT_EQ(listen(3, json::object())["params"]["notifications"], json::object());
}

TEST_F(ListenStdioTest, EventsReachOnlyTheSubscriptionsThatAsked) {
    start();
    listen("t", kTools);
    listen("p", {{"promptsListChanged", true}});
    listen(3, {{"resourcesListChanged", true}, {"resourceSubscriptions", {"file:///a.txt"}}});

    register_prompt("second");
    expect_event(read_frame(), "notifications/prompts/list_changed", "p");
    srv_->register_resource_template(
        "item://{id}", "item", "text/plain", "an item",
        [](const std::string&, const std::map<std::string, std::string>&,
           const std::string&) -> json { return json::object(); });
    expect_event(read_frame(), "notifications/resources/list_changed", 3);
    register_tool("second");
    expect_event(read_frame(), "notifications/tools/list_changed", "t");
    srv_->notify_resource_updated("item://1");  // not subscribed
    srv_->notify_resource_updated("file:///a.txt");
    const json updated = read_frame();
    expect_event(updated, "notifications/resources/updated", 3);
    EXPECT_EQ(updated["params"]["uri"], "file:///a.txt");
    expect_quiet(100);
}

TEST_F(ListenStdioTest, RequestScopedNotificationsNameNoSubscription) {
    start();
    srv_->register_tool(
        tool_builder("noisy").with_description("noisy").build(),
        [this](const json&, const request_context& ctx) -> json {
            srv_->send_progress(ctx, "tok", 1, 1, "p");
            srv_->send_log(ctx, "error", "l", "data");
            return json::array();
        });
    expect_event(listen(1, kEverything), "notifications/subscriptions/acknowledged", 1);
    write_frame(rpc_frame(
        2, "tools/call",
        {{"name", "noisy"},
         {"_meta",
          {{"io.modelcontextprotocol/protocolVersion", "2026-07-28"},
           {"io.modelcontextprotocol/clientCapabilities", json::object()},
           {"io.modelcontextprotocol/logLevel", "debug"},
           {"progressToken", "tok"}}}}));
    for (int i = 0; i < 3; ++i) {
        const json message = read_frame();
        EXPECT_EQ(message.dump().find(kSubId), std::string::npos) << message.dump();
    }
    expect_quiet(100);
}

TEST_F(ListenStdioTest, AcknowledgmentPrecedesEventsUnderConcurrentRegistration) {
    start([](server::configuration& c) { c.max_subscription_queue = 0; });
    std::atomic<bool> done{false};
    std::thread registrar([&] {
        for (int i = 0; !done; ++i) {
            register_tool("t" + std::to_string(i % 8));
            std::this_thread::sleep_for(std::chrono::microseconds(200));
        }
    });
    // Messages of cancelled listens may still be in the pipe, so only the
    // first message of each new id counts.
    for (int i = 0; i < 40; ++i) {
        write_frame(listen_frame(i, kTools));
        json message = read_frame();
        for (int skipped = 0; skipped < 10000 && message.contains("params") &&
                              message["params"]["_meta"][kSubId] != i;
             ++skipped) {
            message = read_frame();
        }
        expect_event(message, "notifications/subscriptions/acknowledged", i);
        write_frame(cancel_frame(i));
        EXPECT_TRUE(wait_subscriptions(0));
    }
    done = true;
    registrar.join();
}

TEST_F(ListenStdioTest, CancelEndsItAndNothingMoreIsWrittenForIt) {
    start();
    listen("a", kTools);
    listen("b", kTools);
    write_frame(cancel_frame("a"));
    ASSERT_TRUE(wait_subscriptions(1));
    EXPECT_EQ(server_test_access::stdio_pending_total(*srv_), 1u);
    register_tool("after");
    expect_event(read_frame(), "notifications/tools/list_changed", "b");
    expect_quiet(100);
    // The id is free again.
    expect_event(listen("a", kTools), "notifications/subscriptions/acknowledged", "a");
}

TEST_F(ListenStdioTest, AnOpenListenKeepsItsIdAndTakesNoWorker) {
    start([](server::configuration& c) { c.threadpool_size = 1; });
    listen(1, kTools);
    listen(2, kTools);
    write_frame(listen_frame(1, kTools));
    json reply = read_frame();
    EXPECT_EQ(reply["id"], 1);
    EXPECT_EQ(reply["error"]["code"], -32600) << reply.dump();
    // The single worker is free.
    write_frame(rpc_frame(3, "tools/list",
                          listen_frame(3, kTools)["params"]));
    reply = read_frame();
    EXPECT_EQ(reply["id"], 3);
    EXPECT_TRUE(reply.contains("result")) << reply.dump();
    EXPECT_EQ(server_test_access::subscription_count(*srv_), 2u);
}

TEST_F(ListenStdioTest, RefusalsAreAnsweredAndLeaveNothingBehind) {
    start([](server::configuration& c) {
        c.max_subscriptions = 1;
        c.max_subscriptions_per_principal = 1;
        c.max_resource_subscriptions = 1;
    });
    const auto error_of = [&](const json& frame) {
        write_frame(frame);
        const json reply = read_frame();
        EXPECT_EQ(reply["id"], frame["id"]) << reply.dump();
        return reply.contains("error") ? reply["error"] : json{{"code", 0}};
    };
    EXPECT_EQ(error_of(listen_frame(1, "all"))["code"], -32602);
    EXPECT_EQ(error_of(listen_frame(1, {{"toolsListChanged", 1}}))["code"], -32602);
    EXPECT_EQ(error_of(listen_frame(1, {{"resourceSubscriptions", {"a", "b"}}}))["code"],
              -32602);
    const json unsupported = error_of(listen_frame(1, kTools, "2099-01-01"));
    EXPECT_EQ(unsupported["code"], -32022);
    EXPECT_EQ(unsupported["data"]["requested"], "2099-01-01");
    EXPECT_EQ(server_test_access::stdio_pending_total(*srv_), 0u);

    // No principal over stdio: only the total bound.
    expect_event(listen(1, kTools), "notifications/subscriptions/acknowledged", 1);
    EXPECT_EQ(error_of(listen_frame(2, kTools))["code"], -32603);
    EXPECT_EQ(server_test_access::stdio_pending_total(*srv_), 1u);
    write_frame(cancel_frame(1));
    ASSERT_TRUE(wait_subscriptions(0));
    expect_event(listen(2, kTools), "notifications/subscriptions/acknowledged", 2);
}

TEST_F(ListenStdioTest, LegacyInitializedProcessGetsMethodNotFound) {
    start();
    handshake();
    write_frame(listen_frame(5, kTools));
    const json reply = read_frame();
    EXPECT_EQ(reply["error"]["code"], -32601) << reply.dump();
    EXPECT_EQ(server_test_access::subscription_count(*srv_), 0u);
}

TEST_F(ListenStdioTest, EofDropsSubscriptionsSilently) {
    start();
    for (int id = 1; id <= 2; ++id) {
        expect_event(listen(id, kTools), "notifications/subscriptions/acknowledged", id);
    }
    close_input();
    ASSERT_EQ(run_.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    EXPECT_EQ(server_test_access::subscription_count(*srv_), 0u);
    EXPECT_EQ(server_test_access::stdio_pending_total(*srv_), 0u);
    expect_quiet(100);
}

TEST_F(ListenStdioTest, StopSendsTheResultAndThenCancelled) {
    start();
    listen(1, kTools);
    srv_->stop();
    expect_teardown(read_frame(), 1);
    EXPECT_EQ(server_test_access::subscription_count(*srv_), 0u);
    EXPECT_EQ(server_test_access::stdio_pending_total(*srv_), 0u);
    ASSERT_EQ(run_.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    expect_quiet(100);
}

TEST_F(ListenStdioTest, FullQueueEndsThatSubscriptionOnly) {
    start([](server::configuration& c) { c.max_subscription_queue = 4; });
    listen("full", {{"resourceSubscriptions", {"file:///a.txt"}}});
    listen("other", kTools);
    // Nobody reads, so the pipe fills, the writer blocks and the queue grows.
    for (int i = 0; i < 5000; ++i) srv_->notify_resource_updated("file:///a.txt");

    int updates = 0;
    json message = read_frame();
    while (message.value("method", "") == "notifications/resources/updated") {
        ++updates;
        message = read_frame();
    }
    EXPECT_GT(updates, 0);
    EXPECT_LT(updates, 5000);
    expect_teardown(message, "full");
    ASSERT_TRUE(wait_subscriptions(1));
    EXPECT_EQ(server_test_access::stdio_pending_total(*srv_), 1u);
    register_tool("after");
    expect_event(read_frame(), "notifications/tools/list_changed", "other");
}

// Registration, updates, listens and cancels at once, for the sanitizers.
TEST_F(ListenStdioTest, ConcurrentPublishListenAndCancel) {
    start([](server::configuration& c) { c.max_subscription_queue = 8; });
    std::atomic<bool> done{false};
    std::thread publisher([&] {
        for (int i = 0; !done; ++i) {
            register_tool("t" + std::to_string(i % 4));
            srv_->notify_resource_updated("file:///a.txt");
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    });
    // A reader, so the writer keeps moving while this thread sends.
    std::atomic<bool> stop_reading{false};
    std::thread drain([&] {
        char buf[4096];
        while (!stop_reading) {
            pollfd pfd{out_pipe_[0], POLLIN, 0};
            if (::poll(&pfd, 1, 20) > 0 && ::read(out_pipe_[0], buf, sizeof(buf)) <= 0) break;
        }
    });
    for (int i = 0; i < 100; ++i) {
        write_frame(listen_frame(i % 6, kEverything));
        if (i % 2 == 1) write_frame(cancel_frame((i - 1) % 6));
    }
    for (int i = 0; i < 6; ++i) write_frame(cancel_frame(i));
    EXPECT_TRUE(wait_subscriptions(0));
    done = true;
    publisher.join();
    srv_->stop();
    EXPECT_EQ(run_.wait_for(std::chrono::seconds(3)), std::future_status::ready);
    stop_reading = true;
    drain.join();
}

}  // namespace

#endif  // _WIN32
