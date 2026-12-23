/**
 * @file mcp_listen_http_test.cpp
 * @brief subscriptions/listen over Streamable HTTP, real HTTP on 127.0.0.1.
 *
 * Every wait is bounded: plain requests by the client timeouts (2 s connect,
 * 5 s read), streams by a raw socket with a deadline per read, server state
 * by polling with a 5 s deadline. Ports come from a file-local counter
 * starting at 10100, disjoint from the other suites.
 */

#include <gtest/gtest.h>

#ifndef _WIN32

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "httplib.h"
#include "mcp_message.h"
#include "mcp_resource.h"
#include "mcp_server.h"
#include "mcp_tool.h"
#include "server_test_access.h"

using namespace mcp;
using json = nlohmann::ordered_json;

namespace {

constexpr const char* kSubId = "io.modelcontextprotocol/subscriptionId";

int next_listen_port() {
    static int port = 10100;
    return port++;
}

json modern_body(const std::string& method, json params, const json& id,
                 const std::string& version = "2026-07-28") {
    params["_meta"] = {{"io.modelcontextprotocol/protocolVersion", version},
                       {"io.modelcontextprotocol/clientCapabilities", json::object()}};
    return {{"jsonrpc", "2.0"}, {"id", id}, {"method", method}, {"params", params}};
}

json listen_body(const json& filter, const json& id = 1) {
    return modern_body("subscriptions/listen", {{"notifications", filter}}, id);
}

httplib::Headers modern_headers(const json& body,
                                const std::string& version = "2026-07-28") {
    return {{"Accept", "application/json, text/event-stream"},
            {"MCP-Protocol-Version", version},
            {"Mcp-Method", body.value("method", "")}};
}

// A listen stream read off a raw socket, one SSE message at a time.
class listen_stream {
public:
    ~listen_stream() { close(); }

    bool open(int port, const json& body, const std::string& token = "",
              const std::string& accept = "application/json, text/event-stream",
              int receive_buffer = 0) {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd_ < 0) return false;
        if (receive_buffer > 0) {
            ::setsockopt(fd_, SOL_SOCKET, SO_RCVBUF, &receive_buffer,
                         sizeof(receive_buffer));
        }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(static_cast<uint16_t>(port));
        ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
        if (::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
            return false;
        }
        timeval tv{0, 100000};
        ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        const std::string payload = body.dump();
        std::string request = "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:" +
                              std::to_string(port) +
                              "\r\nContent-Type: application/json\r\n"
                              "MCP-Protocol-Version: 2026-07-28\r\n"
                              "Mcp-Method: subscriptions/listen\r\n";
        if (!accept.empty()) request += "Accept: " + accept + "\r\n";
        if (!token.empty()) request += "Authorization: Bearer " + token + "\r\n";
        request += "Content-Length: " + std::to_string(payload.size()) +
                   "\r\n\r\n" + payload;
        return ::send(fd_, request.data(), request.size(), MSG_NOSIGNAL) ==
               static_cast<ssize_t>(request.size());
    }

    // The next JSON-RPC message on the stream; null on timeout or EOF.
    json next(int timeout_ms = 3000) {
        json out;
        read_until(timeout_ms, [&] {
            const size_t start = buf_.find("data: ", pos_);
            if (start == std::string::npos) return false;
            const size_t end = buf_.find("\r\n", start);
            if (end == std::string::npos) return false;
            out = json::parse(buf_.substr(start + 6, end - start - 6));
            pos_ = end;
            return true;
        });
        return out;
    }

    // True once the text has arrived.
    bool saw(const std::string& text, int timeout_ms = 3000) {
        return read_until(timeout_ms,
                          [&] { return buf_.find(text) != std::string::npos; });
    }

    // True when the chunked body was terminated properly.
    bool ended(int timeout_ms = 3000) { return saw("\r\n0\r\n\r\n", timeout_ms); }

    int status(int timeout_ms = 3000) {
        if (!saw("\r\n\r\n", timeout_ms)) return 0;
        return std::atoi(buf_.substr(9, 3).c_str());
    }

    const std::string& raw() const { return buf_; }

    void close() {
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
    }

private:
    bool read_until(int timeout_ms, const std::function<bool()>& done) {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(timeout_ms);
        while (!done()) {
            if (std::chrono::steady_clock::now() >= deadline) return false;
            char chunk[4096];
            const ssize_t n = ::recv(fd_, chunk, sizeof(chunk), 0);
            if (n > 0) buf_.append(chunk, static_cast<size_t>(n));
            else if (n == 0) return done();
        }
        return true;
    }

    int fd_ = -1;
    std::string buf_;
    size_t pos_ = 0;
};

class ListenHttpTest : public ::testing::Test {
protected:
    void start(const std::function<void(server::configuration&)>& tweak = nullptr,
               const std::function<void(server&)>& setup = nullptr) {
        port_ = next_listen_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port_;
        conf.name = "ListenServer";
        conf.version = "1.0.0";
        if (tweak) tweak(conf);
        srv_ = std::make_unique<server>(conf);
        if (setup) {
            setup(*srv_);
        } else {
            register_tool("echo");
            register_prompt("greet");
            register_resource("file:///a.txt");
            srv_->register_resource_template(
                "item://{id}", "item", "text/plain", "an item",
                [](const std::string& uri, const std::map<std::string, std::string>&,
                   const std::string&) -> json {
                    return {{"uri", uri}, {"text", "x"}};
                });
        }
        ASSERT_TRUE(srv_->start(false));
        cli_ = std::make_unique<httplib::Client>("127.0.0.1", port_);
        cli_->set_connection_timeout(2);
        cli_->set_read_timeout(5);
    }

    void TearDown() override {
        cli_.reset();
        if (srv_) srv_->stop();
        srv_.reset();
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
    void register_resource(const std::string& uri) {
        auto res = std::make_shared<text_resource>(uri, "a", "text/plain", "a file");
        res->set_text("hello");
        srv_->register_resource(uri, res);
    }

    bool wait_subscriptions(size_t n) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (server_test_access::subscription_count(*srv_) != n) {
            if (std::chrono::steady_clock::now() > deadline) return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        return true;
    }

    httplib::Result post(const json& body) {
        return cli_->Post("/mcp", modern_headers(body), body.dump(), "application/json");
    }

    // Opens a stream and returns its acknowledgment.
    json listen(listen_stream& stream, const json& filter, const json& id = 1) {
        EXPECT_TRUE(stream.open(port_, listen_body(filter, id)));
        return stream.next();
    }

    int port_ = 0;
    std::unique_ptr<server> srv_;
    std::unique_ptr<httplib::Client> cli_;
};

const json kEverything = {{"toolsListChanged", true},
                          {"promptsListChanged", true},
                          {"resourcesListChanged", true},
                          {"resourceSubscriptions", {"file:///a.txt", "item://7"}}};

TEST_F(ListenHttpTest, AcknowledgmentComesFirstWithTheIdAsSent) {
    start();
    for (const json& id : {json(7), json("listen-a")}) {
        listen_stream stream;
        const json ack = listen(stream, kEverything, id);
        EXPECT_EQ(stream.status(), 200);
        EXPECT_NE(stream.raw().find("text/event-stream"), std::string::npos);
        EXPECT_NE(stream.raw().find("X-Accel-Buffering: no"), std::string::npos);
        EXPECT_EQ(ack.value("method", ""), "notifications/subscriptions/acknowledged")
            << ack.dump();
        EXPECT_FALSE(ack.contains("id"));
        EXPECT_EQ(ack["params"]["_meta"][kSubId], id);
        EXPECT_EQ(ack["params"]["notifications"], kEverything);
    }
}

TEST_F(ListenHttpTest, AcknowledgmentOmitsWhatIsNotHonoured) {
    start();
    listen_stream stream;
    const json ack = listen(stream,
                            {{"toolsListChanged", false},
                             {"promptsListChanged", true},
                             {"somethingElse", 3},
                             {"resourceSubscriptions",
                              {"file:///nope", "item://1", "item://1", "item://.."}}});
    EXPECT_EQ(ack["params"]["notifications"],
              json({{"promptsListChanged", true}, {"resourceSubscriptions", {"item://1"}}}))
        << ack.dump();
}

TEST_F(ListenHttpTest, KindsNotServedAreOmittedAndAnEmptyFilterStillAcks) {
    start(nullptr, [](server&) {});
    listen_stream stream;
    const json ack = listen(stream, kEverything);
    EXPECT_EQ(ack["params"]["notifications"], json::object()) << ack.dump();
    EXPECT_EQ(server_test_access::subscription_count(*srv_), 1u);
}

TEST_F(ListenHttpTest, ConfiguredKindIsServedAndExplicitFalseWins) {
    start(nullptr, [this](server& srv) {
        srv.set_capabilities({{"tools", {{"listChanged", false}}},
                              {"prompts", json::object()},
                              {"resources", {{"subscribe", false}}}});
    });
    register_resource("file:///a.txt");
    listen_stream stream;
    const json ack = listen(stream, kEverything);
    EXPECT_EQ(ack["params"]["notifications"],
              json({{"promptsListChanged", true}, {"resourcesListChanged", true}}))
        << ack.dump();

    auto res = post(modern_body("server/discover", json::object(), 2));
    ASSERT_TRUE(res);
    EXPECT_EQ(json::parse(res->body)["result"]["capabilities"],
              json({{"tools", {{"listChanged", false}}},
                    {"prompts", {{"listChanged", true}}},
                    {"resources", {{"subscribe", false}, {"listChanged", true}}}}));
}

TEST_F(ListenHttpTest, DiscoverAdvertisesWhatIsRegistered) {
    start();
    auto res = post(modern_body("server/discover", json::object(), 1));
    ASSERT_TRUE(res);
    EXPECT_EQ(json::parse(res->body)["result"]["capabilities"],
              json({{"tools", {{"listChanged", true}}},
                    {"prompts", {{"listChanged", true}}},
                    {"resources", {{"listChanged", true}, {"subscribe", true}}}}));
}

TEST_F(ListenHttpTest, LegacyInitializeCapabilitiesAreUnchanged) {
    const json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                       {"params", {{"protocolVersion", "2025-11-25"},
                                   {"clientInfo", {{"name", "L"}, {"version", "1"}}},
                                   {"capabilities", json::object()}}}};
    const httplib::Headers headers = {{"Accept", "application/json, text/event-stream"}};
    const auto capabilities = [&]() -> std::string {
        auto res = cli_->Post("/mcp", headers, init.dump(), "application/json");
        if (!res) return "no reply";
        return json::parse(res->body)["result"]["capabilities"].dump();
    };
    start();
    EXPECT_EQ(capabilities(), "null");
    srv_->set_capabilities({{"tools", json::object()}, {"resources", json::object()}});
    EXPECT_EQ(capabilities(), R"({"tools":{},"resources":{}})");
}

TEST_F(ListenHttpTest, LegacySessionGetsMethodNotFound) {
    start();
    const httplib::Headers headers = {{"Accept", "application/json, text/event-stream"}};
    const json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                       {"params", {{"protocolVersion", "2025-11-25"},
                                   {"clientInfo", {{"name", "L"}, {"version", "1"}}},
                                   {"capabilities", json::object()}}}};
    auto res = cli_->Post("/mcp", headers, init.dump(), "application/json");
    ASSERT_TRUE(res);
    httplib::Headers session = headers;
    session.emplace("Mcp-Session-Id", res->get_header_value("Mcp-Session-Id"));
    const json ready = {{"jsonrpc", "2.0"}, {"method", "notifications/initialized"}};
    ASSERT_TRUE(cli_->Post("/mcp", session, ready.dump(), "application/json"));

    const json body = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "subscriptions/listen"},
                       {"params", {{"notifications", json::object()}}}};
    res = cli_->Post("/mcp", session, body.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(json::parse(res->body)["error"]["code"], -32601) << res->body;
    EXPECT_EQ(server_test_access::subscription_count(*srv_), 0u);
}

TEST_F(ListenHttpTest, InvalidFiltersAreInvalidParams) {
    start([](server::configuration& c) { c.max_resource_subscriptions = 2; });
    const std::vector<json> bad = {
        json::object(),
        {{"notifications", nullptr}},
        {{"notifications", {"toolsListChanged"}}},
        {{"notifications", {{"toolsListChanged", "yes"}}}},
        {{"notifications", {{"promptsListChanged", 1}}}},
        {{"notifications", {{"resourcesListChanged", nullptr}}}},
        {{"notifications", {{"resourceSubscriptions", "file:///a.txt"}}}},
        {{"notifications", {{"resourceSubscriptions", {1}}}}},
        {{"notifications", {{"resourceSubscriptions", {"a", "b", "c"}}}}},
    };
    for (const auto& params : bad) {
        auto res = post(modern_body("subscriptions/listen", params, 4));
        ASSERT_TRUE(res);
        const json reply = json::parse(res->body);
        EXPECT_EQ(res->status, 200) << res->body;
        EXPECT_EQ(reply["error"]["code"], -32602) << params.dump();
        EXPECT_EQ(reply["id"], 4);
    }
    EXPECT_EQ(server_test_access::subscription_count(*srv_), 0u);
}

TEST_F(ListenHttpTest, UnsupportedModernVersionGetsMinus32022) {
    start();
    const json body = modern_body("subscriptions/listen",
                                  {{"notifications", json::object()}}, 1, "2099-01-01");
    auto res = cli_->Post("/mcp", modern_headers(body, "2099-01-01"), body.dump(),
                          "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 400);
    const json reply = json::parse(res->body);
    EXPECT_EQ(reply["error"]["code"], -32022) << res->body;
    EXPECT_EQ(reply["error"]["data"]["requested"], "2099-01-01");
}

TEST_F(ListenHttpTest, AcceptRuleFollowsTheConfiguration) {
    start();
    listen_stream refused;
    ASSERT_TRUE(refused.open(port_, listen_body(json::object()), "", "application/json"));
    EXPECT_EQ(refused.status(), 406);
    srv_->stop();

    start([](server::configuration& c) { c.require_accept_header = false; });
    for (const std::string accept : {"application/json", ""}) {
        listen_stream stream;
        ASSERT_TRUE(stream.open(port_, listen_body(json::object()), "", accept));
        EXPECT_EQ(stream.next().value("method", ""),
                  "notifications/subscriptions/acknowledged");
    }
}

TEST_F(ListenHttpTest, TotalBoundRefusesAndTheSlotComesBack) {
    start([](server::configuration& c) {
        c.max_subscriptions = 2;
        c.max_concurrent_calls = 1;
    });
    listen_stream first, second, third;
    listen(first, json::object());
    listen(second, json::object());

    auto res = post(listen_body(json::object(), "over"));
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 503);
    EXPECT_EQ(res->get_header_value("Retry-After"), "1");
    const json reply = json::parse(res->body);
    EXPECT_EQ(reply["id"], "over");
    EXPECT_EQ(reply["error"]["code"], -32603);

    // Listens take no call slot.
    res = cli_->Post("/mcp",
                     {{"Accept", "application/json, text/event-stream"},
                      {"MCP-Protocol-Version", "2026-07-28"},
                      {"Mcp-Method", "tools/call"},
                      {"Mcp-Name", "echo"}},
                     modern_body("tools/call", {{"name", "echo"}}, 3).dump(),
                     "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200) << res->body;

    first.close();
    ASSERT_TRUE(wait_subscriptions(1));
    EXPECT_EQ(listen(third, json::object()).value("method", ""),
              "notifications/subscriptions/acknowledged");
}

TEST_F(ListenHttpTest, PerPrincipalBoundAppliesOnlyWithAPrincipal) {
    start([](server::configuration& c) {
        c.max_subscriptions_per_principal = 1;
    });
    srv_->set_detailed_auth_handler(
        [](const std::string& token, const std::string&) -> auth_result {
            if (token.rfind("alice", 0) == 0) return auth_result::allow("alice");
            if (token == "bob") return auth_result::allow("bob");
            return auth_result::allow();
        });
    const auto open = [&](listen_stream& stream, const std::string& token) {
        EXPECT_TRUE(stream.open(port_, listen_body(json::object()), token));
        return stream.status();
    };
    listen_stream a1, a2, b, anon1, anon2;
    EXPECT_EQ(open(a1, "alice-1"), 200);
    EXPECT_EQ(open(a2, "alice-2"), 503);
    EXPECT_EQ(open(b, "bob"), 200);
    EXPECT_EQ(open(anon1, "nobody"), 200);
    EXPECT_EQ(open(anon2, "nobody"), 200);
}

TEST_F(ListenHttpTest, ClosingTheStreamFreesTheSubscription) {
    start();
    listen_stream stream;
    listen(stream, json::object());
    ASSERT_EQ(server_test_access::subscription_count(*srv_), 1u);
    stream.close();
    EXPECT_TRUE(wait_subscriptions(0));
}

TEST_F(ListenHttpTest, IdleStreamGetsKeepaliveComments) {
    start();
    server_test_access::set_listen_keepalive_ms(*srv_, 50);
    listen_stream stream;
    listen(stream, json::object());
    EXPECT_TRUE(stream.saw("\r\n:\n\n\r\n", 2000));
}

TEST_F(ListenHttpTest, StopSendsTheFinalResultAndEndsTheStream) {
    start();
    listen_stream numbered, named;
    listen(numbered, kEverything, 5);
    listen(named, json::object(), "n");

    auto stopped = std::async(std::launch::async, [this] { srv_->stop(); });
    for (auto& entry : {std::make_pair(&numbered, json(5)),
                        std::make_pair(&named, json("n"))}) {
        const json result = entry.first->next();
        EXPECT_EQ(result["id"], entry.second) << result.dump();
        EXPECT_EQ(result["result"]["resultType"], "complete");
        EXPECT_EQ(result["result"]["_meta"][kSubId], entry.second);
        EXPECT_EQ(result["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
                  "ListenServer");
        EXPECT_TRUE(entry.first->ended());
    }
    ASSERT_EQ(stopped.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    EXPECT_EQ(server_test_access::subscription_count(*srv_), 0u);
}

// The method of a notification and the id it was delivered under.
void expect_event(const json& message, const std::string& method, const json& id) {
    EXPECT_EQ(message.value("method", ""), method) << message.dump();
    EXPECT_FALSE(message.contains("id")) << message.dump();
    if (message.contains("params")) {
        EXPECT_EQ(message["params"]["_meta"][kSubId], id) << message.dump();
    }
}

TEST_F(ListenHttpTest, ListChangesReachOnlyTheSubscriptionsThatAsked) {
    start();
    listen_stream tools, prompts, resources;
    listen(tools, {{"toolsListChanged", true}}, "t");
    listen(prompts, {{"promptsListChanged", true}}, "p");
    listen(resources, {{"resourcesListChanged", true}}, 3);

    register_prompt("second");
    register_resource("file:///b.txt");
    srv_->register_resource_template(
        "other://{id}", "other", "text/plain", "another",
        [](const std::string&, const std::map<std::string, std::string>&,
           const std::string&) -> json { return json::object(); });
    register_tool("second");

    // Each stream's next message is its own kind: the registrations of the
    // other kinds, all made before, did not reach it.
    expect_event(tools.next(), "notifications/tools/list_changed", "t");
    expect_event(prompts.next(), "notifications/prompts/list_changed", "p");
    expect_event(resources.next(), "notifications/resources/list_changed", 3);
    expect_event(resources.next(), "notifications/resources/list_changed", 3);

    // Nothing else is queued behind them.
    srv_->stop();
    EXPECT_EQ(tools.next()["id"], "t");
    EXPECT_EQ(prompts.next()["id"], "p");
    EXPECT_EQ(resources.next()["id"], 3);
}

TEST_F(ListenHttpTest, ResourceUpdatesFollowTheAgreedUris) {
    start();
    listen_stream a, b;
    listen(a, {{"resourceSubscriptions", {"file:///a.txt", "file:///later"}}}, 1);
    listen(b, {{"resourceSubscriptions", {"item://9"}}}, 2);
    // Registered after the listen: it was omitted from the agreed list.
    register_resource("file:///later");

    srv_->notify_resource_updated("file:///later");
    srv_->notify_resource_updated("item://8");
    srv_->notify_resource_updated("item://9");
    srv_->notify_resource_updated("file:///a.txt");

    const json first = a.next();
    expect_event(first, "notifications/resources/updated", 1);
    EXPECT_EQ(first["params"]["uri"], "file:///a.txt");
    const json second = b.next();
    expect_event(second, "notifications/resources/updated", 2);
    EXPECT_EQ(second["params"]["uri"], "item://9");
}

TEST_F(ListenHttpTest, RequestScopedNotificationsStayOffTheListenStream) {
    start();
    srv_->register_tool(
        tool_builder("noisy").with_description("noisy").build(),
        [this](const json&, const request_context& ctx) -> json {
            srv_->send_progress(ctx, "tok", 1, 1, "p");
            srv_->send_log(ctx, "error", "l", "data");
            // Also from a handler: an update only queues.
            srv_->notify_resource_updated("file:///a.txt");
            return json::array();
        });
    listen_stream stream;
    json body = listen_body(kEverything, 1);
    body["params"]["_meta"]["io.modelcontextprotocol/logLevel"] = "debug";
    ASSERT_TRUE(stream.open(port_, body));
    ASSERT_FALSE(stream.next().is_null());

    json call = modern_body("tools/call", {{"name", "noisy"}}, 2);
    call["params"]["_meta"]["progressToken"] = "tok";
    call["params"]["_meta"]["io.modelcontextprotocol/logLevel"] = "debug";
    httplib::Headers headers = modern_headers(call);
    headers.emplace("Mcp-Name", "noisy");
    auto res = cli_->Post("/mcp", headers, call.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_NE(res->body.find("notifications/progress"), std::string::npos) << res->body;

    expect_event(stream.next(), "notifications/resources/updated", 1);
    srv_->stop();
    EXPECT_EQ(stream.next()["id"], 1);
    EXPECT_EQ(stream.raw().find("notifications/progress"), std::string::npos);
    EXPECT_EQ(stream.raw().find("notifications/message"), std::string::npos);
}

TEST_F(ListenHttpTest, AcknowledgmentPrecedesEventsUnderConcurrentRegistration) {
    start([](server::configuration& c) { c.max_subscription_queue = 0; });
    std::atomic<bool> done{false};
    std::thread registrar([&] {
        for (int i = 0; !done; ++i) {
            register_tool("t" + std::to_string(i % 8));
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    });
    for (int i = 0; i < 40; ++i) {
        listen_stream stream;
        const json first = listen(stream, {{"toolsListChanged", true}}, i);
        EXPECT_EQ(first.value("method", ""), "notifications/subscriptions/acknowledged")
            << first.dump();
        expect_event(stream.next(), "notifications/tools/list_changed", i);
        stream.close();
        EXPECT_TRUE(wait_subscriptions(0));
    }
    done = true;
    registrar.join();
}

// A URI long enough that a few hundred updates fill any socket buffer.
const std::string kBigUri = "item://" + std::string(32 * 1024, 'x');

TEST_F(ListenHttpTest, FullQueueEndsThatSubscriptionOnly) {
    start([](server::configuration& c) {
        c.max_subscription_queue = 4;
        c.write_timeout_sec = 10;
        c.max_request_body_size = 1024 * 1024;
    });
    listen_stream slow, other;
    ASSERT_TRUE(slow.open(port_, listen_body({{"resourceSubscriptions", {kBigUri}}}, 1),
                          "", "application/json, text/event-stream", 4096));
    listen(other, {{"toolsListChanged", true}}, 2);
    ASSERT_TRUE(wait_subscriptions(2));
    // The slow client reads nothing while these arrive.
    for (int i = 0; i < 1000; ++i) srv_->notify_resource_updated(kBigUri);

    int updates = 0;
    json message = slow.next(5000);
    EXPECT_EQ(message.value("method", ""), "notifications/subscriptions/acknowledged");
    for (message = slow.next(5000);
         message.value("method", "") == "notifications/resources/updated";
         message = slow.next(5000)) {
        ++updates;
    }
    EXPECT_GT(updates, 0);
    EXPECT_LT(updates, 1000);
    EXPECT_EQ(message["id"], 1) << message.dump().substr(0, 200);
    EXPECT_EQ(message["result"]["_meta"][kSubId], 1);
    EXPECT_TRUE(slow.ended(5000));
    EXPECT_TRUE(wait_subscriptions(1));

    register_tool("after");
    expect_event(other.next(), "notifications/tools/list_changed", 2);
}

TEST_F(ListenHttpTest, StopIsBoundedWithAClientThatStoppedReading) {
    start([](server::configuration& c) {
        c.max_subscription_queue = 0;
        c.write_timeout_sec = 1;
    });
    listen_stream stuck;
    ASSERT_TRUE(stuck.open(port_, listen_body({{"resourceSubscriptions", {kBigUri}}}),
                           "", "application/json, text/event-stream", 4096));
    ASSERT_TRUE(wait_subscriptions(1));
    for (int i = 0; i < 1000; ++i) srv_->notify_resource_updated(kBigUri);

    const auto begin = std::chrono::steady_clock::now();
    srv_->stop();
    // A few write timeouts, not the minutes the queued updates would take.
    EXPECT_LT(std::chrono::steady_clock::now() - begin, std::chrono::seconds(10));
    EXPECT_EQ(server_test_access::subscription_count(*srv_), 0u);
}

}  // namespace

#endif  // _WIN32
