/**
 * @file mcp_modern_http_test.cpp
 * @brief Tests for modern Streamable HTTP (stage 9), real HTTP on 127.0.0.1.
 *
 * Every client call is bounded (connection 2 s, read 5 s); streams use a raw
 * socket with a 5 s deadline; handler gates wait with a hard deadline. Ports
 * come from a file-local counter starting at 9900, disjoint from the other
 * suites (9100-9259 mcp_test, 9500-9528 lifecycle, 9600+ lifecycle, 9700+
 * hygiene, 9800+ streamed).
 */

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#ifndef _WIN32
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#endif

#include "mcp_message.h"
#include "mcp_server.h"
#include "mcp_tool.h"
#include "mcp_resource.h"
#include "server_test_access.h"
#include "httplib.h"

// ---------------------------------------------------------------------------
// Vendored httplib: header values stay raw (it percent-decoded them before 0.44)
// ---------------------------------------------------------------------------

TEST(VendoredHttplib, HeadersKeepRawValues) {
    httplib::Server svr;
    std::string mcp_name, mcp_param, proto, other;
    svr.Get("/h", [&](const httplib::Request& req, httplib::Response& res) {
        mcp_name = req.get_header_value("Mcp-Name");
        mcp_param = req.get_header_value("mcp-param-x");
        proto = req.get_header_value("MCP-Protocol-Version");
        other = req.get_header_value("X-Other");
        res.set_content("ok", "text/plain");
    });
    const int port = svr.bind_to_any_port("127.0.0.1");
    ASSERT_GT(port, 0);
    std::thread t([&] { svr.listen_after_bind(); });
    svr.wait_until_ready();

    httplib::Client cli("127.0.0.1", port);
    cli.set_connection_timeout(2);
    cli.set_read_timeout(5);
    auto res = cli.Get("/h", httplib::Headers{{"Mcp-Name", "100%25"},
                              {"Mcp-Param-X", "%65vil"},
                              {"MCP-Protocol-Version", "2026-07-28"},
                              {"X-Other", "a%20b"}});
    svr.stop();
    t.join();
    ASSERT_TRUE(res);
    EXPECT_EQ(mcp_name, "100%25");
    EXPECT_EQ(mcp_param, "%65vil");
    EXPECT_EQ(proto, "2026-07-28");
    EXPECT_EQ(other, "a%20b");
}

using namespace mcp;
using json = nlohmann::ordered_json;

namespace {

int next_modern_http_port() {
    static int port = 9900;
    return port++;
}

constexpr const char* kVer = "io.modelcontextprotocol/protocolVersion";
constexpr const char* kCaps = "io.modelcontextprotocol/clientCapabilities";
constexpr const char* kLog = "io.modelcontextprotocol/logLevel";

json modern_meta(const json& extra = json::object()) {
    json meta = {{kVer, "2026-07-28"},
                 {kCaps, json::object()},
                 {"io.modelcontextprotocol/clientInfo", {{"name", "T"}, {"version", "1"}}}};
    for (auto it = extra.begin(); it != extra.end(); ++it) meta[it.key()] = it.value();
    return meta;
}

// A modern request body: params plus the modern _meta.
json modern_request(const std::string& method, json params, const json& id = 1,
                    const json& extra_meta = json::object()) {
    if (!params.is_object()) params = json::object();
    params["_meta"] = modern_meta(extra_meta);
    return {{"jsonrpc", "2.0"}, {"id", id}, {"method", method}, {"params", params}};
}

json call_request(const std::string& tool, const json& args = json::object(),
                  const json& id = 1, const json& extra_meta = json::object()) {
    return modern_request("tools/call", {{"name", tool}, {"arguments", args}}, id, extra_meta);
}

// The full set of standard headers for a request body.
httplib::Headers std_headers(const json& body, bool with_name = true) {
    httplib::Headers h;
    h.emplace("Content-Type", "application/json");
    h.emplace("Accept", "application/json, text/event-stream");
    h.emplace("MCP-Protocol-Version", "2026-07-28");
    const std::string method = body.value("method", "");
    h.emplace("Mcp-Method", method);
    if (with_name && body.contains("params") && body["params"].is_object()) {
        if ((method == "tools/call" || method == "prompts/get") &&
            body["params"].contains("name") && body["params"]["name"].is_string())
            h.emplace("Mcp-Name", body["params"]["name"].get<std::string>());
        if (method == "resources/read" && body["params"].contains("uri") &&
            body["params"]["uri"].is_string())
            h.emplace("Mcp-Name", body["params"]["uri"].get<std::string>());
    }
    return h;
}

httplib::Headers without(httplib::Headers h, const std::string& name) {
    h.erase(name);
    return h;
}

json body_of(const httplib::Result& res) {
    if (!res) return json();
    try { return json::parse(res->body); } catch (...) { return json(); }
}

int code_of(const httplib::Result& res) {
    json b = body_of(res);
    if (b.is_object() && b.contains("error") && b["error"].contains("code"))
        return b["error"]["code"].get<int>();
    return 0;
}

#ifndef _WIN32
// A raw HTTP/1.1 connection for streams and malformed headers.
class raw_conn {
public:
    ~raw_conn() { close(); }
    bool open(int port) {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd_ < 0) return false;
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(static_cast<uint16_t>(port));
        ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
        if (::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) return false;
        timeval tv{0, 250000};
        ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        return true;
    }
    bool send(const std::string& data) {
        return ::send(fd_, data.data(), data.size(), MSG_NOSIGNAL) == (ssize_t)data.size();
    }
    // Reads until done(buf), EOF or the overall deadline.
    std::string read_until(std::chrono::milliseconds overall,
                           const std::function<bool(const std::string&)>& done) {
        std::string buf;
        const auto deadline = std::chrono::steady_clock::now() + overall;
        while (std::chrono::steady_clock::now() < deadline && !done(buf)) {
            char tmp[4096];
            ssize_t n = ::recv(fd_, tmp, sizeof(tmp), 0);
            if (n > 0) buf.append(tmp, (size_t)n);
            else if (n == 0) break;
        }
        return buf;
    }
    void close() {
        if (fd_ >= 0) { ::close(fd_); fd_ = -1; }
    }
private:
    int fd_ = -1;
};

std::string raw_post(int port, const std::vector<std::string>& header_lines,
                     const std::string& body) {
    std::string r = "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:" + std::to_string(port) + "\r\n";
    for (const auto& l : header_lines) r += l + "\r\n";
    r += "Content-Length: " + std::to_string(body.size()) + "\r\n\r\n" + body;
    return r;
}

int raw_status(const std::string& resp) {
    return resp.size() > 12 ? std::atoi(resp.substr(9, 3).c_str()) : 0;
}

std::vector<json> sse_frames(const std::string& buf) {
    std::vector<json> out;
    size_t pos = 0;
    while (true) {
        size_t d = buf.find("data: ", pos);
        if (d == std::string::npos) break;
        size_t start = d + 6, end = buf.find("\r\n", start);
        if (end == std::string::npos) break;
        try { out.push_back(json::parse(buf.substr(start, end - start))); } catch (...) {}
        pos = end + 2;
    }
    return out;
}
#endif

// A server with the tools the tests below need. SetUp takes a configuration
// tweak so each test picks its era, cap and auth.
class ModernHttpTest : public ::testing::Test {
protected:
    void start(const std::function<void(server::configuration&)>& tweak = nullptr) {
        port_ = next_modern_http_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port_;
        conf.name = "ModernHttpServer";
        conf.version = "1.0.0";
        conf.max_sessions = 10;
        conf.max_concurrent_calls = 32;
        if (tweak) tweak(conf);
        srv_ = std::make_unique<server>(conf);
        register_tools();
        srv_->start(false);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        cli_ = std::make_unique<httplib::Client>("127.0.0.1", port_);
        cli_->set_connection_timeout(2);
        cli_->set_read_timeout(5);
        cli_->set_write_timeout(5);
    }

    virtual void register_tools() {
        srv_->register_tool(tool_builder("echo").with_description("echo").build(),
            [this](const json& params, const request_context& ctx) -> json {
                {
                    std::lock_guard<std::mutex> lk(mu_);
                    seen_session_id_ = ctx.session_id;
                    seen_has_session_ = ctx.has_session();
                    seen_principal_ = ctx.principal;
                    seen_modern_ = ctx.modern_request;
                    ++echo_calls_;
                }
                return json::array({{{"type", "text"}, {"text", "echo"}}});
            });
        // Raw method handlers: the tools/call handler turns a tool's own
        // exceptions into isError results, so protocol errors come from here.
        srv_->register_method("test/boom",
            context_method_handler([](const json&, const request_context&) -> json {
                throw mcp_exception(error_code::invalid_params, "bad things");
            }));
        srv_->register_method("test/needcap",
            context_method_handler([](const json&, const request_context&) -> json {
                throw mcp_exception(error_code::missing_required_client_capability, "need",
                                    missing_required_client_capability_data({{"elicitation", json::object()}}));
            }));
        srv_->register_method("test/crash",
            context_method_handler([](const json&, const request_context&) -> json {
                throw std::runtime_error("kaput");
            }));
        srv_->register_tool(tool_builder("ticks").with_description("progress").build(),
            [this](const json&, const request_context& ctx) -> json {
                const json token = ctx.meta.value("progressToken", json());
                for (int i = 1; i <= 3; i++) srv_->send_progress(ctx, token, i, 3, "tick");
                srv_->send_log(ctx, "info", "ctxlog", json{{"x", 1}});
                return json::array({{{"type", "text"}, {"text", "done"}}});
            });
        srv_->register_tool(tool_builder("gated").with_description("gated").build(),
            [this](const json&, const request_context& ctx) -> json {
                gated_started_.fetch_add(1);
                wait_for_gate();
                return json::array({{{"type", "text"}, {"text", "done"}}});
            });
        srv_->register_tool(tool_builder("waiter").with_description("waits for cancel").build(),
            [this](const json&, const request_context& ctx) -> json {
                srv_->send_progress(ctx, ctx.meta.value("progressToken", json()), 1, 1, "go");
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(8);
                while (!srv_->is_cancelled(ctx) && std::chrono::steady_clock::now() < deadline)
                    std::this_thread::sleep_for(std::chrono::milliseconds(20));
                if (srv_->is_cancelled(ctx)) cancelled_.store(true);
                return json::array({{{"type", "text"}, {"text", "done"}}});
            });
        auto res = std::make_shared<text_resource>("file:///a.txt", "a", "text/plain", "a file");
        res->set_text("hello");
        srv_->register_resource("file:///a.txt", res);
    }

    void TearDown() override {
        open_gate();
        if (srv_ && srv_->is_running()) {
            // After every scenario nothing may be left behind.
            EXPECT_TRUE(wait_idle()) << "bookkeeping left behind";
        }
        cli_.reset();
        if (srv_) srv_->stop();
        srv_.reset();
    }

    // In-flight entries, stream routes, dispatchers and call slots all back
    // to zero (bounded wait: a provider may still be winding down).
    bool wait_idle() {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < deadline) {
            if (server_test_access::in_flight_total(*srv_) == 0 &&
                server_test_access::stream_route_total(*srv_) == 0 &&
                server_test_access::dispatcher_count(*srv_) == 0 &&
                server_test_access::active_call_slots(*srv_) == 0)
                return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return false;
    }

    void wait_for_gate() {
        std::unique_lock<std::mutex> lk(gate_mu_);
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
        while (!gate_open_ && std::chrono::steady_clock::now() < deadline)
            gate_cv_.wait_for(lk, std::chrono::milliseconds(100));
    }
    void open_gate() {
        { std::lock_guard<std::mutex> lk(gate_mu_); gate_open_ = true; }
        gate_cv_.notify_all();
    }
    bool wait_started(int n) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (gated_started_.load() < n && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        return gated_started_.load() >= n;
    }

    httplib::Result post(const json& body, const httplib::Headers& h) {
        return cli_->Post("/mcp", h, body.dump(), "application/json");
    }
    httplib::Result post(const json& body) { return post(body, std_headers(body)); }

    // Status and code expectations in one place.
    void expect_error(const httplib::Result& res, int status, int code,
                      const json& id = json(1)) {
        ASSERT_TRUE(res);
        EXPECT_EQ(res->status, status) << res->body;
        json b = body_of(res);
        ASSERT_TRUE(b.is_object()) << res->body;
        ASSERT_TRUE(b.contains("error")) << res->body;
        EXPECT_EQ(b["error"]["code"].get<int>(), code) << res->body;
        EXPECT_EQ(b["id"], id) << res->body;
    }

    int port_ = 0;
    std::unique_ptr<server> srv_;
    std::unique_ptr<httplib::Client> cli_;
    std::mutex mu_;
    std::string seen_session_id_;
    bool seen_has_session_ = true;
    bool seen_modern_ = false;
    std::string seen_principal_;
    int echo_calls_ = 0;
    std::mutex gate_mu_;
    std::condition_variable gate_cv_;
    bool gate_open_ = false;
    std::atomic<int> gated_started_{0};
    std::atomic<bool> cancelled_{false};
};

// ---------------------------------------------------------------------------
// Serving a modern request, statelessly
// ---------------------------------------------------------------------------

TEST_F(ModernHttpTest, ModernCallServedWithNoSessionIdAndNoneReturned) {
    start();
    auto res = post(call_request("echo"));
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200) << res->body;
    EXPECT_FALSE(res->has_header("Mcp-Session-Id"));
    EXPECT_FALSE(res->has_header("MCP-Protocol-Version"));
    json b = body_of(res);
    EXPECT_EQ(b["result"]["resultType"], "complete");
    EXPECT_TRUE(srv_->get_sessions().empty());
    EXPECT_EQ(server_test_access::dispatcher_count(*srv_), 0u);
    {
        std::lock_guard<std::mutex> lk(mu_);
        EXPECT_TRUE(seen_modern_);
        // A modern request reports no session even though session_id carries
        // the per-POST key.
        EXPECT_FALSE(seen_has_session_);
        EXPECT_EQ(seen_session_id_.rfind("http-modern:", 0), 0u) << seen_session_id_;
    }
}

TEST_F(ModernHttpTest, ServerDiscoverNeedsNoNameHeader) {
    start();
    json body = modern_request("server/discover", json::object());
    auto res = post(body);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200) << res->body;
    EXPECT_EQ(body_of(res)["result"]["resultType"], "complete");
}

TEST_F(ModernHttpTest, SessionIdOnModernPostIsIgnoredAndNeverEchoed) {
    start();
    auto h = std_headers(call_request("echo"));
    h.emplace("Mcp-Session-Id", "no-such-session");
    auto res = post(call_request("echo"), h);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_FALSE(res->has_header("Mcp-Session-Id"));
}

TEST_F(ModernHttpTest, LegacyClientInitializeStillWorksOnBothServer) {
    start();
    httplib::Headers h;
    h.emplace("Content-Type", "application/json");
    h.emplace("Accept", "application/json, text/event-stream");
    json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                 {"params", {{"protocolVersion", MCP_VERSION},
                             {"clientInfo", {{"name", "Legacy"}, {"version", "1"}}},
                             {"capabilities", json::object()}}}};
    auto res = cli_->Post("/mcp", h, init.dump(), "application/json");
    ASSERT_TRUE(res);
    ASSERT_EQ(res->status, 200) << res->body;
    const std::string sid = res->get_header_value("Mcp-Session-Id");
    ASSERT_FALSE(sid.empty());
    h.emplace("Mcp-Session-Id", sid);
    json notif = {{"jsonrpc", "2.0"}, {"method", "notifications/initialized"}};
    auto n = cli_->Post("/mcp", h, notif.dump(), "application/json");
    ASSERT_TRUE(n);
    EXPECT_EQ(n->status, 202);
    json call = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "tools/call"},
                 {"params", {{"name", "echo"}, {"arguments", json::object()}}}};
    auto c = cli_->Post("/mcp", h, call.dump(), "application/json");
    ASSERT_TRUE(c);
    EXPECT_EQ(c->status, 200) << c->body;
    EXPECT_EQ(body_of(c)["result"]["content"][0]["text"], "echo");
    EXPECT_FALSE(body_of(c)["result"].contains("resultType"));
    auto del = cli_->Delete("/mcp", h);
    ASSERT_TRUE(del);
    EXPECT_EQ(del->status, 200);
}

TEST_F(ModernHttpTest, ModernClientCannotTouchALegacySession) {
    start();
    // A legacy session with a GET stream.
    httplib::Headers h;
    h.emplace("Content-Type", "application/json");
    h.emplace("Accept", "application/json, text/event-stream");
    json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                 {"params", {{"protocolVersion", MCP_VERSION},
                             {"clientInfo", {{"name", "Legacy"}, {"version", "1"}}},
                             {"capabilities", json::object()}}}};
    auto res = cli_->Post("/mcp", h, init.dump(), "application/json");
    ASSERT_TRUE(res);
    const std::string sid = res->get_header_value("Mcp-Session-Id");
    ASSERT_FALSE(sid.empty());
    httplib::Headers lh = h;
    lh.emplace("Mcp-Session-Id", sid);
    json notif = {{"jsonrpc", "2.0"}, {"method", "notifications/initialized"}};
    ASSERT_TRUE(cli_->Post("/mcp", lh, notif.dump(), "application/json"));

    raw_conn stream;
    ASSERT_TRUE(stream.open(port_));
    ASSERT_TRUE(stream.send("GET /mcp HTTP/1.1\r\nHost: 127.0.0.1:" + std::to_string(port_) +
                            "\r\nMcp-Session-Id: " + sid + "\r\nAccept: text/event-stream\r\n\r\n"));
    const std::string ready = stream.read_until(std::chrono::seconds(5), [](const std::string& b) {
        return b.find(":\n\n") != std::string::npos;
    });
    ASSERT_NE(ready.find(":\n\n"), std::string::npos);

    const auto before = srv_->get_sessions();
    ASSERT_EQ(before.size(), 1u);
    // Make "last seen" distinguishable if anything were to refresh it.
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    // A modern call carrying the legacy session's id, which logs and sends
    // progress through the context.
    srv_->register_tool(tool_builder("chatty").with_description("c").build(),
        [this](const json&, const request_context& ctx) -> json {
            srv_->send_log(ctx.session_id, "error", "x", json{{"a", 1}});
            srv_->send_progress(ctx.session_id, json("tok"), 1, 1, "p");
            return json::array({{{"type", "text"}, {"text", "ok"}}});
        });
    json call = call_request("chatty");
    auto mh = std_headers(call);
    mh.emplace("Mcp-Session-Id", sid);
    auto mres = post(call, mh);
    ASSERT_TRUE(mres);
    EXPECT_EQ(mres->status, 200) << mres->body;
    EXPECT_FALSE(mres->has_header("Mcp-Session-Id"));

    const auto after = srv_->get_sessions();
    ASSERT_EQ(after.size(), 1u);
    EXPECT_EQ(after[0].session_id, sid);
    EXPECT_EQ(after[0].tool_call_count, before[0].tool_call_count);
    EXPECT_EQ(after[0].last_seen_unix, before[0].last_seen_unix);
    // Nothing reached the legacy session's GET stream.
    const std::string quiet = stream.read_until(std::chrono::milliseconds(400),
        [](const std::string& b) { return b.find("event:") != std::string::npos; });
    EXPECT_EQ(quiet.find("event:"), std::string::npos) << quiet;
    stream.close();

    // The legacy session still works.
    json call2 = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "tools/call"},
                  {"params", {{"name", "echo"}, {"arguments", json::object()}}}};
    auto lres = cli_->Post("/mcp", lh, call2.dump(), "application/json");
    ASSERT_TRUE(lres);
    EXPECT_EQ(lres->status, 200);
    EXPECT_EQ(srv_->get_sessions()[0].tool_call_count, before[0].tool_call_count + 1);
    auto del = cli_->Delete("/mcp", lh);
    ASSERT_TRUE(del);
}

TEST_F(ModernHttpTest, ForgedTransportKeyIsNotASession) {
    start();
    httplib::Headers h;
    h.emplace("Content-Type", "application/json");
    h.emplace("Accept", "application/json, text/event-stream");
    h.emplace("Mcp-Session-Id", "http-modern:1");
    json call = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "tools/call"},
                 {"params", {{"name", "echo"}, {"arguments", json::object()}}}};
    auto res = cli_->Post("/mcp", h, call.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 404);
    EXPECT_EQ(server_test_access::dispatcher_count(*srv_), 0u);
    json notif = {{"jsonrpc", "2.0"}, {"method", "notifications/cancelled"},
                  {"params", {{"requestId", 1}}}};
    auto n = cli_->Post("/mcp", h, notif.dump(), "application/json");
    ASSERT_TRUE(n);
    EXPECT_EQ(n->status, 404);
}

// ---------------------------------------------------------------------------
// The routing table
// ---------------------------------------------------------------------------

struct route_row {
    const char* name;
    // header version ("-" = absent), body version ("-" absent, "#" non-string)
    const char* header;
    const char* body;
    const char* method;
    int status;
    int code;  // 0 = success / not an error
};

class ModernHttpRouting : public ModernHttpTest,
                          public ::testing::WithParamInterface<route_row> {};

TEST_P(ModernHttpRouting, Row) {
    start();
    const route_row r = GetParam();
    json params = {{"name", "echo"}, {"arguments", json::object()}};
    std::string method = r.method;
    if (method == "tools/list") params = json::object();
    json meta = {{kCaps, json::object()}};
    const std::string b = r.body;
    if (b == "#") meta[kVer] = 42;
    else if (b != "-") meta[kVer] = b;
    params["_meta"] = meta;
    json body = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", method}, {"params", params}};
    httplib::Headers h;
    h.emplace("Content-Type", "application/json");
    h.emplace("Accept", "application/json, text/event-stream");
    if (std::string(r.header) != "-") h.emplace("MCP-Protocol-Version", r.header);
    h.emplace("Mcp-Method", method);
    if (method == "tools/call") h.emplace("Mcp-Name", "echo");
    auto res = post(body, h);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, r.status) << r.name << ": " << res->body;
    if (r.code != 0) EXPECT_EQ(code_of(res), r.code) << r.name << ": " << res->body;
}

INSTANTIATE_TEST_SUITE_P(
    BothEra, ModernHttpRouting,
    ::testing::Values(
        route_row{"modern", "2026-07-28", "2026-07-28", "tools/call", 200, 0},
        route_row{"header-missing", "-", "2026-07-28", "tools/call", 400, -32020},
        route_row{"body-missing", "2026-07-28", "-", "tools/call", 400, -32020},
        route_row{"differ-hm", "2026-07-28", "2025-11-25", "tools/call", 400, -32020},
        route_row{"differ-hl", "2025-11-25", "2026-07-28", "tools/call", 400, -32020},
        route_row{"non-string", "2026-07-28", "#", "tools/call", 400, -32602},
        route_row{"unsupported-both", "1999-01-01", "1999-01-01", "tools/call", 400, -32022},
        route_row{"unsupported-header", "1999-01-01", "2026-07-28", "tools/call", 400, -32022},
        route_row{"unsupported-body", "-", "1999-01-01", "tools/call", 400, -32022},
        route_row{"legacy-nosession", "2025-11-25", "2025-11-25", "tools/call", 400, -32600},
        route_row{"unmarked-nosession", "-", "-", "tools/call", 400, -32600},
        route_row{"nonstring-nomark", "-", "#", "tools/call", 400, -32600},
        route_row{"unknown-method", "2026-07-28", "2026-07-28", "no/such", 404, -32601},
        route_row{"removed-ping", "2026-07-28", "2026-07-28", "ping", 404, -32601},
        route_row{"removed-setlevel", "2026-07-28", "2026-07-28", "logging/setLevel", 404, -32601},
        route_row{"discover", "2026-07-28", "2026-07-28", "server/discover", 200, 0}));

// ---------------------------------------------------------------------------
// Standard headers
// ---------------------------------------------------------------------------

TEST_F(ModernHttpTest, McpMethodRequiredAndMustMatchCaseSensitively) {
    start();
    json body = call_request("echo");
    expect_error(post(body, without(std_headers(body), "Mcp-Method")), 400, -32020);
    auto h = std_headers(body);
    h.erase("Mcp-Method");
    h.emplace("Mcp-Method", "tools/list");
    expect_error(post(body, h), 400, -32020);
    h.erase("Mcp-Method");
    h.emplace("Mcp-Method", "TOOLS/CALL");
    expect_error(post(body, h), 400, -32020);
}

TEST_F(ModernHttpTest, HeaderNamesAreCaseInsensitive) {
    start();
    json body = call_request("echo");
    httplib::Headers h;
    h.emplace("content-type", "application/json");
    h.emplace("ACCEPT", "application/json, text/event-stream");
    h.emplace("mcp-protocol-version", "2026-07-28");
    h.emplace("MCP-METHOD", "tools/call");
    h.emplace("mcp-name", "echo");
    auto res = post(body, h);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200) << res->body;
}

TEST_F(ModernHttpTest, McpNameRequiredAndMatchedForTheThreeMethods) {
    start();
    struct c { json body; std::string good; };
    std::vector<c> cases = {
        {call_request("echo"), "echo"},
        {modern_request("prompts/get", {{"name", "p"}}), "p"},
        {modern_request("resources/read", {{"uri", "file:///a.txt"}}), "file:///a.txt"}};
    for (auto& cs : cases) {
        auto good = std_headers(cs.body);
        auto missing = without(good, "Mcp-Name");
        expect_error(post(cs.body, missing), 400, -32020);
        auto wrong = without(good, "Mcp-Name");
        wrong.emplace("Mcp-Name", "other");
        expect_error(post(cs.body, wrong), 400, -32020);
    }
    // resources/read with the right name is served
    auto ok = post(cases[2].body);
    ASSERT_TRUE(ok);
    EXPECT_EQ(ok->status, 200) << ok->body;
}

TEST_F(ModernHttpTest, McpNameBase64IsDecodedBeforeComparing) {
    start();
    // "héllo" in Base64 (UTF-8 bytes)
    srv_->register_tool(tool_builder("h\xc3\xa9llo").with_description("x").build(),
        [](const json&, const request_context&) -> json {
            return json::array({{{"type", "text"}, {"text", "ok"}}});
        });
    json body = call_request("h\xc3\xa9llo");
    auto h = without(std_headers(body), "Mcp-Name");
    h.emplace("Mcp-Name", "=?base64?aMOpbGxv?=");
    auto res = post(body, h);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200) << res->body;
    // non-ASCII in a plain header is refused
    auto plain = without(std_headers(body), "Mcp-Name");
    plain.emplace("Mcp-Name", "h\xc3\xa9llo");
    expect_error(post(body, plain), 400, -32020);
    // decoded value differs
    auto wrong = without(std_headers(body), "Mcp-Name");
    wrong.emplace("Mcp-Name", "=?base64?ZWNobw==?=");  // "echo"
    expect_error(post(body, wrong), 400, -32020);
    // not Base64
    auto bad = without(std_headers(body), "Mcp-Name");
    bad.emplace("Mcp-Name", "=?base64?%%%?=");
    expect_error(post(body, bad), 400, -32020);
    auto bad2 = without(std_headers(body), "Mcp-Name");
    bad2.emplace("Mcp-Name", "=?BASE64?aMOpbGxv?=");  // markers are case-sensitive
    expect_error(post(body, bad2), 400, -32020);
}

TEST_F(ModernHttpTest, McpNameMissingBodyValueIsLeftToTheHandler) {
    start();
    // Neither header nor body name: the handler answers (a 200).
    json body = modern_request("tools/call", json::object());
    auto h = without(std_headers(body), "Mcp-Name");
    auto res = post(body, h);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200) << res->body;
    // Header present, body value missing: -32020.
    auto h2 = h;
    h2.emplace("Mcp-Name", "echo");
    expect_error(post(body, h2), 400, -32020);
    // Header present, body value not a string: -32020.
    json body3 = modern_request("tools/call", {{"name", 7}});
    expect_error(post(body3, h2), 400, -32020);
}

TEST_F(ModernHttpTest, DuplicateMirroredHeadersAreRejected) {
    start();
    json body = call_request("echo");
    for (const char* name : {"MCP-Protocol-Version", "Mcp-Method", "Mcp-Name"}) {
        auto h = std_headers(body);
        h.emplace(name, h.find(name)->second);
        expect_error(post(body, h), 400, -32020);
    }
    // Duplicates of other headers are not our business.
    auto h = std_headers(body);
    h.emplace("X-Thing", "1");
    h.emplace("X-Thing", "2");
    auto res = post(body, h);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
}

TEST_F(ModernHttpTest, RawPercentValuesStayRaw) {
    start();
    // A literal "100%25" in both header and body matches; "%41" does not
    // match "A": the header is compared as sent, never decoded.
    srv_->register_tool(tool_builder("100%25").with_description("x").build(),
        [](const json&, const request_context&) -> json {
            return json::array({{{"type", "text"}, {"text", "ok"}}});
        });
    srv_->register_tool(tool_builder("A").with_description("x").build(),
        [](const json&, const request_context&) -> json {
            return json::array({{{"type", "text"}, {"text", "ok"}}});
        });
    json b1 = call_request("100%25");
    auto r1 = post(b1);
    ASSERT_TRUE(r1);
    EXPECT_EQ(r1->status, 200) << r1->body;
    json b2 = call_request("A");
    auto h = without(std_headers(b2), "Mcp-Name");
    h.emplace("Mcp-Name", "%41");
    expect_error(post(b2, h), 400, -32020);
}

TEST_F(ModernHttpTest, AcceptMustListBothTypes) {
    start();
    json body = call_request("echo");
    auto h = without(std_headers(body), "Accept");
    h.emplace("Accept", "application/json");
    auto res = post(body, h);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 406);
}

TEST_F(ModernHttpTest, AcceptGateCanBeTurnedOff) {
    start([](server::configuration& c) { c.require_accept_header = false; });
    json body = call_request("echo");
    auto h = without(std_headers(body), "Accept");
    auto res = post(body, h);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
}

TEST_F(ModernHttpTest, UnreadableBodiesStayPlain400) {
    start();
    httplib::Headers h;
    h.emplace("Content-Type", "application/json");
    h.emplace("Accept", "application/json, text/event-stream");
    h.emplace("MCP-Protocol-Version", "2026-07-28");
    auto res = cli_->Post("/mcp", h, "{nope", "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 400);
    EXPECT_EQ(code_of(res), -32700);
    // Modern marker, but the body is a client response, not a request.
    json resp = {{"jsonrpc", "2.0"}, {"id", 3}, {"result", json::object()}};
    auto r2 = cli_->Post("/mcp", h, resp.dump(), "application/json");
    ASSERT_TRUE(r2);
    EXPECT_EQ(r2->status, 400);
    EXPECT_EQ(body_of(r2)["id"], 3);
}

// ---------------------------------------------------------------------------
// Status mapping
// ---------------------------------------------------------------------------

TEST_F(ModernHttpTest, MetaErrorsAre400WithTheRequestId) {
    start();
    json body = call_request("echo", json::object(), 77);
    body["params"]["_meta"].erase(kCaps);
    expect_error(post(body, std_headers(body)), 400, -32602, 77);
    json body2 = call_request("echo", json::object(), "abc", {{kLog, "verbose"}});
    expect_error(post(body2, std_headers(body2)), 400, -32602, "abc");
    json body3 = call_request("echo", json::object(), 5);
    body3["params"]["_meta"]["io.modelcontextprotocol/clientInfo"] = 5;
    expect_error(post(body3, std_headers(body3)), 400, -32602, 5);
}

TEST_F(ModernHttpTest, NotificationGets202WithEmptyBodyAndDispatchesNothing) {
    start();
    std::atomic<int> fired{0};
    srv_->register_notification("notifications/custom",
        [&](const json&, const std::string&) { fired.fetch_add(1); });
    json n = {{"jsonrpc", "2.0"}, {"method", "notifications/custom"},
              {"params", {{"_meta", modern_meta()}}}};
    httplib::Headers h;
    h.emplace("Content-Type", "application/json");
    h.emplace("Accept", "application/json, text/event-stream");
    h.emplace("MCP-Protocol-Version", "2026-07-28");
    auto res = cli_->Post("/mcp", h, n.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 202);
    EXPECT_TRUE(res->body.empty());
    // Without _meta at all (the header is enough).
    json n2 = {{"jsonrpc", "2.0"}, {"method", "notifications/custom"}};
    auto r2 = cli_->Post("/mcp", h, n2.dump(), "application/json");
    ASSERT_TRUE(r2);
    EXPECT_EQ(r2->status, 202);
    EXPECT_EQ(fired.load(), 0);
    // Header missing on a notification that names a modern version.
    auto nh = without(h, "MCP-Protocol-Version");
    auto r3 = cli_->Post("/mcp", nh, n.dump(), "application/json");
    ASSERT_TRUE(r3);
    EXPECT_EQ(r3->status, 400);
    EXPECT_EQ(code_of(r3), -32020);
    EXPECT_EQ(body_of(r3)["id"], nullptr);
    // A present Mcp-Method must match.
    auto mh = h;
    mh.emplace("Mcp-Method", "notifications/other");
    auto r4 = cli_->Post("/mcp", mh, n.dump(), "application/json");
    ASSERT_TRUE(r4);
    EXPECT_EQ(r4->status, 400);
}

TEST_F(ModernHttpTest, RemovedMethodNotificationIs404WithNoId) {
    start();
    json n = {{"jsonrpc", "2.0"}, {"method", "notifications/initialized"}};
    httplib::Headers h;
    h.emplace("Content-Type", "application/json");
    h.emplace("Accept", "application/json, text/event-stream");
    h.emplace("MCP-Protocol-Version", "2026-07-28");
    auto res = cli_->Post("/mcp", h, n.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 404);
    EXPECT_EQ(code_of(res), -32601);
    EXPECT_EQ(body_of(res)["id"], nullptr);
}

TEST_F(ModernHttpTest, HandlerErrorsAre200LikeLegacy) {
    start();
    // An unknown tool is a handler-raised -32602: still a 200.
    auto tool_err = post(call_request("nosuchtool"));
    ASSERT_TRUE(tool_err);
    EXPECT_EQ(tool_err->status, 200);
    EXPECT_EQ(code_of(tool_err), -32602);
    auto boom = post(modern_request("test/boom", json::object()));
    ASSERT_TRUE(boom);
    EXPECT_EQ(boom->status, 200);
    EXPECT_EQ(code_of(boom), -32602);
    auto crash = post(modern_request("test/crash", json::object()));
    ASSERT_TRUE(crash);
    EXPECT_EQ(crash->status, 200);
    EXPECT_EQ(code_of(crash), -32603);
    json miss = modern_request("resources/read", {{"uri", "file:///missing"}});
    auto m = post(miss);
    ASSERT_TRUE(m);
    EXPECT_EQ(m->status, 200);
    EXPECT_EQ(code_of(m), -32602);
}

TEST_F(ModernHttpTest, MissingCapabilityFromAHandlerIs400) {
    start();
    auto res = post(modern_request("test/needcap", json::object()));
    expect_error(res, 400, -32021);
    EXPECT_TRUE(body_of(res)["error"]["data"].contains("requiredCapabilities"));
}

TEST_F(ModernHttpTest, ErasShapeModernPosts) {
    // modern: initialize refused, unmarked requests need the header, legacy
    // versions are unsupported.
    start([](server::configuration& c) { c.protocol_eras = protocol_eras::modern; });
    httplib::Headers h;
    h.emplace("Content-Type", "application/json");
    h.emplace("Accept", "application/json, text/event-stream");
    json init = {{"jsonrpc", "2.0"}, {"id", 9}, {"method", "initialize"},
                 {"params", {{"protocolVersion", MCP_VERSION},
                             {"clientInfo", {{"name", "L"}, {"version", "1"}}},
                             {"capabilities", json::object()}}}};
    auto res = cli_->Post("/mcp", h, init.dump(), "application/json");
    expect_error(res, 404, -32601, 9);
    EXPECT_EQ(body_of(res)["error"]["data"]["supported"], json::array({"2026-07-28"}));
    EXPECT_FALSE(res->has_header("Mcp-Session-Id"));
    EXPECT_TRUE(srv_->get_sessions().empty());
    // initialize with modern headers is refused the same way
    auto mh = h;
    mh.emplace("MCP-Protocol-Version", "2026-07-28");
    expect_error(cli_->Post("/mcp", mh, init.dump(), "application/json"), 404, -32601, 9);
    // unmarked request
    json plain = {{"jsonrpc", "2.0"}, {"id", 4}, {"method", "tools/list"}};
    expect_error(cli_->Post("/mcp", h, plain.dump(), "application/json"), 400, -32020, 4);
    // a legacy version in the header or _meta
    auto lh = h;
    lh.emplace("MCP-Protocol-Version", "2025-11-25");
    auto lres = cli_->Post("/mcp", lh, plain.dump(), "application/json");
    expect_error(lres, 400, -32022, 4);
    EXPECT_EQ(body_of(lres)["error"]["data"]["supported"], json::array({"2026-07-28"}));
    // a modern request is served
    EXPECT_EQ(post(call_request("echo"))->status, 200);
}

TEST_F(ModernHttpTest, LegacyEraTreatsModernPostsAsLegacy) {
    start([](server::configuration& c) { c.protocol_eras = protocol_eras::legacy; });
    json body = call_request("echo");
    // No session: today's error.
    expect_error(post(body), 400, -32600);
    // initialize with a modern header still works as legacy.
    auto h = std_headers(body);
    json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                 {"params", {{"protocolVersion", MCP_VERSION},
                             {"clientInfo", {{"name", "L"}, {"version", "1"}}},
                             {"capabilities", json::object()}}}};
    auto res = cli_->Post("/mcp", h, init.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_FALSE(res->get_header_value("Mcp-Session-Id").empty());
    // With a session and the modern header: today's unsupported-header 400.
    auto lh = h;
    lh.emplace("Mcp-Session-Id", res->get_header_value("Mcp-Session-Id"));
    auto r2 = cli_->Post("/mcp", lh, body.dump(), "application/json");
    ASSERT_TRUE(r2);
    EXPECT_EQ(r2->status, 400);
    httplib::Headers dh;
    dh.emplace("Mcp-Session-Id", res->get_header_value("Mcp-Session-Id"));
    ASSERT_TRUE(cli_->Delete("/mcp", dh));
}

// ---------------------------------------------------------------------------
// Auth
// ---------------------------------------------------------------------------

TEST_F(ModernHttpTest, PrincipalComesFromThisRequestsAuthentication) {
    std::mutex m;
    std::vector<std::string> sessions_seen;
    start([&](server::configuration&) {});
    srv_->set_detailed_auth_handler(
        [&](const std::string& token, const std::string& sid) -> auth_result {
            { std::lock_guard<std::mutex> lk(m); sessions_seen.push_back(sid); }
            if (token == "T1") return auth_result::allow("alice");
            if (token == "T2") return auth_result::allow("bob");
            return auth_result::reject();
        });
    json body = call_request("echo");
    auto h1 = std_headers(body);
    h1.emplace("Authorization", "Bearer T1");
    h1.emplace("Mcp-Session-Id", "whatever");
    ASSERT_EQ(post(body, h1)->status, 200);
    { std::lock_guard<std::mutex> lk(mu_); EXPECT_EQ(seen_principal_, "alice"); }
    auto h2 = std_headers(body);
    h2.emplace("Authorization", "Bearer T2");
    ASSERT_EQ(post(body, h2)->status, 200);
    { std::lock_guard<std::mutex> lk(mu_); EXPECT_EQ(seen_principal_, "bob"); }
    {
        std::lock_guard<std::mutex> lk(m);
        for (const auto& s : sessions_seen) EXPECT_EQ(s, "") << "auth saw a session id";
    }
    auto none = post(body, std_headers(body));
    ASSERT_TRUE(none);
    EXPECT_EQ(none->status, 401);
    EXPECT_TRUE(none->has_header("WWW-Authenticate"));
}

TEST_F(ModernHttpTest, BadOriginAndHostAre403OnModernPosts) {
    start();
    json body = call_request("echo");
    auto h = std_headers(body);
    h.emplace("Origin", "https://evil.example");
    auto res = post(body, h);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 403);
    auto hh = std_headers(body);
    hh.erase("Host");
    hh.emplace("Host", "evil.example");
    auto r2 = post(body, hh);
    ASSERT_TRUE(r2);
    EXPECT_EQ(r2->status, 403);
}

// ---------------------------------------------------------------------------
// Streaming, cancellation, the cap, concurrency
// ---------------------------------------------------------------------------

#ifndef _WIN32
std::string modern_raw_post(int port, const json& body, const std::vector<std::string>& extra = {}) {
    std::vector<std::string> lines = {
        "Content-Type: application/json", "Accept: application/json, text/event-stream",
        "MCP-Protocol-Version: 2026-07-28", "Mcp-Method: " + body.value("method", ""),
    };
    if (body.value("method", "") == "tools/call")
        lines.push_back("Mcp-Name: " + body["params"]["name"].get<std::string>());
    for (const auto& e : extra) lines.push_back(e);
    return raw_post(port, lines, body.dump());
}

TEST_F(ModernHttpTest, ProgressTokenStreamsAndTheFinalFrameEndsIt) {
    start();
    json body = call_request("ticks", json::object(), 1, {{"progressToken", "p1"}});
    raw_conn c;
    ASSERT_TRUE(c.open(port_));
    ASSERT_TRUE(c.send(modern_raw_post(port_, body, {"Last-Event-ID: 5", "Mcp-Session-Id: junk"})));
    const std::string out = c.read_until(std::chrono::seconds(5), [](const std::string& b) {
        return b.find("0\r\n\r\n") != std::string::npos;
    });
    EXPECT_EQ(raw_status(out), 200) << out;
    EXPECT_NE(out.find("text/event-stream"), std::string::npos);
    EXPECT_NE(out.find("X-Accel-Buffering: no"), std::string::npos);
    EXPECT_EQ(out.find("Mcp-Session-Id"), std::string::npos);
    EXPECT_NE(out.find("0\r\n\r\n"), std::string::npos) << "stream not terminated";
    auto frames = sse_frames(out);
    // 3 progress and the final frame; the context log is withheld because
    // the request carried no logLevel.
    ASSERT_EQ(frames.size(), 4u) << out;
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_FALSE(frames[i].contains("id")) << frames[i];  // notifications only
        EXPECT_TRUE(frames[i].contains("method"));
    }
    EXPECT_EQ(frames[0]["method"], "notifications/progress");
    EXPECT_TRUE(frames.back().contains("result"));
    EXPECT_EQ(frames.back()["result"]["resultType"], "complete");
}

TEST_F(ModernHttpTest, LogLevelStreamsAndJsonOnlyAcceptStaysInline) {
    start();
    json body = call_request("ticks", json::object(), 1, {{kLog, "debug"}});
    raw_conn c;
    ASSERT_TRUE(c.open(port_));
    ASSERT_TRUE(c.send(modern_raw_post(port_, body)));
    const std::string out = c.read_until(std::chrono::seconds(5), [](const std::string& b) {
        return b.find("0\r\n\r\n") != std::string::npos;
    });
    EXPECT_NE(out.find("text/event-stream"), std::string::npos) << out;
    auto frames = sse_frames(out);
    ASSERT_FALSE(frames.empty());
    EXPECT_TRUE(frames.back().contains("result"));
    bool saw_message = false;
    for (auto& f : frames) if (f.value("method", "") == "notifications/message") saw_message = true;
    EXPECT_TRUE(saw_message);
    // JSON-only Accept (gate off): inline JSON even with a token.
}

TEST_F(ModernHttpTest, JsonOnlyAcceptStaysInline) {
    start([](server::configuration& c) { c.require_accept_header = false; });
    json body = call_request("ticks", json::object(), 1, {{"progressToken", "p"}});
    auto h = without(std_headers(body), "Accept");
    h.emplace("Accept", "application/json");
    auto res = post(body, h);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_EQ(res->get_header_value("Content-Type").find("application/json"), 0u);
}

TEST_F(ModernHttpTest, InvalidLogLevelIsAPlain400NeverAStream) {
    start();
    json body = call_request("ticks", json::object(), 1, {{kLog, "verbose"}});
    auto res = post(body);
    expect_error(res, 400, -32602);
    EXPECT_NE(res->get_header_value("Content-Type").find("application/json"), std::string::npos);
}

TEST_F(ModernHttpTest, StreamedUnknownMethodIs404BeforeAnyStream) {
    start();
    json body = modern_request("no/such", json::object(), 1, {{"progressToken", "x"}});
    expect_error(post(body), 404, -32601);
}

TEST_F(ModernHttpTest, ClosingTheStreamCancelsTheModernRequest) {
    start();
    json body = call_request("waiter", json::object(), 1, {{"progressToken", "w"}});
    raw_conn c;
    ASSERT_TRUE(c.open(port_));
    ASSERT_TRUE(c.send(modern_raw_post(port_, body)));
    const std::string first = c.read_until(std::chrono::seconds(5), [](const std::string& b) {
        return b.find("event: message") != std::string::npos;
    });
    ASSERT_NE(first.find("event: message"), std::string::npos) << first;
    c.close();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!cancelled_.load() && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_TRUE(cancelled_.load());
}

TEST_F(ModernHttpTest, OneClientsDisconnectLeavesAnotherSameIdRequestAlone) {
    start();
    // Both clients use id 1 and a progress token; only the first disconnects.
    json a = call_request("waiter", json::object(), 1, {{"progressToken", "same"}});
    json b = call_request("gated", json::object(), 1, {{"progressToken", "same"}});
    raw_conn ca, cb;
    ASSERT_TRUE(cb.open(port_));
    ASSERT_TRUE(cb.send(modern_raw_post(port_, b)));
    ASSERT_TRUE(wait_started(1));
    ASSERT_TRUE(ca.open(port_));
    ASSERT_TRUE(ca.send(modern_raw_post(port_, a)));
    ASSERT_NE(ca.read_until(std::chrono::seconds(5), [](const std::string& s) {
        return s.find("event: message") != std::string::npos; }).find("event: message"),
        std::string::npos);
    ca.close();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!cancelled_.load() && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_TRUE(cancelled_.load());
    // The gated request is still running and gets its result.
    open_gate();
    const std::string out = cb.read_until(std::chrono::seconds(5), [](const std::string& s) {
        return s.find("0\r\n\r\n") != std::string::npos; });
    auto frames = sse_frames(out);
    ASSERT_FALSE(frames.empty()) << out;
    EXPECT_TRUE(frames.back().contains("result")) << out;
}
#endif

TEST_F(ModernHttpTest, TwoConcurrentPostsWithTheSameIdBothSucceed) {
    start();
    json body = call_request("gated", json::object(), 1);
    httplib::Result r1, r2;
    std::thread t1([&] { httplib::Client c("127.0.0.1", port_); c.set_read_timeout(10);
        r1 = c.Post("/mcp", std_headers(body), body.dump(), "application/json"); });
    std::thread t2([&] { httplib::Client c("127.0.0.1", port_); c.set_read_timeout(10);
        r2 = c.Post("/mcp", std_headers(body), body.dump(), "application/json"); });
    // Both are inside the handler at the same time: they overlapped.
    EXPECT_TRUE(wait_started(2));
    open_gate();
    t1.join();
    t2.join();
    ASSERT_TRUE(r1);
    ASSERT_TRUE(r2);
    EXPECT_EQ(r1->status, 200) << r1->body;
    EXPECT_EQ(r2->status, 200) << r2->body;
}

TEST_F(ModernHttpTest, TheCapAppliesToModernCallsInlineAndStreamed) {
    start([](server::configuration& c) { c.max_concurrent_calls = 1; c.http_thread_pool_size = 8; });
    json hold = call_request("gated", json::object(), 1);
    httplib::Result held;
    std::thread t([&] { httplib::Client c("127.0.0.1", port_); c.set_read_timeout(10);
        held = c.Post("/mcp", std_headers(hold), hold.dump(), "application/json"); });
    ASSERT_TRUE(wait_started(1));
    json second = call_request("echo", json::object(), 2);
    auto res = post(second);
    expect_error(res, 503, -32603, 2);
    EXPECT_EQ(res->get_header_value("Retry-After"), "1");
    json streamed = call_request("ticks", json::object(), 3, {{"progressToken", "t"}});
    auto r3 = post(streamed);
    expect_error(r3, 503, -32603, 3);
    EXPECT_EQ(r3->get_header_value("Retry-After"), "1");
    // Uncapped methods still pass.
    EXPECT_EQ(post(modern_request("server/discover", json::object(), 4))->status, 200);
    open_gate();
    t.join();
    ASSERT_TRUE(held);
    EXPECT_EQ(held->status, 200);
    EXPECT_EQ(post(second)->status, 200);
}

// ---------------------------------------------------------------------------
// Custom headers from tool parameters (x-mcp-header)
// ---------------------------------------------------------------------------

class ModernMirrorTest : public ModernHttpTest {
protected:
    void register_tools() override {
        ModernHttpTest::register_tools();
        tool t;
        t.name = "mirror";
        t.description = "mirrored arguments";
        t.parameters_schema = {
            {"type", "object"},
            {"properties",
             {{"region", {{"type", "string"}, {"x-mcp-header", "Region"}}},
              {"query", {{"type", "string"}}},
              {"count", {{"type", "integer"}, {"x-mcp-header", "Count"}}},
              {"flag", {{"type", "boolean"}, {"x-mcp-header", "Flag"}}},
              {"opt", {{"type", json::array({"string", "null"})}, {"x-mcp-header", "Opt"}}},
              {"nested",
               {{"type", "object"},
                {"properties", {{"deep", {{"type", "string"}, {"x-mcp-header", "Deep"}}}}}}}}}};
        srv_->register_tool(t, [this](const json&, const request_context&) -> json {
            ++mirror_calls_;
            return json::array({{{"type", "text"}, {"text", "mirrored"}}});
        });
    }

    // Posts a mirror call with the given arguments and extra headers.
    httplib::Result mirror(const json& args,
                           const std::vector<std::pair<std::string, std::string>>& headers) {
        json body = call_request("mirror", args);
        auto h = std_headers(body);
        for (const auto& kv : headers) h.emplace(kv.first, kv.second);
        return post(body, h);
    }
    std::atomic<int> mirror_calls_{0};
};

TEST_F(ModernMirrorTest, TheFourScenarioRowsOfTheSpecTable) {
    start();
    // Row 1: value provided, header provided and matching.
    auto ok = mirror({{"region", "us-west1"}}, {{"Mcp-Param-Region", "us-west1"}});
    ASSERT_TRUE(ok);
    EXPECT_EQ(ok->status, 200) << ok->body;
    EXPECT_EQ(mirror_calls_.load(), 1);
    // Row 1b: value provided, header differs.
    expect_error(mirror({{"region", "us-west1"}}, {{"Mcp-Param-Region", "eu"}}), 400, -32020);
    // Row 2: value null, header omitted: fine.
    EXPECT_EQ(mirror({{"region", nullptr}}, {})->status, 200);
    // Row 3: not in arguments, header omitted: fine.
    EXPECT_EQ(mirror(json::object(), {})->status, 200);
    // Row 4: header omitted but the value is in the body: rejected.
    expect_error(mirror({{"region", "us-west1"}}, {}), 400, -32020);
    // Header with no body value, or a null one: rejected.
    expect_error(mirror(json::object(), {{"Mcp-Param-Region", "x"}}), 400, -32020);
    expect_error(mirror({{"region", nullptr}}, {{"Mcp-Param-Region", "x"}}), 400, -32020);
    // (the null string argument fails the tool's own validation first)
    EXPECT_EQ(mirror_calls_.load(), 2);
}

TEST_F(ModernMirrorTest, NamesAreCaseInsensitiveValuesAreNot) {
    start();
    EXPECT_EQ(mirror({{"region", "us"}}, {{"mcp-param-region", "us"}})->status, 200);
    EXPECT_EQ(mirror({{"region", "us"}}, {{"MCP-PARAM-REGION", "us"}})->status, 200);
    expect_error(mirror({{"region", "us"}}, {{"Mcp-Param-Region", "US"}}), 400, -32020);
}

TEST_F(ModernMirrorTest, IntegersCompareNumerically) {
    start();
    EXPECT_EQ(mirror({{"count", 42}}, {{"Mcp-Param-Count", "42"}})->status, 200);
    EXPECT_EQ(mirror({{"count", 42}}, {{"Mcp-Param-Count", "42.0"}})->status, 200);
    EXPECT_EQ(mirror({{"count", -7}}, {{"Mcp-Param-Count", "-7"}})->status, 200);
    EXPECT_EQ(mirror({{"count", 0}}, {{"Mcp-Param-Count", "0"}})->status, 200);
    expect_error(mirror({{"count", 42}}, {{"Mcp-Param-Count", "42.5"}}), 400, -32020);
    expect_error(mirror({{"count", 42}}, {{"Mcp-Param-Count", "43"}}), 400, -32020);
    expect_error(mirror({{"count", 42}}, {{"Mcp-Param-Count", "forty"}}), 400, -32020);
    expect_error(mirror({{"count", 42}}, {{"Mcp-Param-Count", ""}}), 400, -32020);
    // The safe range of JavaScript integers.
    EXPECT_EQ(mirror({{"count", 9007199254740991LL}},
                     {{"Mcp-Param-Count", "9007199254740991"}})->status, 200);
    expect_error(mirror({{"count", 9007199254740993LL}},
                        {{"Mcp-Param-Count", "9007199254740993"}}), 400, -32020);
}

TEST_F(ModernMirrorTest, BooleansAreLowercaseTrueAndFalse) {
    start();
    EXPECT_EQ(mirror({{"flag", true}}, {{"Mcp-Param-Flag", "true"}})->status, 200);
    EXPECT_EQ(mirror({{"flag", false}}, {{"Mcp-Param-Flag", "false"}})->status, 200);
    expect_error(mirror({{"flag", true}}, {{"Mcp-Param-Flag", "True"}}), 400, -32020);
    expect_error(mirror({{"flag", true}}, {{"Mcp-Param-Flag", "false"}}), 400, -32020);
}

TEST_F(ModernMirrorTest, NullableTypeTakesTheNullRow) {
    start();
    EXPECT_EQ(mirror({{"opt", nullptr}}, {})->status, 200);
    EXPECT_EQ(mirror({{"opt", "v"}}, {{"Mcp-Param-Opt", "v"}})->status, 200);
    expect_error(mirror({{"opt", "v"}}, {}), 400, -32020);
}

TEST_F(ModernMirrorTest, NestedPropertiesAreMirrored) {
    start();
    EXPECT_EQ(mirror({{"nested", {{"deep", "x"}}}}, {{"Mcp-Param-Deep", "x"}})->status, 200);
    expect_error(mirror({{"nested", {{"deep", "x"}}}}, {}), 400, -32020);
    expect_error(mirror({{"nested", {{"deep", "x"}}}}, {{"Mcp-Param-Deep", "y"}}), 400, -32020);
    EXPECT_EQ(mirror({{"nested", json::object()}}, {})->status, 200);
}

TEST_F(ModernMirrorTest, Base64CarriesWhatCannotBePlain) {
    start();
    // "Hello, 世界", " padded ", "line1\nline2" and a sentinel-looking value.
    EXPECT_EQ(mirror({{"region", "Hello, \xe4\xb8\x96\xe7\x95\x8c"}},
                     {{"Mcp-Param-Region", "=?base64?SGVsbG8sIOS4lueVjA==?="}})->status, 200);
    EXPECT_EQ(mirror({{"region", " padded "}},
                     {{"Mcp-Param-Region", "=?base64?IHBhZGRlZCA=?="}})->status, 200);
    EXPECT_EQ(mirror({{"region", "line1\nline2"}},
                     {{"Mcp-Param-Region", "=?base64?bGluZTEKbGluZTI=?="}})->status, 200);
    EXPECT_EQ(mirror({{"region", "=?base64?literal?="}},
                     {{"Mcp-Param-Region", "=?base64?PT9iYXNlNjQ/bGl0ZXJhbD89?="}})->status, 200);
    // The encoded form decodes to something else.
    expect_error(mirror({{"region", "us"}},
                        {{"Mcp-Param-Region", "=?base64?SGVsbG8sIOS4lueVjA==?="}}), 400, -32020);
    // Broken Base64, wrong marker case.
    expect_error(mirror({{"region", "us"}}, {{"Mcp-Param-Region", "=?base64?@@@@?="}}), 400, -32020);
    expect_error(mirror({{"region", "us"}}, {{"Mcp-Param-Region", "=?Base64?dXM=?="}}), 400, -32020);
    // A non-ASCII byte sent plain is invalid; a plain value that is not Base64
    // but starts like one is simply plain.
    expect_error(mirror({{"region", "h\xc3\xa9"}}, {{"Mcp-Param-Region", "h\xc3\xa9"}}), 400, -32020);
}

#ifndef _WIN32
TEST_F(ModernMirrorTest, ControlCharactersInAMirroredHeaderAreRejected) {
    start();
    json body = call_request("mirror", {{"region", "us"}});
    for (const std::string bad : {std::string("us\x01x"), std::string("us\x7f"),
                                  std::string("a\x00" "b", 3)}) {
        raw_conn c;
        ASSERT_TRUE(c.open(port_));
        std::vector<std::string> lines = {
            "Content-Type: application/json", "Accept: application/json, text/event-stream",
            "MCP-Protocol-Version: 2026-07-28", "Mcp-Method: tools/call", "Mcp-Name: mirror",
            "Mcp-Param-Region: " + bad};
        ASSERT_TRUE(c.send(raw_post(port_, lines, body.dump())));
        const std::string out = c.read_until(std::chrono::seconds(5),
            [](const std::string& b) { return b.find("\r\n\r\n") != std::string::npos &&
                                              b.find('}') != std::string::npos; });
        // Either httplib refuses the header line outright, or the server
        // answers -32020: the call never ran.
        const int status = raw_status(out);
        EXPECT_TRUE(status == 400) << out;
    }
    EXPECT_EQ(mirror_calls_.load(), 0);
}
#endif

TEST_F(ModernMirrorTest, PercentSequencesStayRawAndAreCompared) {
    start();
    // The header is compared as sent: "%41" is not "A", and a literal
    // "100%25" matches a body of "100%25".
    expect_error(mirror({{"region", "A"}}, {{"Mcp-Param-Region", "%41"}}), 400, -32020);
    EXPECT_EQ(mirror({{"region", "100%25"}}, {{"Mcp-Param-Region", "100%25"}})->status, 200);
    expect_error(mirror({{"region", "100%"}}, {{"Mcp-Param-Region", "100%25"}}), 400, -32020);
    // %0d%0a stays a literal "%0d%0a", never a CRLF.
    expect_error(mirror({{"region", "a\r\nb"}}, {{"Mcp-Param-Region", "a%0d%0ab"}}), 400, -32020);
}

TEST_F(ModernMirrorTest, UnrecognizedParamHeadersAreIgnoredAndDuplicatesRejected) {
    start();
    EXPECT_EQ(mirror({{"query", "select"}}, {{"Mcp-Param-Query", "whatever"}})->status, 200);
    EXPECT_EQ(mirror(json::object(), {{"Mcp-Param-Nothing", "x"}})->status, 200)
        << "unrecognized headers are not our business";
    expect_error(mirror({{"region", "us"}},
                        {{"Mcp-Param-Region", "us"}, {"Mcp-Param-Region", "us"}}), 400, -32020);
}

TEST_F(ModernMirrorTest, UnknownToolIsLeftToTheHandler) {
    start();
    json body = call_request("nosuchtool", {{"region", "us"}});
    auto res = post(body);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
}

class ModernRegistrationTest : public ModernHttpTest {
protected:
    void SetUp() override { start(); }
    json try_schema(const json& schema, bool expect_ok, const std::string& name = "t") {
        tool t;
        t.name = name;
        t.description = "d";
        t.parameters_schema = schema;
        const auto handler = [](const json&, const request_context&) -> json {
            return json::array();
        };
        if (expect_ok) {
            EXPECT_NO_THROW(srv_->register_tool(t, context_tool_handler(handler))) << schema.dump();
        } else {
            EXPECT_THROW(srv_->register_tool(t, context_tool_handler(handler)), std::invalid_argument)
                << schema.dump();
        }
        return t.parameters_schema;
    }
    static json obj(const json& props) { return {{"type", "object"}, {"properties", props}}; }
    size_t tool_count() {
        json r = body_of(post(modern_request("tools/list", json::object())))["result"];
        return r["tools"].size();
    }
};

TEST_F(ModernRegistrationTest, InvalidAnnotationsAreRefusedAndLeaveNothingBehind) {
    const size_t before = tool_count();
    const json s = {{"type", "string"}};
    auto with = [&](const json& h, const std::string& type = "string") {
        return obj({{"a", {{"type", type}, {"x-mcp-header", h}}}});
    };
    try_schema(with(""), false, "t1");
    try_schema(with("has space"), false, "t2");
    try_schema(with("co:lon"), false, "t3");
    try_schema(with("cr\r"), false, "t4");
    try_schema(with("lf\n"), false, "t5");
    try_schema(with(7), false, "t6");
    try_schema(with("N", "number"), false, "t7");
    try_schema(with("N", "array"), false, "t8");
    try_schema(obj({{"a", {{"x-mcp-header", "N"}}}}), false, "t9");
    try_schema(obj({{"a", {{"type", json::array({"string", "integer"})}, {"x-mcp-header", "N"}}}}),
               false, "t10");
    try_schema(obj({{"a", {{"type", json::array({"null"})}, {"x-mcp-header", "N"}}}}), false, "t11");
    // duplicates, case-insensitive
    try_schema(obj({{"a", {{"type", "string"}, {"x-mcp-header", "Same"}}},
                    {"b", {{"type", "string"}, {"x-mcp-header", "SAME"}}}}), false, "t12");
    // unreachable positions
    try_schema(obj({{"a", {{"type", "array"},
                           {"items", {{"type", "string"}, {"x-mcp-header", "N"}}}}}}), false, "t13");
    try_schema({{"type", "object"},
                {"oneOf", json::array({{{"properties", {{"a", {{"type", "string"}, {"x-mcp-header", "N"}}}}}}})}},
               false, "t14");
    try_schema({{"type", "object"},
                {"allOf", json::array({{{"properties", {{"a", {{"type", "string"}, {"x-mcp-header", "N"}}}}}}})}},
               false, "t15");
    try_schema({{"type", "object"},
                {"if", {{"properties", {{"a", {{"type", "string"}, {"x-mcp-header", "N"}}}}}}}},
               false, "t16");
    try_schema({{"type", "object"},
                {"properties", {{"a", {{"$ref", "#/$defs/x"}}}}},
                {"$defs", {{"x", {{"type", "string"}, {"x-mcp-header", "N"}}}}}},
               false, "t17");
    try_schema({{"type", "object"}, {"x-mcp-header", "Root"}}, false, "t18");
    try_schema(obj({{"a", {{"type", "object"},
                           {"additionalProperties", {{"type", "string"}, {"x-mcp-header", "N"}}}}}}),
               false, "t19");
    EXPECT_EQ(tool_count(), before) << "a refused tool must not appear";
}

TEST_F(ModernRegistrationTest, ValidAnnotationsAreAccepted) {
    try_schema(obj({{"a", {{"type", "string"}, {"x-mcp-header", "A"}}},
                    {"b", {{"type", "integer"}, {"x-mcp-header", "B-b_1.2"}}},
                    {"c", {{"type", "boolean"}, {"x-mcp-header", "C"}}},
                    {"d", {{"type", json::array({"string", "null"})}, {"x-mcp-header", "D"}}},
                    {"e", {{"type", "object"},
                           {"properties", {{"f", {{"type", "string"}, {"x-mcp-header", "F"}}}}}}}}),
               true, "ok1");
    // data that merely mentions the key, and a property of that name, are not annotations
    try_schema(obj({{"x-mcp-header", {{"type", "string"}}},
                    {"k", {{"type", "string"}, {"default", {{"x-mcp-header", "nope"}}},
                           {"enum", json::array({"a"})}}}}),
               true, "ok2");
}

// ---------------------------------------------------------------------------
// GET and DELETE under the eras
// ---------------------------------------------------------------------------

TEST_F(ModernHttpTest, GetAndDeleteAre405UnderTheModernEra) {
    std::mutex m;
    std::vector<std::string> sessions_seen;
    start([](server::configuration& c) { c.protocol_eras = protocol_eras::modern; });
    srv_->set_auth_handler([&](const std::string&, const std::string& sid) {
        std::lock_guard<std::mutex> lk(m);
        sessions_seen.push_back(sid);
        return true;
    });
    for (const bool with_session : {false, true}) {
        httplib::Headers h;
        h.emplace("Authorization", "Bearer t");
        h.emplace("Last-Event-ID", "3");
        if (with_session) h.emplace("Mcp-Session-Id", "some-session");
        auto g = cli_->Get("/mcp", h);
        ASSERT_TRUE(g);
        EXPECT_EQ(g->status, 405);
        EXPECT_EQ(g->get_header_value("Allow"), "POST, OPTIONS");
        EXPECT_EQ(code_of(g), -32600);
        EXPECT_EQ(body_of(g)["id"], nullptr);
        auto d = cli_->Delete("/mcp", h);
        ASSERT_TRUE(d);
        EXPECT_EQ(d->status, 405);
        EXPECT_EQ(d->get_header_value("Allow"), "POST, OPTIONS");
    }
    // Auth still runs first, and never sees a session id.
    auto unauth = cli_->Get("/mcp");
    ASSERT_TRUE(unauth);
    EXPECT_EQ(unauth->status, 401);
    std::lock_guard<std::mutex> lk(m);
    for (const auto& sid : sessions_seen) EXPECT_EQ(sid, "");
}

TEST_F(ModernHttpTest, GetAndDeleteServeLegacySessionsOnlyUnderBoth) {
    start();
    auto g = cli_->Get("/mcp", httplib::Headers{{"Accept", "text/event-stream"}});
    ASSERT_TRUE(g);
    EXPECT_EQ(g->status, 400);  // no session: unchanged
    auto g2 = cli_->Get("/mcp", httplib::Headers{{"Mcp-Session-Id", "nope"}});
    ASSERT_TRUE(g2);
    EXPECT_EQ(g2->status, 404);
    auto d = cli_->Delete("/mcp", httplib::Headers{{"Mcp-Session-Id", "nope"}});
    ASSERT_TRUE(d);
    EXPECT_EQ(d->status, 404);
}

// ---------------------------------------------------------------------------
// CORS
// ---------------------------------------------------------------------------

class ModernCorsTest : public ModernMirrorTest {
protected:
    httplib::Result preflight(const std::string& requested = "") {
        httplib::Headers h = {{"Origin", "http://127.0.0.1:3000"},
                              {"Access-Control-Request-Method", "POST"}};
        if (!requested.empty()) h.emplace("Access-Control-Request-Headers", requested);
        return cli_->Options("/mcp", h);
    }
    static bool lists(const std::string& list, const std::string& name) {
        std::string l = ", " + list + ",";
        std::string n = ", " + name + ",";
        auto lower = [](std::string x) {
            for (auto& c : x) c = (char)std::tolower((unsigned char)c);
            return x;
        };
        return lower(l).find(lower(n)) != std::string::npos;
    }
};

TEST_F(ModernCorsTest, PreflightEchoesTheAllowedIntersection) {
    start();
    auto res = preflight("Content-Type, Mcp-Method, mcp-name, Mcp-Param-Region, Mcp-Param-Deep, "
                         "Mcp-Param-Unknown, X-Evil, Mcp-Session-Id, MCP-Protocol-Version");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 204);
    const std::string allow = res->get_header_value("Access-Control-Allow-Headers");
    for (const char* ok : {"Content-Type", "Mcp-Method", "mcp-name", "Mcp-Param-Region",
                           "Mcp-Param-Deep", "Mcp-Session-Id", "MCP-Protocol-Version"})
        EXPECT_TRUE(lists(allow, ok)) << ok << " in " << allow;
    for (const char* bad : {"Mcp-Param-Unknown", "X-Evil"})
        EXPECT_FALSE(lists(allow, bad)) << bad << " in " << allow;
    EXPECT_NE(res->get_header_value("Vary").find("Access-Control-Request-Headers"),
              std::string::npos);
    EXPECT_EQ(res->get_header_value("Access-Control-Allow-Origin"), "http://127.0.0.1:3000");
}

TEST_F(ModernCorsTest, WithoutRequestedHeadersTheStaticListAnswers) {
    start();
    auto res = preflight();
    ASSERT_TRUE(res);
    const std::string allow = res->get_header_value("Access-Control-Allow-Headers");
    for (const char* ok : {"Authorization", "Content-Type", "Accept", "Mcp-Session-Id",
                           "MCP-Protocol-Version", "Mcp-Method", "Mcp-Name"})
        EXPECT_TRUE(lists(allow, ok)) << ok << " in " << allow;
}

TEST_F(ModernCorsTest, ModernEraDropsTheSessionHeaderAndTheOtherMethods) {
    start([](server::configuration& c) { c.protocol_eras = protocol_eras::modern; });
    auto res = preflight("Mcp-Session-Id, Mcp-Method, Mcp-Param-Region");
    ASSERT_TRUE(res);
    const std::string allow = res->get_header_value("Access-Control-Allow-Headers");
    EXPECT_FALSE(lists(allow, "Mcp-Session-Id")) << allow;
    EXPECT_TRUE(lists(allow, "Mcp-Method"));
    EXPECT_TRUE(lists(allow, "Mcp-Param-Region"));
    EXPECT_EQ(res->get_header_value("Access-Control-Allow-Methods"), "POST, OPTIONS");
    auto plain = preflight();
    EXPECT_FALSE(lists(plain->get_header_value("Access-Control-Allow-Headers"), "Mcp-Session-Id"));
}

TEST_F(ModernCorsTest, LegacyEraKeepsItsFixedList) {
    start([](server::configuration& c) { c.protocol_eras = protocol_eras::legacy; });
    auto res = preflight("Mcp-Method, Content-Type");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->get_header_value("Access-Control-Allow-Headers"),
              "Authorization, Content-Type, Accept, Mcp-Session-Id, MCP-Protocol-Version");
    EXPECT_EQ(res->get_header_value("Access-Control-Allow-Methods"), "GET, POST, DELETE, OPTIONS");
}

TEST_F(ModernCorsTest, ModernResponsesExposeNoSessionId) {
    start();
    json body = call_request("echo");
    auto h = std_headers(body);
    h.emplace("Origin", "http://127.0.0.1:3000");
    auto res = post(body, h);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_EQ(res->get_header_value("Access-Control-Allow-Origin"), "http://127.0.0.1:3000");
    EXPECT_EQ(res->get_header_value("Access-Control-Expose-Headers"), "Retry-After");
    // The legacy path still exposes its headers.
    httplib::Headers lh = {{"Content-Type", "application/json"},
                           {"Accept", "application/json, text/event-stream"},
                           {"Origin", "http://127.0.0.1:3000"}};
    json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                 {"params", {{"protocolVersion", MCP_VERSION},
                             {"clientInfo", {{"name", "L"}, {"version", "1"}}},
                             {"capabilities", json::object()}}}};
    auto ires = cli_->Post("/mcp", lh, init.dump(), "application/json");
    ASSERT_TRUE(ires);
    EXPECT_NE(ires->get_header_value("Access-Control-Expose-Headers").find("Mcp-Session-Id"),
              std::string::npos);
    httplib::Headers dh = {{"Mcp-Session-Id", ires->get_header_value("Mcp-Session-Id")}};
    cli_->Delete("/mcp", dh);
}

TEST_F(ModernCorsTest, ForeignOriginIsStill403) {
    start();
    auto res = cli_->Options("/mcp", httplib::Headers{{"Origin", "https://evil.example"},
                                      {"Access-Control-Request-Method", "POST"}});
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 403);
}

}  // namespace
