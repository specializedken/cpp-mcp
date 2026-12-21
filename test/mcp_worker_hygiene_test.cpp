/**
 * @file mcp_worker_hygiene_test.cpp
 * @brief Worker hygiene: socket timeouts, stream buffering headers,
 *        dispatcher locking under a stalled reader, and the concurrent
 *        call cap.
 *
 * The raw-socket tests are POSIX-only, guarded like mcp_stdio_test.cpp.
 * Every wait in this file is bounded by a deadline: a test may fail or
 * hang its own assertions, but it must never hang the suite.
 */

#include <gtest/gtest.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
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
#include "server_test_access.h"
#include "httplib.h"

using namespace mcp;
using json = nlohmann::ordered_json;

namespace {

// Distinct from the ranges owned by mcp_test.cpp (9100+) and
// mcp_lifecycle_test.cpp (9500+/9600+): those counters are file-local, so
// each suite needs its own range or two tests can share a port.
int next_hygiene_port() {
    static int port = 9700;
    return port++;
}

// Initialize a session over Streamable HTTP (same dance as the other
// suites: initialize request, then the initialized notification).
std::string init_session(httplib::Client& cli, int port) {
    json init_req = {
        {"jsonrpc", "2.0"},
        {"id", 1},
        {"method", "initialize"},
        {"params", {
            {"protocolVersion", MCP_VERSION},
            {"clientInfo", {{"name", "HygieneClient"}, {"version", "1.0.0"}}},
            {"capabilities", json::object()}
        }}
    };
    httplib::Headers headers;
    headers.emplace("Content-Type", "application/json");
    headers.emplace("Accept", "application/json, text/event-stream");
    auto res = cli.Post("/mcp", headers, init_req.dump(), "application/json");
    if (!res || res->status != 200) return "";
    std::string sid = res->get_header_value("Mcp-Session-Id");
    if (sid.empty()) return "";

    json notif = {{"jsonrpc", "2.0"}, {"method", "notifications/initialized"}};
    httplib::Headers nheaders;
    nheaders.emplace("Content-Type", "application/json");
    nheaders.emplace("Accept", "application/json, text/event-stream");
    nheaders.emplace("Mcp-Session-Id", sid);
    cli.Post("/mcp", nheaders, notif.dump(), "application/json");
    return sid;
}

// GET a path and capture the response headers, then cancel the stream:
// the content receiver returns false after the headers, which is all an
// SSE endpoint ever sends up front anyway.
std::pair<int, std::string> grab_header(httplib::Client& cli,
                                        const std::string& path,
                                        const std::string& header_name,
                                        const httplib::Headers& extra = {}) {
    int status = 0;
    std::string value;
    cli.Get(path, extra,
            [&](const httplib::Response& res) {
                status = res.status;
                value = res.get_header_value(header_name.c_str());
                return false; // cancel: headers only
            },
            [](const char*, size_t) { return false; });
    return {status, value};
}

// The GET that opens a Streamable HTTP SSE stream for a session, as raw
// HTTP/1.1 bytes.
std::string stream_request(int port, const std::string& session_id) {
    return "GET /mcp HTTP/1.1\r\n"
           "Host: 127.0.0.1:" + std::to_string(port) + "\r\n"
           "Mcp-Session-Id: " + session_id + "\r\n"
           "Accept: text/event-stream\r\n"
           "\r\n";
}

class WorkerHygieneTest : public ::testing::Test {
protected:
    void SetUp() override {
        port_ = next_hygiene_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port_;
        conf.name = "HygieneServer";
        conf.version = "1.0.0";
        // The legacy /sse stream needs its own header assertion.
        conf.enable_legacy_sse_transport = true;
        conf.max_sessions = 10;

        srv_ = std::make_unique<server>(conf);
        srv_->start(false);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        cli_ = std::make_unique<httplib::Client>("127.0.0.1", port_);
        cli_->set_connection_timeout(2);
        cli_->set_read_timeout(5);
    }

    void TearDown() override {
        cli_.reset();
        if (srv_) srv_->stop();
        srv_.reset();
    }

    int port_ = 0;
    std::unique_ptr<server> srv_;
    std::unique_ptr<httplib::Client> cli_;
};

// ===========================================================================
// X-Accel-Buffering on the SSE streams
// ===========================================================================

// Reverse proxies (nginx and friends) buffer text/event-stream responses
// by default, which swallows the keepalives and delays events until the
// buffer fills or the stream ends. X-Accel-Buffering: no turns that off
// at the proxy. Both stream endpoints must carry it.
TEST_F(WorkerHygieneTest, XAccelBufferingHeaderOnStreams) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    auto [mcp_status, mcp_value] = grab_header(
        *cli_, "/mcp", "X-Accel-Buffering",
        {{"Mcp-Session-Id", sid}, {"Accept", "text/event-stream"}});
    EXPECT_EQ(mcp_status, 200);
    EXPECT_EQ(mcp_value, "no") << "GET /mcp stream must disable proxy buffering";

    auto [sse_status, sse_value] = grab_header(*cli_, "/sse", "X-Accel-Buffering");
    EXPECT_EQ(sse_status, 200);
    EXPECT_EQ(sse_value, "no") << "legacy /sse stream must disable proxy buffering";
}

// ===========================================================================
// Socket timeouts reach cpp-httplib
// ===========================================================================

// The defaults must match the values httplib effectively runs with today,
// so making them configurable does not change behaviour out of the box.
TEST_F(WorkerHygieneTest, TimeoutDefaultsMatchHttplibEffectiveValues) {
    EXPECT_EQ(server_test_access::read_timeout_sec(*srv_), 5u);
    EXPECT_EQ(server_test_access::write_timeout_sec(*srv_), 5u);
    EXPECT_EQ(server_test_access::keep_alive_timeout_sec(*srv_), 5u);
}

class TimeoutTest : public ::testing::Test {
protected:
    void SetUp() override {
        port_ = next_hygiene_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port_;
        conf.enable_legacy_sse_transport = true;
        conf.max_sessions = 10;
        // Values distinct from the defaults (5/5/5) so the getters below
        // cannot pass by coincidence.
        conf.read_timeout_sec = 11;
        conf.write_timeout_sec = 13;
        conf.keep_alive_timeout_sec = 7;

        srv_ = std::make_unique<server>(conf);
        srv_->start(false);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        cli_ = std::make_unique<httplib::Client>("127.0.0.1", port_);
        cli_->set_connection_timeout(2);
        cli_->set_read_timeout(5);
        // The client defaults to Connection: close, and httplib only emits
        // the Keep-Alive header on responses that keep the connection.
        cli_->set_keep_alive(true);
    }

    void TearDown() override {
        cli_.reset();
        if (srv_) srv_->stop();
        srv_.reset();
    }

    int port_ = 0;
    std::unique_ptr<server> srv_;
    std::unique_ptr<httplib::Client> cli_;
};

// White-box: the configuration values must reach the server members that
// start() hands to httplib's setters, not just sit in the struct.
TEST_F(TimeoutTest, TimeoutsReachHttplib) {
    EXPECT_EQ(server_test_access::read_timeout_sec(*srv_), 11u);
    EXPECT_EQ(server_test_access::write_timeout_sec(*srv_), 13u);
    EXPECT_EQ(server_test_access::keep_alive_timeout_sec(*srv_), 7u);
}

// End-to-end: httplib builds the Keep-Alive response header from its own
// member, so the header proves the configured value actually landed in it.
TEST_F(TimeoutTest, KeepAliveTimeoutVisibleInResponseHeader) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty());

    json ping = {{"jsonrpc", "2.0"}, {"id", 99}, {"method", "ping"}};
    httplib::Headers headers;
    headers.emplace("Content-Type", "application/json");
    headers.emplace("Accept", "application/json, text/event-stream");
    headers.emplace("Mcp-Session-Id", sid);
    auto res = cli_->Post("/mcp", headers, ping.dump(), "application/json");
    ASSERT_TRUE(res);
    ASSERT_EQ(res->status, 200);

    std::string keep_alive = res->get_header_value("Keep-Alive");
    EXPECT_NE(keep_alive.find("timeout=7"), std::string::npos)
        << "Keep-Alive header: " << keep_alive;
}

// ===========================================================================
// Slow calls must not starve the other methods
// ===========================================================================

// The concurrent-call cap admits at most max_concurrent_calls (default 32)
// tools/call / resources/read / prompts/get at once; calls beyond the cap are
// refused immediately with 503 instead of occupying a worker. Without the cap,
// a pile of slow calls can park every HTTP worker and tools/list queues behind
// them with no reply.
//
// This test uses the DEFAULT cap and never names the configuration field, so
// it compiles against a tree without the cap -- and must fail there: with 40
// workers and no cap, all 40 gated calls park every worker and tools/list gets
// no response within its deadline. With the cap in place, 32 calls park, 8 are
// refused, and 8 workers stay free for tools/list.
class StarvationTest : public ::testing::Test {
protected:
    void SetUp() override {
        port_ = next_hygiene_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port_;
        conf.name = "StarvationServer";
        conf.version = "1.0.0";
        // More workers than the default cap (32): with the cap enforced, some
        // workers stay free for tools/list and the over-cap 503s.
        conf.http_thread_pool_size = 40;
        conf.max_sessions = 10;

        srv_ = std::make_unique<server>(conf);

        // A tool whose handler blocks until the gate opens, so each admitted
        // call parks its worker for the duration of the test.
        auto slow = tool_builder("slow").with_description("Gated slow call").build();
        srv_->register_tool(slow, [this](const json&, const std::string&) -> json {
            started_.fetch_add(1);
            wait_for_gate();
            return json::array({{{"type", "text"}, {"text", "done"}}});
        });

        srv_->start(false);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    void TearDown() override {
        // Always release the gate first so blocked handlers (and the caller
        // threads waiting on their replies) drain before the server stops.
        open_gate();
        for (auto& t : caller_threads_) {
            t.join();
        }
        caller_threads_.clear();
        if (srv_) {
            srv_->stop();
        }
        srv_.reset();
    }

    // Block until open_gate() is called, with a hard deadline so a forgotten
    // release can never hang the suite.
    void wait_for_gate() {
        std::unique_lock<std::mutex> lk(gate_mu_);
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (!gate_open_ && std::chrono::steady_clock::now() < deadline) {
            gate_cv_.wait_for(lk, std::chrono::milliseconds(100));
        }
    }

    void open_gate() {
        {
            std::lock_guard<std::mutex> lk(gate_mu_);
            gate_open_ = true;
        }
        gate_cv_.notify_all();
    }

    // Fire one gated tools/call from its own thread and client (httplib
    // clients are not safe for concurrent use). finished_ counts a caller once
    // its thread is done -- a refused (503) call finishes immediately, an
    // admitted call after the gate, and a caller whose connect failed also
    // finishes -- so the settle handshake below never waits on a dead connect.
    void launch_caller(int id, const std::string& sid) {
        caller_threads_.emplace_back([this, id, sid] {
            httplib::Client cli("127.0.0.1", port_);
            // Generous connect timeout: under full-suite load 40 simultaneous
            // connects can queue behind the accept loop, and a short timeout
            // would strand the caller and stall the settle handshake.
            cli.set_connection_timeout(10);
            cli.set_read_timeout(30);
            json req = {{"jsonrpc", "2.0"}, {"id", id}, {"method", "tools/call"},
                        {"params", {{"name", "slow"}, {"arguments", json::object()}}}};
            httplib::Headers headers;
            headers.emplace("Content-Type", "application/json");
            headers.emplace("Accept", "application/json, text/event-stream");
            headers.emplace("Mcp-Session-Id", sid);
            cli.Post("/mcp", headers, req.dump(), "application/json");
            finished_.fetch_add(1);
        });
    }

    int port_ = 0;
    std::unique_ptr<server> srv_;
    std::atomic<int> started_{0};   // gated handlers that began running
    std::atomic<int> finished_{0};  // caller threads done (replied, refused, or connect failed)
    std::mutex gate_mu_;
    std::condition_variable gate_cv_;
    bool gate_open_ = false;
    std::vector<std::thread> caller_threads_;
};

TEST_F(StarvationTest, SlowCallsDoNotStarveOtherMethods) {
    // Establish a session with a control client before any caller fires.
    httplib::Client control("127.0.0.1", port_);
    control.set_connection_timeout(2);
    control.set_read_timeout(5);
    auto sid = init_session(control, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    const int callers = 40;
    for (int i = 0; i < callers; i++) {
        launch_caller(i, sid);
    }

    // Handshake that works with or without the cap: every caller is accounted
    // for once it has either started a handler (admitted, parked on the gate)
    // or finished its thread (refused, or a connect that failed under load).
    // No cap -> started reaches 40, finished stays 0. Cap -> started reaches
    // the cap and finished makes up the difference.
    const auto settle_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (started_.load() + finished_.load() < callers &&
           std::chrono::steady_clock::now() < settle_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_GE(started_.load() + finished_.load(), callers)
        << "callers did not settle (started=" << started_.load()
        << ", finished=" << finished_.load() << ")";

    // The guarantee under test: tools/list still gets a reply while the slow
    // calls hold their workers. This is what goes red without the cap. The
    // generous connect timeout keeps a loaded accept loop from stranding this
    // one probe; the read timeout is the starvation deadline.
    httplib::Client lister("127.0.0.1", port_);
    lister.set_connection_timeout(10);
    lister.set_read_timeout(10);
    json list_req = {{"jsonrpc", "2.0"}, {"id", 1000}, {"method", "tools/list"}};
    httplib::Headers list_headers;
    list_headers.emplace("Content-Type", "application/json");
    list_headers.emplace("Accept", "application/json, text/event-stream");
    list_headers.emplace("Mcp-Session-Id", sid);
    auto list_res = lister.Post("/mcp", list_headers, list_req.dump(), "application/json");
    ASSERT_TRUE(list_res) << "tools/list got no reply while slow calls were running";
    EXPECT_EQ(list_res->status, 200);

    // Release everyone and let the admitted calls drain.
    open_gate();
    for (auto& t : caller_threads_) {
        t.join();
    }
    caller_threads_.clear();
    // With the cap, fewer calls than callers were admitted (the rest were
    // refused), which is exactly what kept workers free for tools/list.
    EXPECT_LT(started_.load(), callers) << "the cap should have refused over-cap calls";
}

// ===========================================================================
// The concurrent-call cap
// ===========================================================================

// Base for the cap tests: a server with an explicit max_concurrent_calls, a
// gated tool whose handler parks until released, and a tool that throws on
// its first call. Workers always exceed the cap, or over-cap calls could not
// be refused on a free worker and the cap would be meaningless.
class CappedCallTestBase : public ::testing::Test {
protected:
    void SetUpCapped(unsigned int cap, size_t workers) {
        port_ = next_hygiene_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port_;
        conf.name = "CappedServer";
        conf.version = "1.0.0";
        conf.max_concurrent_calls = cap;
        conf.http_thread_pool_size = workers;
        conf.max_sessions = 10;

        srv_ = std::make_unique<server>(conf);

        auto slow = tool_builder("slow").with_description("Gated slow call").build();
        srv_->register_tool(slow, [this](const json&, const std::string&) -> json {
            started_.fetch_add(1);
            wait_for_gate();
            return json::array({{{"type", "text"}, {"text", "done"}}});
        });

        auto thrower = tool_builder("thrower")
                           .with_description("Throws on its first call")
                           .build();
        srv_->register_tool(thrower, [this](const json&, const std::string&) -> json {
            if (thrower_calls_.fetch_add(1) == 0) {
                throw std::runtime_error("boom");
            }
            return json::array({{{"type", "text"}, {"text", "recovered"}}});
        });

        srv_->start(false);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        cli_ = std::make_unique<httplib::Client>("127.0.0.1", port_);
        cli_->set_connection_timeout(2);
        cli_->set_read_timeout(5);
    }

    void TearDown() override {
        open_gate();
        if (srv_) {
            srv_->stop();
        }
        srv_.reset();
    }

    // Block until open_gate() is called, with a hard deadline so a forgotten
    // release can never hang the suite.
    void wait_for_gate() {
        std::unique_lock<std::mutex> lk(gate_mu_);
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (!gate_open_ && std::chrono::steady_clock::now() < deadline) {
            gate_cv_.wait_for(lk, std::chrono::milliseconds(100));
        }
    }

    void open_gate() {
        {
            std::lock_guard<std::mutex> lk(gate_mu_);
            gate_open_ = true;
        }
        gate_cv_.notify_all();
    }

    json tools_call_request(int id, const std::string& name) {
        return {{"jsonrpc", "2.0"}, {"id", id}, {"method", "tools/call"},
                {"params", {{"name", name}, {"arguments", json::object()}}}};
    }

    httplib::Headers session_headers(const std::string& sid) {
        httplib::Headers headers;
        headers.emplace("Content-Type", "application/json");
        headers.emplace("Accept", "application/json, text/event-stream");
        headers.emplace("Mcp-Session-Id", sid);
        return headers;
    }

    int port_ = 0;
    std::unique_ptr<server> srv_;
    std::unique_ptr<httplib::Client> cli_;
    std::atomic<int> started_{0};
    std::atomic<int> thrower_calls_{0};
    std::mutex gate_mu_;
    std::condition_variable gate_cv_;
    bool gate_open_ = false;
};

class CallCapTest : public CappedCallTestBase {
protected:
    void SetUp() override { SetUpCapped(4, 8); }
};

class ThrowingCallSlotTest : public CappedCallTestBase {
protected:
    void SetUp() override { SetUpCapped(1, 4); }
};

// With the cap at 4, six concurrent tools/call: exactly four run, the other
// two are refused immediately with 503 + Retry-After: 1 + a JSON-RPC error
// body keeping the request id. Non-capped methods keep working while the cap
// is saturated, and released slots admit new calls.
TEST_F(CallCapTest, MaxConcurrentCallsCapsToolsCall) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    const int callers = 6;
    struct reply {
        int status = 0;
        std::string body;
        std::string retry_after;
    };
    std::vector<reply> replies(callers);
    std::atomic<int> done{0};
    std::vector<std::thread> threads;

    for (int i = 0; i < callers; i++) {
        threads.emplace_back([this, i, sid, &replies, &done] {
            // One client per thread: httplib clients are not safe for
            // concurrent use.
            httplib::Client cli("127.0.0.1", port_);
            cli.set_connection_timeout(2);
            cli.set_read_timeout(30);
            auto res = cli.Post("/mcp", session_headers(sid),
                                tools_call_request(100 + i, "slow").dump(),
                                "application/json");
            if (res) {
                replies[i].status = res->status;
                replies[i].body = res->body;
                replies[i].retry_after = res->get_header_value("Retry-After");
                done.fetch_add(1);
            }
        });
    }

    // Exactly cap calls start; the admission counter never overshoots.
    const auto start_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (started_.load() < 4 && std::chrono::steady_clock::now() < start_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(started_.load(), 4) << "exactly the cap should run at once";

    // The over-cap callers are refused quickly, without parking a worker.
    const auto refuse_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (done.load() < 2 && std::chrono::steady_clock::now() < refuse_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_GE(done.load(), 2) << "over-cap callers should be refused";
    EXPECT_EQ(done.load(), 2) << "only over-cap callers should be done";

    int refused = 0;
    for (int i = 0; i < callers; i++) {
        if (replies[i].status == 0) {
            continue; // admitted call still parked on the gate
        }
        refused++;
        EXPECT_EQ(replies[i].status, 503);
        EXPECT_EQ(replies[i].retry_after, "1");
        json body;
        ASSERT_NO_THROW(body = json::parse(replies[i].body))
            << "refusal body should be JSON: " << replies[i].body;
        EXPECT_EQ(body["error"]["code"], -32603);
        EXPECT_EQ(body["error"]["message"], "Server busy");
        EXPECT_EQ(body["id"], 100 + i) << "the refusal must keep the request id";
    }
    EXPECT_EQ(refused, 2);

    // Non-capped methods keep working while the cap is saturated.
    json list_req = {{"jsonrpc", "2.0"}, {"id", 2000}, {"method", "tools/list"}};
    auto list_res = cli_->Post("/mcp", session_headers(sid), list_req.dump(),
                               "application/json");
    ASSERT_TRUE(list_res);
    EXPECT_EQ(list_res->status, 200);

    json ping_req = {{"jsonrpc", "2.0"}, {"id", 2001}, {"method", "ping"}};
    auto ping_res = cli_->Post("/mcp", session_headers(sid), ping_req.dump(),
                               "application/json");
    ASSERT_TRUE(ping_res);
    EXPECT_EQ(ping_res->status, 200);

    // Release the gate: admitted calls complete and free their slots.
    open_gate();
    for (auto& t : threads) {
        t.join();
    }
    EXPECT_EQ(done.load(), callers) << "every caller should finish";

    // Slots were released: a new call is admitted immediately (the gate is
    // open, so its handler returns at once).
    auto fresh = cli_->Post("/mcp", session_headers(sid),
                            tools_call_request(3000, "slow").dump(),
                            "application/json");
    ASSERT_TRUE(fresh);
    EXPECT_EQ(fresh->status, 200);
}

// A tool that throws must not leak its slot: with the cap at 1, the second
// call is admitted even though the first one threw. A tool exception is caught
// by the tools/call handler and returned as a CallToolResult with isError set
// (SEP-1303), so process_request returns normally and the slot guard releases
// on the ordinary path. (Invariant test: it cannot go red without the cap
// existing, so it guards the guard.)
TEST_F(ThrowingCallSlotTest, ThrowingHandlerFreesCallSlot) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    auto first = cli_->Post("/mcp", session_headers(sid),
                            tools_call_request(1, "thrower").dump(),
                            "application/json");
    ASSERT_TRUE(first);
    EXPECT_EQ(first->status, 200);
    json first_body;
    ASSERT_NO_THROW(first_body = json::parse(first->body));
    // The throw became an isError result, which proves the tool ran and threw
    // -- and that the call still completed normally, releasing its slot.
    ASSERT_TRUE(first_body.contains("result")) << first_body.dump();
    EXPECT_EQ(first_body["result"]["isError"], true);

    auto second = cli_->Post("/mcp", session_headers(sid),
                             tools_call_request(2, "thrower").dump(),
                             "application/json");
    ASSERT_TRUE(second) << "the slot from the throwing call must be released";
    EXPECT_EQ(second->status, 200);
    json second_body;
    ASSERT_NO_THROW(second_body = json::parse(second->body));
    EXPECT_TRUE(second_body.contains("result")) << second_body.dump();
    EXPECT_EQ(second_body["result"]["isError"], false);
}

// ===========================================================================
// A short write timeout must not cut healthy SSE streams
// ===========================================================================

#ifndef _WIN32
// Counts "event: message" frame starts in a byte stream. A marker split
// across two reads is only counted once the next read completes it, so
// calling this on the whole accumulated buffer is always correct.
static size_t count_event_frames(const std::string& buf) {
    static const std::string marker = "event: message";
    size_t count = 0;
    for (size_t pos = buf.find(marker); pos != std::string::npos;
         pos = buf.find(marker, pos + marker.size())) {
        ++count;
    }
    return count;
}

// Minimal raw HTTP/1.1 client for the stream tests: connects, sends one
// request, reads the status line and headers, and leaves body control to
// the caller (which may deliberately never read — that is the stalled
// reader below).
class raw_stream {
public:
    raw_stream() = default;
    ~raw_stream() { reset(); }
    raw_stream(const raw_stream&) = delete;
    raw_stream& operator=(const raw_stream&) = delete;

    bool open(int port, const std::string& request, long rcvbuf = 0) {
        reset();
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd_ < 0) {
            fail("socket: " + std::string(std::strerror(errno)));
            return false;
        }
        if (rcvbuf > 0) {
            // Small receive buffer: the advertised window stays small, so
            // a peer that never reads fills the path quickly.
            ::setsockopt(fd_, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf));
        }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(static_cast<uint16_t>(port));
        ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
        if (::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
            fail("connect: " + std::string(std::strerror(errno)));
            return false;
        }
        if (::send(fd_, request.data(), request.size(), MSG_NOSIGNAL) < 0) {
            fail("send: " + std::string(std::strerror(errno)));
            return false;
        }
        // 250 ms recv timeout: the readers below poll instead of blocking.
        timeval tv{0, 250000};
        ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

        std::string buf;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        size_t pos = std::string::npos;
        while ((pos = buf.find("\r\n\r\n")) == std::string::npos) {
            if (std::chrono::steady_clock::now() > deadline) {
                fail("headers: deadline");
                return false;
            }
            char tmp[4096];
            ssize_t n = ::recv(fd_, tmp, sizeof(tmp), 0);
            if (n < 0) {
                fail("headers: recv: " + std::string(std::strerror(errno)));
                return false;
            }
            if (n == 0) {
                fail("headers: EOF before headers");
                return false;
            }
            buf.append(tmp, static_cast<size_t>(n));
        }
        if (buf.compare(0, 10, "HTTP/1.1 2") != 0 && buf.compare(0, 8, "HTTP/1.0") != 0) {
            const size_t eol = buf.find("\r\n");
            fail("status line: " +
                 buf.substr(0, eol == std::string::npos ? buf.size() : eol));
            return false;
        }
        status_ = std::atoi(buf.substr(9, 3).c_str());
        leftover_ = buf.substr(pos + 4); // body bytes that arrived with headers
        return true;
    }

    std::string fail_reason() const { return fail_; }

    void reset() {
        if (fd_ >= 0) {
            ::close(fd_);
            fd_ = -1;
        }
    }

    int fd() const { return fd_; }
    int status() const { return status_; }
    std::string& leftover() { return leftover_; }

    // Drain helper for the stalled-reader test: is the kernel sitting on
    // unread bytes the server wrote?
    bool has_pending_data() const {
        char tmp[16];
        return ::recv(fd_, tmp, sizeof(tmp), MSG_DONTWAIT) > 0;
    }

private:
    void fail(const std::string& reason) { fail_ = reason; }
    int fd_ = -1;
    int status_ = 0;
    std::string leftover_;
    std::string fail_;
};

// Background reader for a raw_stream: counts "event: message" frames as
// they arrive. Stops when requested and the socket has been quiet for a
// moment, on EOF, or at the deadline -- whichever comes first. Every wait
// is bounded: a stalled server shows up as a low frame count, never as a
// hang.
class frame_reader {
public:
    frame_reader(raw_stream& stream, std::chrono::milliseconds overall_deadline)
        : stream_(stream) {
        deadline_ = std::chrono::steady_clock::now() + overall_deadline;
        thread_ = std::thread([this] { run(); });
    }
    ~frame_reader() { join(); }
    frame_reader(const frame_reader&) = delete;
    frame_reader& operator=(const frame_reader&) = delete;

    void request_stop() { stop_.store(true, std::memory_order_release); }
    void join() {
        stop_.store(true, std::memory_order_release);
        if (thread_.joinable()) thread_.join();
    }
    int frames() const { return frames_.load(std::memory_order_acquire); }
    bool eof() const { return eof_.load(std::memory_order_acquire); }

private:
    void run() {
        static const std::string marker = "event: message";
        std::string buf = stream_.leftover();
        size_t scan = 0;
        auto last_data = std::chrono::steady_clock::now();
        while (std::chrono::steady_clock::now() < deadline_) {
            if (stop_.load(std::memory_order_acquire) &&
                std::chrono::steady_clock::now() - last_data >
                    std::chrono::milliseconds(400)) {
                break; // stopped and the socket went quiet
            }
            char tmp[8192];
            ssize_t n = ::recv(stream_.fd(), tmp, sizeof(tmp), 0);
            if (n > 0) {
                buf.append(tmp, static_cast<size_t>(n));
                // Markers cannot overlap "event: message", so scanning
                // forward from the last one is exact even when a marker
                // straddles two reads.
                size_t pos = buf.find(marker, scan);
                while (pos != std::string::npos) {
                    frames_.fetch_add(1, std::memory_order_release);
                    scan = pos + marker.size();
                    pos = buf.find(marker, scan);
                }
                last_data = std::chrono::steady_clock::now();
            } else if (n == 0) {
                eof_.store(true, std::memory_order_release);
                break;
            }
            // n < 0: SO_RCVTIMEO expired; re-check the loop conditions.
        }
    }

    raw_stream& stream_;
    std::chrono::steady_clock::time_point deadline_;
    std::thread thread_;
    std::atomic<bool> stop_{false};
    std::atomic<bool> eof_{false};
    std::atomic<int> frames_{0};
};

class ShortWriteTimeoutTest : public ::testing::Test {
protected:
    void SetUp() override {
        port_ = next_hygiene_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port_;
        conf.enable_legacy_sse_transport = true;
        conf.max_sessions = 10;
        // Well below the span of the sends below. The write timeout only
        // bites when the peer stops reading AND the send buffer is full;
        // a client that reads must keep its stream regardless of the
        // value, keepalives or no keepalives.
        conf.write_timeout_sec = 2;

        srv_ = std::make_unique<server>(conf);
        srv_->start(false);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        cli_ = std::make_unique<httplib::Client>("127.0.0.1", port_);
        cli_->set_connection_timeout(2);
        cli_->set_read_timeout(5);
    }

    void TearDown() override {
        cli_.reset();
        if (srv_) srv_->stop();
        srv_.reset();
    }

    int port_ = 0;
    std::unique_ptr<server> srv_;
    std::unique_ptr<httplib::Client> cli_;
};

// Six events sent ~700 ms apart span well over twice write_timeout_sec.
// The stream must survive and deliver: the write timeout governs stalled
// peers, not idle-but-healthy ones.
TEST_F(ShortWriteTimeoutTest, StreamSurvivesShortWriteTimeout) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty());

    raw_stream stream;
    ASSERT_TRUE(stream.open(port_, stream_request(port_, sid))) << stream.fail_reason();
    ASSERT_EQ(stream.status(), 200);

    std::atomic<bool> sender_done{false};
    std::atomic<bool> eof{false};
    std::atomic<int> frames{0};

    auto reader = std::thread([&] {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(8);
        std::string buf = stream.leftover();
        auto last_data = std::chrono::steady_clock::now();
        while (std::chrono::steady_clock::now() < deadline) {
            if (sender_done.load(std::memory_order_acquire) &&
                std::chrono::steady_clock::now() - last_data >
                    std::chrono::milliseconds(400)) {
                break; // sender finished and the socket went quiet
            }
            char tmp[8192];
            ssize_t n = ::recv(stream.fd(), tmp, sizeof(tmp), 0);
            if (n > 0) {
                buf.append(tmp, static_cast<size_t>(n));
                last_data = std::chrono::steady_clock::now();
            } else if (n == 0) {
                eof.store(true);
                break;
            }
            // n < 0: SO_RCVTIMEO expired; re-check the loop conditions.
        }
        frames.store(static_cast<int>(count_event_frames(buf)));
    });

    for (int i = 0; i < 6; ++i) {
        srv_->send_log(sid, "error", "hygiene", {{"seq", i}});
        std::this_thread::sleep_for(std::chrono::milliseconds(700));
    }
    sender_done.store(true, std::memory_order_release);
    reader.join(); // bounded: the reader exits by its own deadline at worst

    EXPECT_FALSE(eof.load()) << "server closed the stream under a reading client";
    EXPECT_GE(frames.load(), 4)
        << "stream must survive write_timeout_sec=2 while the client reads";
}

// ===========================================================================
// A stalled reader must not stall other sessions
// ===========================================================================

// Session A opens a stream with a tiny receive buffer and then never reads
// the body: its server-side writer fills the path and blocks. Session B
// reads continuously and must keep receiving broadcasts batch by batch --
// one wedged session may not serialize the others.
//
// On the pre-fix tree this test is expected to PASS: event writes already
// happen outside the dispatcher mutex there, and the is_writable probe
// bounds a stalled peer within the write timeout. It becomes the regression
// guard for the keepalive-outside-mutex change and for hosts that raise
// write_timeout_sec: with a large write timeout, an in-lock keepalive write
// would hold the dispatcher mutex for minutes and stall every broadcast
// that passes through that session.
TEST_F(WorkerHygieneTest, StalledReaderDoesNotBlockOtherSessions) {
    auto sid_a = init_session(*cli_, port_);
    auto sid_b = init_session(*cli_, port_);
    ASSERT_FALSE(sid_a.empty());
    ASSERT_FALSE(sid_b.empty());

    // B: the healthy stream, read continuously.
    raw_stream b_stream;
    ASSERT_TRUE(b_stream.open(port_, stream_request(port_, sid_b)))
        << b_stream.fail_reason();
    ASSERT_EQ(b_stream.status(), 200);
    frame_reader b(b_stream, std::chrono::seconds(60));

    // A: small receive buffer keeps the advertised window small, so A's
    // server-side writer stalls within the first events. A reads the
    // headers and then nothing else, ever.
    raw_stream a_stream;
    ASSERT_TRUE(a_stream.open(port_, stream_request(port_, sid_a), 4096))
        << a_stream.fail_reason();
    ASSERT_EQ(a_stream.status(), 200);

    // Flood both sessions: 4 batches of 50 broadcasts of ~16KB (~3.2MB
    // total), far beyond what either socket path can absorb. B must keep
    // up batch by batch; A cannot drain at all.
    const int batches = 4;
    const int per_batch = 50;
    int expected = 0;
    for (int batch = 0; batch < batches; ++batch) {
        json data = {{"batch", batch}, {"pad", std::string(16 * 1024, 'x')}};
        for (int i = 0; i < per_batch; ++i) {
            data["seq"] = i;
            srv_->broadcast_log("error", "flood", data);
        }
        expected += per_batch;
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (b.frames() < expected && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        ASSERT_GE(b.frames(), expected)
            << "session B stalled behind session A at batch " << batch;
    }

    // A is provably not keeping up: its dispatcher queue still holds
    // events its stream never consumed, and its socket sits on unread
    // bytes the server wrote. Without both, the stall is not real and the
    // test would pass vacuously.
    EXPECT_GT(server_test_access::queued_events(*srv_, sid_a), 0u)
        << "session A drained its queue; the stall was not real";
    EXPECT_TRUE(a_stream.has_pending_data())
        << "session A had no pending data; the stall was not observable";

    // Teardown order matters: close A's socket first. Linux sends an RST
    // on close while unread data remains, waking the server's blocked
    // write; the bounded waits below must not depend on it -- the write
    // timeout wakes it anyway.
    a_stream.reset();

    // DELETE A: the session and its dispatcher must close.
    httplib::Headers del_headers;
    del_headers.emplace("Mcp-Session-Id", sid_a);
    auto del = cli_->Delete("/mcp", del_headers);
    ASSERT_TRUE(del);
    EXPECT_EQ(del->status, 200);

    bool a_closed = false;
    const auto closed_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < closed_deadline) {
        try {
            auto disp = server_test_access::dispatcher(*srv_, sid_a);
            a_closed = !disp || disp->is_closed();
        } catch (const std::out_of_range&) {
            a_closed = true; // session removed entirely: closed enough
        }
        if (a_closed) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_TRUE(a_closed) << "session A's dispatcher did not close within 10s";

    // B is unaffected: a direct send_log still arrives afterwards.
    const int before = b.frames();
    srv_->send_log(sid_b, "error", "hygiene", {{"after", "delete-a"}});
    const auto arrive_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (b.frames() <= before && std::chrono::steady_clock::now() < arrive_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_GT(b.frames(), before)
        << "session B stopped receiving after A's teardown";
    EXPECT_FALSE(b.eof()) << "session B's stream ended unexpectedly";

    b.request_stop();
    b.join();
    EXPECT_GE(b.frames(), batches * per_batch);
}
#endif // ifndef _WIN32

} // namespace