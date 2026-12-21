/**
 * @file mcp_streamed_post_test.cpp
 * @brief Streamed POST replies: a POST whose params._meta carries a
 *        progressToken gets a text/event-stream reply that carries the
 *        request's notifications and its final response, instead of
 *        inline application/json.
 *
 * The raw-socket tests are POSIX-only, guarded like mcp_worker_hygiene_test.cpp.
 * Every wait in this file is bounded by a deadline: a test may fail or
 * hang its own assertions, but it must never hang the suite.
 */

#include <gtest/gtest.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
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

// Distinct from the ranges owned by mcp_test.cpp (9100+),
// mcp_lifecycle_test.cpp (9500+/9600+) and mcp_worker_hygiene_test.cpp
// (9700+): those counters are file-local, so each suite needs its own
// range or two tests can share a port.
int next_streamed_port() {
    static int port = 9800;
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
            {"clientInfo", {{"name", "StreamedPostClient"}, {"version", "1.0.0"}}},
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

// A tools/call request carrying params._meta.progressToken: the trigger
// for a streamed reply.
json streamed_call_request(int id, const std::string& tool_name,
                           const std::string& token) {
    return {{"jsonrpc", "2.0"}, {"id", id}, {"method", "tools/call"},
            {"params", {{"name", tool_name},
                        {"arguments", json::object()},
                        {"_meta", {{"progressToken", token}}}}}};
}

// Counts "event: message" frame starts in a byte stream. A marker split
// across two reads is only counted once the next read completes it, so
// calling this on the whole accumulated buffer is always correct.
size_t count_event_frames(const std::string& buf) {
    static const std::string marker = "event: message";
    size_t count = 0;
    for (size_t pos = buf.find(marker); pos != std::string::npos;
         pos = buf.find(marker, pos + marker.size())) {
        ++count;
    }
    return count;
}

// Parses the JSON-RPC messages carried by SSE "data:" lines in a byte
// buffer. Works on decoded bodies (httplib client responses) and on raw
// chunked streams alike: the hex chunk-size lines between chunks simply
// never parse as JSON and are skipped. wire() escapes newlines inside
// strings, so a payload always ends at the next CRLF.
std::vector<json> parse_sse_frames(const std::string& buf) {
    std::vector<json> frames;
    size_t pos = 0;
    while (true) {
        const size_t data = buf.find("data: ", pos);
        if (data == std::string::npos) break;
        const size_t start = data + 6;
        const size_t end = buf.find("\r\n", start);
        if (end == std::string::npos) break;
        json parsed;
        try {
            parsed = json::parse(buf.substr(start, end - start));
        } catch (const json::exception&) {
            // Chunk framing or a partial line: not a payload, skip it.
            pos = end + 2;
            continue;
        }
        frames.push_back(std::move(parsed));
        pos = end + 2;
    }
    return frames;
}

#ifndef _WIN32
// Minimal raw HTTP/1.1 client for the stream tests: connects, sends one
// request, reads the status line and headers, and leaves body control to
// the caller. Same shape as the one in mcp_worker_hygiene_test.cpp.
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
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    // SO_RCVTIMEO expired: the server may take its time with
                    // the reply (an inline handler runs before any byte is
                    // written). The deadline above caps the wait.
                    continue;
                }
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

private:
    void fail(const std::string& reason) { fail_ = reason; }
    int fd_ = -1;
    int status_ = 0;
    std::string leftover_;
    std::string fail_;
};

// The GET that opens a Streamable HTTP SSE stream for a session, as raw
// HTTP/1.1 bytes.
std::string stream_request(int port, const std::string& session_id) {
    return "GET /mcp HTTP/1.1\r\n"
           "Host: 127.0.0.1:" + std::to_string(port) + "\r\n"
           "Mcp-Session-Id: " + session_id + "\r\n"
           "Accept: text/event-stream\r\n"
           "\r\n";
}

// A tools/call request as raw HTTP/1.1 POST bytes.
std::string post_request(int port, const std::string& session_id,
                         const std::string& body) {
    return "POST /mcp HTTP/1.1\r\n"
           "Host: 127.0.0.1:" + std::to_string(port) + "\r\n"
           "Content-Type: application/json\r\n"
           "Accept: application/json, text/event-stream\r\n"
           "Mcp-Session-Id: " + session_id + "\r\n"
           "Content-Length: " + std::to_string(body.size()) + "\r\n"
           "\r\n" + body;
}

// Reads until `done` holds on the accumulated buffer, an overall deadline
// passes, or the socket hits EOF. Every wait is bounded: SO_RCVTIMEO keeps
// each recv short, and the deadline caps the whole drain.
std::string drain_until(raw_stream& stream,
                        std::chrono::milliseconds overall,
                        const std::function<bool(const std::string&)>& done) {
    std::string buf = stream.leftover();
    const auto deadline = std::chrono::steady_clock::now() + overall;
    while (std::chrono::steady_clock::now() < deadline && !done(buf)) {
        char tmp[8192];
        ssize_t n = ::recv(stream.fd(), tmp, sizeof(tmp), 0);
        if (n > 0) {
            buf.append(tmp, static_cast<size_t>(n));
        } else if (n == 0) {
            break; // EOF: the stream ended
        }
        // n < 0: SO_RCVTIMEO expired; re-check the loop conditions.
    }
    return buf;
}

// Waits until at least one SSE event frame arrived: proof the handler is
// running (it sent the event) and, for streamed calls, that its route is
// registered (registration precedes dispatch).
bool wait_for_event_frame(raw_stream& stream, std::chrono::milliseconds overall) {
    const std::string buf = drain_until(
        stream, overall,
        [](const std::string& b) { return count_event_frames(b) > 0; });
    return count_event_frames(buf) > 0;
}

// Waits until the GET stream's initial SSE comment arrived, proving the
// stream is established before the request under test runs.
bool wait_for_stream_ready(raw_stream& stream, std::chrono::milliseconds overall) {
    const std::string buf = drain_until(
        stream, overall,
        [](const std::string& b) { return b.find(":\n\n") != std::string::npos; });
    return buf.find(":\n\n") != std::string::npos;
}
#endif // _WIN32

// Base fixture: a server with a tunable call cap plus the tools every test
// below needs. Gate semantics mirror mcp_worker_hygiene_test.cpp: a handler
// parks on the gate until released, with a hard deadline so a forgotten
// release can never hang the suite.
class StreamedPostTestBase : public ::testing::Test {
protected:
    void SetUpStreamed(unsigned int cap, size_t workers, bool require_accept = true) {
        port_ = next_streamed_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port_;
        conf.name = "StreamedPostServer";
        conf.version = "1.0.0";
        conf.max_sessions = 10;
        conf.max_concurrent_calls = cap;
        conf.http_thread_pool_size = workers;
        conf.require_accept_header = require_accept;

        srv_ = std::make_unique<server>(conf);

        // Three progress updates, then a result.
        auto threeticks = tool_builder("threeticks")
                              .with_description("Sends three progress updates")
                              .build();
        srv_->register_tool(threeticks, [this](const json&, const request_context& ctx) -> json {
            const json token = ctx.meta.value("progressToken", json());
            for (int i = 1; i <= 3; i++) {
                srv_->send_progress(ctx, token, i, 3, "tick");
            }
            return json::array({{{"type", "text"}, {"text", "done"}}});
        });

        // One progress update, then parks on the gate.
        auto gated = tool_builder("gated").with_description("Gated call").build();
        srv_->register_tool(gated, [this](const json&, const request_context& ctx) -> json {
            srv_->send_progress(ctx, ctx.meta.value("progressToken", json()), 1, 1, "started");
            gated_started_.fetch_add(1);
            wait_for_gate();
            return json::array({{{"type", "text"}, {"text", "done"}}});
        });

        // Context log and session log, then a result.
        auto logger = tool_builder("logger").with_description("Logs on both paths").build();
        srv_->register_tool(logger, [this](const json&, const request_context& ctx) -> json {
            srv_->send_log(ctx, "info", "ctxlog", json{{"why", "ctx"}});
            srv_->send_log(ctx.session_id, "info", "sessionlog", json{{"why", "session"}});
            return json::array({{{"type", "text"}, {"text", "done"}}});
        });

        // One progress update, then waits (bounded) for cancellation,
        // flagging it the moment it is observed.
        auto cancel_waiter = tool_builder("cancel-waiter")
                                 .with_description("Waits for cancellation")
                                 .build();
        srv_->register_tool(cancel_waiter,
                            [this](const json&, const request_context& ctx) -> json {
            srv_->send_progress(ctx, ctx.meta.value("progressToken", json()), 1, 1, "started");
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(10);
            while (!srv_->is_cancelled(ctx) &&
                   std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
            if (srv_->is_cancelled(ctx)) {
                handler_cancelled_.store(true);
            }
            return json::array({{{"type", "text"}, {"text", "done"}}});
        });

        // Floods the request's queue: 300 progress updates against a
        // 256-event bound. Only progress over the bound may drop; the
        // final response must survive.
        auto flooder = tool_builder("flooder")
                           .with_description("Floods progress events")
                           .build();
        srv_->register_tool(flooder, [this](const json&, const request_context& ctx) -> json {
            const json token = ctx.meta.value("progressToken", json());
            for (int i = 0; i < 300; i++) {
                srv_->send_progress(ctx, token, i, 300, "flood");
            }
            return json::array({{{"type", "text"}, {"text", "done"}}});
        });

        srv_->start(false);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        cli_ = std::make_unique<httplib::Client>("127.0.0.1", port_);
        cli_->set_connection_timeout(2);
        cli_->set_read_timeout(10);
    }

    void TearDown() override {
        open_gate();
        cli_.reset();
        if (srv_) srv_->stop();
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
    std::atomic<int> gated_started_{0};
    std::atomic<bool> handler_cancelled_{false};
    std::mutex gate_mu_;
    std::condition_variable gate_cv_;
    bool gate_open_ = false;
};

class StreamedPostTest : public StreamedPostTestBase {
protected:
    void SetUp() override { SetUpStreamed(32, 64); }
};

class StreamedCapTest : public StreamedPostTestBase {
protected:
    void SetUp() override { SetUpStreamed(1, 4); }
};

// The Accept gate turned off: clients that send only Accept:
// application/json must still get inline JSON even for a progressToken
// request — a server may answer a POST with SSE only if the client accepts it.
class StreamedNoAcceptGateTest : public StreamedPostTestBase {
protected:
    void SetUp() override { SetUpStreamed(32, 64, false); }
};

#ifndef _WIN32
// ===========================================================================
// (a) The streamed reply itself
// ===========================================================================

// A tool that sends three progress updates then returns: the POST reply is
// text/event-stream, the three progress notifications arrive in order, then
// the result, then the stream ends — and nothing for this request shows up
// on the session's GET stream.
TEST_F(StreamedPostTest, StreamedReplyCarriesProgressThenResult) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    // The session's GET stream is open for the whole exchange.
    raw_stream get_stream;
    ASSERT_TRUE(get_stream.open(port_, stream_request(port_, sid)))
        << get_stream.fail_reason();
    ASSERT_TRUE(wait_for_stream_ready(get_stream, std::chrono::seconds(5)));

    auto res = cli_->Post("/mcp", session_headers(sid),
                          streamed_call_request(1, "threeticks", "tok-a").dump(),
                          "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_EQ(res->get_header_value("Content-Type"), "text/event-stream");
    EXPECT_EQ(res->get_header_value("Cache-Control"), "no-cache");
    EXPECT_EQ(res->get_header_value("X-Accel-Buffering"), "no");

    // Post() returned: the chunked stream ended (terminator received).
    const auto frames = parse_sse_frames(res->body);
    ASSERT_EQ(frames.size(), 4u) << "three progress events plus the result";
    for (int i = 0; i < 3; i++) {
        EXPECT_EQ(frames[i]["method"], "notifications/progress");
        EXPECT_EQ(frames[i]["params"]["progressToken"], "tok-a");
        EXPECT_EQ(frames[i]["params"]["progress"], i + 1);
        EXPECT_EQ(frames[i]["params"]["total"], 3);
    }
    EXPECT_EQ(frames[3]["id"], 1);
    EXPECT_TRUE(frames[3].contains("result"));

    // Nothing for this request on the GET stream: give it a bounded quiet
    // window and assert no event frames arrived.
    const std::string quiet = drain_until(
        get_stream, std::chrono::milliseconds(400),
        [](const std::string&) { return false; }); // runs the full window
    EXPECT_EQ(count_event_frames(quiet), 0u)
        << "a streamed request's notifications must not ride the GET stream";
}

// ===========================================================================
// (b) No token: unchanged behaviour
// ===========================================================================

// The same tool without a progress token: application/json reply, and the
// progress goes where it goes today — the session's GET stream.
TEST_F(StreamedPostTest, WithoutTokenStaysInlineJson) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    raw_stream get_stream;
    ASSERT_TRUE(get_stream.open(port_, stream_request(port_, sid)))
        << get_stream.fail_reason();
    ASSERT_TRUE(wait_for_stream_ready(get_stream, std::chrono::seconds(5)));

    json req = {{"jsonrpc", "2.0"}, {"id", 7}, {"method", "tools/call"},
                {"params", {{"name", "threeticks"}, {"arguments", json::object()}}}};
    auto res = cli_->Post("/mcp", session_headers(sid), req.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_NE(res->get_header_value("Content-Type").find("application/json"),
              std::string::npos);
    json body;
    ASSERT_NO_THROW(body = json::parse(res->body)) << res->body;
    EXPECT_EQ(body["id"], 7);
    EXPECT_TRUE(body.contains("result"));

    // The three progress updates ride the GET stream instead.
    const std::string buf = drain_until(
        get_stream, std::chrono::seconds(5),
        [](const std::string& b) { return count_event_frames(b) >= 3; });
    EXPECT_EQ(count_event_frames(buf), 3u);
    const auto frames = parse_sse_frames(buf);
    ASSERT_GE(frames.size(), 3u);
    for (int i = 0; i < 3; i++) {
        EXPECT_EQ(frames[i]["method"], "notifications/progress");
    }
}

// ===========================================================================
// (b2) Accept gate off: JSON-only clients keep inline JSON
// ===========================================================================

// With require_accept_header turned off, a client that accepts only
// application/json keeps getting inline JSON even for a progressToken
// request: a server may answer a POST with SSE only if the client accepts
// it. The progress goes to the GET stream as today.
TEST_F(StreamedNoAcceptGateTest, JsonOnlyAcceptStaysInline) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    raw_stream get_stream;
    ASSERT_TRUE(get_stream.open(port_, stream_request(port_, sid)))
        << get_stream.fail_reason();
    ASSERT_TRUE(wait_for_stream_ready(get_stream, std::chrono::seconds(5)));

    // The same trigger body, but the Accept header offers only
    // application/json.
    httplib::Headers headers;
    headers.emplace("Content-Type", "application/json");
    headers.emplace("Accept", "application/json");
    headers.emplace("Mcp-Session-Id", sid);
    auto res = cli_->Post("/mcp", headers,
                          streamed_call_request(61, "threeticks", "tok-json").dump(),
                          "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_NE(res->get_header_value("Content-Type").find("application/json"),
              std::string::npos);
    json body;
    ASSERT_NO_THROW(body = json::parse(res->body)) << res->body;
    EXPECT_EQ(body["id"], 61);
    EXPECT_TRUE(body.contains("result"));

    // The three progress updates ride the GET stream instead.
    const std::string buf = drain_until(
        get_stream, std::chrono::seconds(5),
        [](const std::string& b) { return count_event_frames(b) >= 3; });
    EXPECT_EQ(count_event_frames(buf), 3u);
}

// ===========================================================================
// (c) Log routing
// ===========================================================================

// send_log(ctx) inside a streamed call arrives on the POST stream;
// send_log(session_id, ...) arrives on the GET stream.
TEST_F(StreamedPostTest, LogRoutingFollowsTheCaller) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    // The session's default log level ("warning") would filter both logs
    // out, so raise it first.
    json set_level = {{"jsonrpc", "2.0"}, {"id", 90}, {"method", "logging/setLevel"},
                      {"params", {{"level", "info"}}}};
    auto lvl_res = cli_->Post("/mcp", session_headers(sid), set_level.dump(),
                              "application/json");
    ASSERT_TRUE(lvl_res);
    ASSERT_EQ(lvl_res->status, 200);

    raw_stream get_stream;
    ASSERT_TRUE(get_stream.open(port_, stream_request(port_, sid)))
        << get_stream.fail_reason();
    ASSERT_TRUE(wait_for_stream_ready(get_stream, std::chrono::seconds(5)));

    auto res = cli_->Post("/mcp", session_headers(sid),
                          streamed_call_request(11, "logger", "tok-log").dump(),
                          "application/json");
    ASSERT_TRUE(res);
    ASSERT_EQ(res->status, 200);

    // The context log rides the POST stream, ahead of the final result.
    const auto frames = parse_sse_frames(res->body);
    ASSERT_GE(frames.size(), 2u);
    EXPECT_EQ(frames[0]["method"], "notifications/message");
    EXPECT_EQ(frames[0]["params"]["logger"], "ctxlog");
    EXPECT_EQ(frames[1]["id"], 11);
    EXPECT_TRUE(frames[1].contains("result"));

    // The session-id log rides the GET stream.
    const std::string buf = drain_until(
        get_stream, std::chrono::seconds(5),
        [](const std::string& b) { return b.find("sessionlog") != std::string::npos; });
    EXPECT_NE(buf.find("sessionlog"), std::string::npos);
}

// ===========================================================================
// (e) Cap refuses a second streamed call before any stream byte
// ===========================================================================

// At cap 1, a second streamed call while the first runs gets the plain 503
// body: no stream started for it.
TEST_F(StreamedCapTest, CapRefusesSecondStreamedCall) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    // First streamed call: the gated tool sends one progress event (proof
    // the handler runs and holds the slot) and then parks.
    raw_stream first;
    ASSERT_TRUE(first.open(
        port_, post_request(port_, sid,
                            streamed_call_request(21, "gated", "tok-cap1").dump())))
        << first.fail_reason();
    ASSERT_TRUE(wait_for_event_frame(first, std::chrono::seconds(5)))
        << "the streamed reply must start before the gate opens";
    EXPECT_EQ(server_test_access::active_call_slots(*srv_), 1u);

    // Second streamed call, different token: refused with the plain cap
    // body — no stream started.
    auto res2 = cli_->Post("/mcp", session_headers(sid),
                           streamed_call_request(22, "gated", "tok-cap2").dump(),
                           "application/json");
    ASSERT_TRUE(res2);
    EXPECT_EQ(res2->status, 503);
    EXPECT_EQ(res2->get_header_value("Retry-After"), "1");
    EXPECT_NE(res2->get_header_value("Content-Type").find("application/json"),
              std::string::npos);
    json body;
    ASSERT_NO_THROW(body = json::parse(res2->body)) << res2->body;
    EXPECT_EQ(body["error"]["code"], -32603);
    EXPECT_EQ(body["error"]["message"], "Server busy");
    EXPECT_EQ(body["id"], 22);

    // Release the gate: the first call completes on its own stream.
    open_gate();
    const std::string buf = drain_until(
        first, std::chrono::seconds(5),
        [](const std::string& b) { return b.find("\"id\":21") != std::string::npos; });
    EXPECT_NE(buf.find("\"id\":21"), std::string::npos)
        << "the first call's result must arrive on its own stream";

    // The slot is given back once the task is done.
    const auto slot_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (server_test_access::active_call_slots(*srv_) != 0 &&
           std::chrono::steady_clock::now() < slot_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_EQ(server_test_access::active_call_slots(*srv_), 0u);
}

// ===========================================================================
// (d) Disconnect cancels
// ===========================================================================

// A client that closes the stream mid-call cancels the request: the handler
// observes is_cancelled() within a deadline, the slot is freed, and a new
// streamed call is admitted at cap 1.
TEST_F(StreamedCapTest, DisconnectCancelsRequestAndFreesSlot) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    // The cancel-waiter sends one progress event (proof the handler runs
    // and holds the slot), then polls is_cancelled() until its deadline.
    raw_stream post;
    ASSERT_TRUE(post.open(
        port_, post_request(port_, sid,
                            streamed_call_request(71, "cancel-waiter", "tok-disc").dump())))
        << post.fail_reason();
    ASSERT_TRUE(wait_for_event_frame(post, std::chrono::seconds(5)))
        << "the streamed reply must start";
    EXPECT_EQ(server_test_access::active_call_slots(*srv_), 1u);

    // The client goes away: closing the socket is a disconnect as far as
    // the provider is concerned.
    post.reset();

    // The handler must observe the cancellation within a deadline.
    const auto cancel_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!handler_cancelled_.load() &&
           std::chrono::steady_clock::now() < cancel_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_TRUE(handler_cancelled_.load())
        << "a disconnect must cancel the running handler";

    // The slot is freed once the handler returns.
    const auto slot_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (server_test_access::active_call_slots(*srv_) != 0 &&
           std::chrono::steady_clock::now() < slot_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_EQ(server_test_access::active_call_slots(*srv_), 0u);

    // And a new streamed call is admitted at cap 1.
    raw_stream second;
    ASSERT_TRUE(second.open(
        port_, post_request(port_, sid,
                            streamed_call_request(72, "gated", "tok-disc2").dump())))
        << "a freed slot must admit a new streamed call";
    ASSERT_TRUE(wait_for_event_frame(second, std::chrono::seconds(5)))
        << "the new streamed call must start";
    open_gate();
}

// ===========================================================================
// (f) stop() during a streamed call
// ===========================================================================

// stop() during a streamed call returns within a deadline and the handler
// sees is_cancelled().
TEST_F(StreamedPostTest, StopEndsStreamAndCancelsHandler) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    raw_stream post;
    ASSERT_TRUE(post.open(
        port_, post_request(port_, sid,
                            streamed_call_request(31, "cancel-waiter", "tok-stop").dump())))
        << post.fail_reason();

    // The first progress frame proves the call was admitted and the handler
    // is running: stop() can no longer refuse it, so the cancellation check
    // below is deterministic rather than a race against admission.
    ASSERT_TRUE(wait_for_event_frame(post, std::chrono::seconds(5)))
        << "the streamed reply must start";

    // Stop while the call is in flight.
    auto stopper = std::async(std::launch::async, [this] { srv_->stop(); });

    // The handler must observe the cancellation.
    const auto cancel_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!handler_cancelled_.load() &&
           std::chrono::steady_clock::now() < cancel_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_TRUE(handler_cancelled_.load())
        << "a running handler must see is_cancelled() during stop()";

    // And stop() itself must return: nothing waits forever on a queue that
    // will never be fed.
    EXPECT_EQ(stopper.wait_for(std::chrono::seconds(5)), std::future_status::ready)
        << "stop() must return during a streamed call";
}

// ===========================================================================
// The final response survives a flooded queue
// ===========================================================================

// A tool flooding 300 progress updates against a client that reads slowly:
// progress over the 256-event bound may drop, but the final response must
// still be delivered (it bypasses the bound).
TEST_F(StreamedPostTest, FloodedProgressStillDeliversFinalResult) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    // Small receive buffer plus a deliberate pause: the queue fills against
    // a near-full window while the flood runs.
    raw_stream post;
    ASSERT_TRUE(post.open(
        port_,
        post_request(port_, sid, streamed_call_request(41, "flooder", "tok-flood").dump()),
        2048))
        << post.fail_reason();
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    // Drain until the final result frame shows up, or the deadline hits.
    // wire() emits compact JSON, so the id appears as "id":41 without a
    // space after the colon.
    const std::string buf = drain_until(
        post, std::chrono::seconds(5),
        [](const std::string& b) { return b.find("\"id\":41") != std::string::npos; });
    const auto frames = parse_sse_frames(buf);
    bool saw_final = false;
    for (const auto& frame : frames) {
        if (frame.contains("id") && frame["id"] == 41 && frame.contains("result")) {
            saw_final = true;
        }
    }
    EXPECT_TRUE(saw_final)
        << "the final response must survive a flooded progress queue";
}

// ===========================================================================
// Duplicate progress tokens are refused
// ===========================================================================

// A second streamed request whose token is already routed for that session
// must not steal or share the route: refused before any stream byte with
// HTTP 400 + JSON-RPC -32602, keeping the id.
TEST_F(StreamedPostTest, DuplicateProgressTokenRefused) {
    auto sid = init_session(*cli_, port_);
    ASSERT_FALSE(sid.empty()) << "session setup failed";

    // First streamed call with token "dup-token": the gated tool sends one
    // progress event (proof the route is registered) and parks.
    raw_stream first;
    ASSERT_TRUE(first.open(
        port_,
        post_request(port_, sid, streamed_call_request(51, "gated", "dup-token").dump())))
        << first.fail_reason();
    ASSERT_TRUE(wait_for_event_frame(first, std::chrono::seconds(5)))
        << "the first streamed call must start";

    // Second streamed call, same token, different id: refused.
    auto res2 = cli_->Post("/mcp", session_headers(sid),
                           streamed_call_request(52, "gated", "dup-token").dump(),
                           "application/json");
    ASSERT_TRUE(res2);
    EXPECT_EQ(res2->status, 400);
    EXPECT_NE(res2->get_header_value("Content-Type").find("application/json"),
              std::string::npos);
    json body;
    ASSERT_NO_THROW(body = json::parse(res2->body)) << res2->body;
    EXPECT_EQ(body["error"]["code"], -32602);
    EXPECT_EQ(body["error"]["message"], "progressToken already in use");
    EXPECT_EQ(body["id"], 52);

    // The first call is untouched: release the gate, it completes.
    open_gate();
    const std::string buf = drain_until(
        first, std::chrono::seconds(5),
        [](const std::string& b) { return b.find("\"id\":51") != std::string::npos; });
    EXPECT_NE(buf.find("\"id\":51"), std::string::npos)
        << "the first call must complete after the gate opens";
}
#endif // _WIN32

} // namespace