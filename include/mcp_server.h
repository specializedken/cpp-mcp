/**
 * @file mcp_server.h
 * @brief MCP Server implementation
 *
 * This file implements the server-side functionality for the Model Context Protocol.
 * Supports both 2025-03-26 Streamable HTTP and 2024-11-05 HTTP+SSE transports.
 */

#ifndef MCP_SERVER_H
#define MCP_SERVER_H

#include "mcp_message.h"
#include "mcp_resource.h"
#include "mcp_tool.h"
#include "mcp_thread_pool.h"
#include "mcp_logger.h"
#include "mcp_request_state.h"

// Include the HTTP library
#include "httplib.h"

#include <algorithm>
#include <cstdint>
#include <string>
#include <map>
#include <set>
#include <unordered_map>
#include <vector>
#include <memory>
#include <mutex>
#include <thread>
#include <functional>
#include <chrono>
#include <condition_variable>
#include <future>
#include <atomic>
#include <deque>
#include <optional>
#include <utility>

// Build-time tuning. The library's CMake defines these; the fallbacks below
// match its defaults, so a project that compiles the sources with its own
// build (or defines only some of them) still builds.
// Maximum concurrent sessions (0 = unlimited).
#ifndef MCP_MAX_SESSIONS
#define MCP_MAX_SESSIONS 64
#endif
// Inactive session timeout in seconds (0 = disabled).
#ifndef MCP_SESSION_TIMEOUT
#define MCP_SESSION_TIMEOUT 300
#endif
// How long an idle SSE stream waits before it sends a keepalive.
#ifndef MCP_SSE_KEEPALIVE_MS
#define MCP_SSE_KEEPALIVE_MS 30000
#endif
// Longest string, in bytes, that is matched against a tool schema's "pattern";
// a longer one fails validation. std::regex can recurse for every byte, so
// raising this risks overflowing the stack of the thread that validates.
#ifndef MCP_MAX_PATTERN_LENGTH
#define MCP_MAX_PATTERN_LENGTH 1024
#endif

// How often a waiting SSE stream checks whether its client has gone away.
#ifndef MCP_SSE_PEER_CHECK_MS
#define MCP_SSE_PEER_CHECK_MS 250
#endif


namespace mcp {

/**
 * @brief Everything a handler may want to know about the request it is serving.
 *
 * Today all of it is derived from the transport session that initialize() set
 * up. MCP 2026-07-28 removes sessions and moves the same facts into each
 * request's params._meta; handlers written against request_context keep working
 * unchanged when that path is added, because nothing here promises a session.
 *
 * session_id is the legacy transport handle and is empty when a request arrives
 * without one. Treat it as an opaque key for correlating later pushes (send_log,
 * send_progress) with the request that asked for them, not as an identity.
 */
struct request_context {
    std::string session_id;
    std::string protocol_version;
    std::string client_name;
    std::string client_version;
    json client_capabilities = json::object();
    // The application's principal, as reported by the detailed auth handler
    // when the session was bound. Empty when the session is bound to a raw
    // token or when no auth handler is configured; never the binding key and
    // never the token.
    std::string principal;
    std::string log_level = "warning";
    std::string remote_addr;
    json request_id;
    json meta = json::object();
    // True when the request was routed through the 2026-07-28 stateless
    // path: it carries the modern per-request _meta and belongs to no
    // legacy session. Session-keyed bookkeeping (the tools/call counter,
    // session log levels) must skip such requests.
    bool modern_request = false;
    // The request's _meta logLevel, present only on a modern request whose
    // _meta carries it. send_log filters by it instead of the session level,
    // and sends nothing for a modern request without it.
    std::optional<std::string> request_log_level;
    // The client's answers to an earlier input_required, keyed as the handler
    // asked; empty when the request carries none. They are client input and
    // prove nothing: any request may carry any answers, asked for or not. A
    // handler that needs to know what it asked puts that in the state.
    json input_responses = json::object();
    // The state the handler passed to input_required, verified; null when the
    // request carries none.
    json request_state;
    // True when the request carries inputResponses or requestState. The client
    // decides that, so it proves nothing either.
    bool is_retry = false;

    // True when the request belongs to a legacy session. A modern request
    // never does, even though session_id carries the transport's key for it
    // (the stdio pseudo-session id, or a per-POST key over HTTP): the key
    // exists so in-flight tracking, stream routes and send_progress /
    // send_log(ctx) can find the request, not to name a session.
    bool has_session() const { return !session_id.empty() && !modern_request; }
};

// Context-aware handler signatures. Prefer these for new code.
using context_method_handler = std::function<json(const json&, const request_context&)>;
using context_tool_handler = context_method_handler;
using context_prompt_handler = context_method_handler;
// A resource template handler that sees the request: the URI, the values the
// template captured from it, and the request context.
using context_resource_template_handler = std::function<json(
    const std::string& uri,
    const std::map<std::string, std::string>& uri_params,
    const request_context& ctx)>;

// Legacy (params, session_id) signatures. Still accepted everywhere; they are
// adapted onto the context form at registration.
using method_handler = std::function<json(const json&, const std::string&)>;
using tool_handler = method_handler;
using notification_handler = std::function<void(const json&, const std::string&)>;
using auth_handler = std::function<bool(const std::string&, const std::string&)>;

enum class auth_status {
    authorized,
    unauthorized,
    forbidden
};

struct auth_result {
    auth_status status{auth_status::unauthorized};
    std::string error;
    std::string scope;
    // The identity the token stands for. A detailed handler that authorizes a
    // token and reports a non-empty principal has the session bound to that
    // principal: later requests keep the session as long as they authenticate
    // to the same principal, even when the token string itself changed (a
    // refreshed access token, for example). An empty principal falls back to
    // binding the raw token.
    std::string principal;

    static auth_result allow() {
        return {auth_status::authorized, "", ""};
    }

    static auth_result allow(std::string principal) {
        return {auth_status::authorized, "", "", std::move(principal)};
    }

    static auth_result reject(std::string error = "invalid_token") {
        return {auth_status::unauthorized, std::move(error), ""};
    }

    static auth_result insufficient_scope(std::string required_scope) {
        return {auth_status::forbidden, "insufficient_scope", std::move(required_scope)};
    }
};

using detailed_auth_handler =
    std::function<auth_result(const std::string&, const std::string&)>;
// Called once for each registered cleanup hook when a session closes. The
// argument is the closing session id; the registration key identifies the hook
// itself and is never substituted for the session id.
using session_cleanup_handler = std::function<void(const std::string&)>;

// Called once per session, after initialize has recorded the client's identity.
// The counterpart to session_cleanup_handler: between the two, a host can track
// exactly which clients are attached without polling get_sessions().
using session_open_handler = std::function<void(const std::string&)>;

// The principal-aware counterpart of session_open_handler: besides the
// session id it receives the principal the session is bound to, as reported
// by the detailed auth handler. Empty when the session is bound to a raw
// token or when no auth handler is configured.
using session_open_principal_handler =
    std::function<void(const std::string&, const std::string&)>;

/**
 * @brief What is known about one connected client.
 *
 * clientInfo is the only identity a client volunteers, and it arrives once at
 * initialize. Retaining it is what lets a server operator tell their own tooling
 * apart from something they did not start.
 */
struct session_info {
    std::string session_id;
    std::string client_name;
    std::string client_version;
    std::string remote_addr;
    std::string protocol_version;
    json client_capabilities = json::object();
    // The principal the session is bound to, as reported by the detailed
    // auth handler; empty when the session is bound to a raw token or when
    // no auth handler is configured.
    std::string principal;
    int64_t connected_at_unix = 0;
    int64_t last_seen_unix = 0;
    uint64_t tool_call_count = 0;
};

/**
 * @brief Prompt argument definition
 */
struct prompt_argument {
    std::string name;
    std::string description;
    bool required = false;
};

/**
 * @brief Prompt definition per MCP spec
 */
struct prompt {
    std::string name;
    std::string description;
    std::vector<prompt_argument> arguments;

    json to_json() const {
        json j = {{"name", name}};
        if (!description.empty()) j["description"] = description;
        if (!arguments.empty()) {
            json args = json::array();
            for (const auto& arg : arguments) {
                json a = {{"name", arg.name}};
                if (!arg.description.empty()) a["description"] = arg.description;
                if (arg.required) a["required"] = true;
                args.push_back(a);
            }
            j["arguments"] = args;
        }
        return j;
    }
};

using prompt_handler = std::function<json(const json& arguments, const std::string& session_id)>;

class event_dispatcher {
public:
    // Bound on queued-but-unsent events. The queue holds events while the SSE
    // consumer is between wait_event() calls. Heartbeats every 5s + occasional
    // tool responses won't approach this — but if the consumer truly stalls
    // (slow socket, dead connection), bounding prevents unbounded growth.
    static constexpr size_t MAX_QUEUED_EVENTS = 256;

    event_dispatcher() = default;

    ~event_dispatcher() {
        close();
    }

    // Streamable HTTP GET streams are reconnectable: a disconnect ends that
    // stream, not the session. Each GET attaches a new stream that supersedes
    // the older ones, so a stale stream whose peer vanished without a FIN
    // cannot take events meant for the client's reconnected stream.
    uint64_t attach_stream() {
        std::lock_guard<std::mutex> lk(m_);
        cv_.notify_all();
        return ++stream_;
    }

    // stream 0 is a legacy SSE stream, which is the session itself: a
    // disconnect closes the dispatcher. Any other value is from attach_stream().
    //
    // Locking: wait_event() runs in two phases. Phase 1 holds m_ and decides
    // what to write (a keepalive comment, or exactly one queued event popped
    // into message_copy). Phase 2 releases m_ and does the socket write. The
    // mutex never protected the socket — it protects queue_ state — so moving
    // the writes out of the critical section is safe:
    //   * Single writer: the chunked content provider runs on one httplib
    //     worker per connection, so phase 2 is still single-writer per stream.
    //   * Ordering: queue_ under m_ is the FIFO ordering point. A keepalive is
    //     only written when the queue was empty at decision time, so events
    //     enqueued afterwards are written by later wait_event() calls, after
    //     the keepalive — never reordered, never lost.
    //   * One-event-per-call: the pop stays under the lock, unchanged.
    //   * Bounded queue and close_locked() semantics: untouched. The unlocked
    //     failure paths use the public close() (takes the lock), exactly like
    //     the event-write failure path below already does.
    // Why this matters: a stalled peer used to block every send_event() and
    // broadcast reaching this session while the keepalive write sat inside the
    // lock. With write_timeout_sec raised above httplib's 5 s default, that
    // in-lock window grows with the configured timeout.
    bool wait_event(
        httplib::DataSink* sink,
        const std::chrono::milliseconds& timeout = std::chrono::milliseconds(MCP_SSE_KEEPALIVE_MS),
        uint64_t stream = 0) {
        if (!sink || closed_.load(std::memory_order_acquire)) {
            return false;
        }
        const bool reconnectable = stream != 0;
        const auto superseded = [&] { return reconnectable && stream != stream_; };

        // Phase 1: decide under the lock what to write.
        std::string message_copy;
        bool write_keepalive = false;
        {
            std::unique_lock<std::mutex> lk(m_);

            if (closed_.load(std::memory_order_acquire)) {
                return false;
            }

            // Predicate is now "queue has data or we're shutting down" rather
            // than "id counter == captured snapshot". The old strict-equality
            // predicate was racy: if two send_event() calls fired between
            // consume cycles, cid_ skipped past the consumer's snapshot and
            // the consumer waited forever for a value that would never come,
            // while the second message also overwrote the first in the
            // single-slot message_ buffer (so the first event was lost).
            // Wait in short slices and check the peer between them. A client
            // that disconnects is otherwise noticed only by the next write
            // (the ~5 s heartbeat), and until then its session holds one of
            // the max_sessions slots, so a few reconnecting clients can lock
            // everyone else out with 503s.
            const auto deadline = std::chrono::steady_clock::now() + timeout;
            bool result = false;
            while (true) {
                const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                    deadline - std::chrono::steady_clock::now());
                const auto slice = std::min(
                    remaining, std::chrono::milliseconds(MCP_SSE_PEER_CHECK_MS));
                result = cv_.wait_for(lk, std::max(slice, std::chrono::milliseconds(0)), [&] {
                    return !queue_.empty() || closed_.load(std::memory_order_acquire) ||
                           finished_ || superseded();
                });
                if (result || closed_.load(std::memory_order_acquire) ||
                    std::chrono::steady_clock::now() >= deadline) {
                    break;
                }
                if (sink->is_writable) {
                    lk.unlock();
                    const bool alive = sink->is_writable();
                    lk.lock();
                    if (!alive) {
                        if (!reconnectable) {
                            close_locked();
                        }
                        return false;
                    }
                }
                // A connected stream is session activity. Otherwise a session
                // whose only traffic is a GET waiting out a keepalive as long as
                // the session timeout expires under the client.
                last_activity_ = std::chrono::steady_clock::now();
            }

            if (closed_.load(std::memory_order_acquire) || superseded()) {
                return false;
            }

            if (finished_ && queue_.empty()) {
                // The final response went out and the queue drained: a clean
                // end the provider recognizes through is_finished(). Without
                // this the branches below would keep reporting "wrote
                // something" with nothing left to write.
                return false;
            }

            if (!result) {
                // Timeout with an empty queue — send an SSE keepalive comment
                // to detect broken connections and keep intermediaries from
                // closing the stream. Decided here, written outside the lock.
                write_keepalive = true;
            } else if (!queue_.empty()) {
                // Pop exactly one event per wait_event call. The chunked content
                // provider loops, so multiple queued events drain across
                // successive calls in FIFO order.
                message_copy = std::move(queue_.front());
                queue_.pop_front();
            } else {
                // closed_ was the signal; handled above.
                return true;
            }
        }

        // Phase 2: write outside the lock (see the locking note above).
        if (write_keepalive) {
            bool keepalive_written = false;
            try {
                keepalive_written = sink->write(":\n\n", 3);
            } catch (...) {
            }
            if (!keepalive_written) {
                if (!reconnectable) {
                    close();
                }
                return false;
            }
            return true;
        }

        bool written = false;
        try {
            written = sink->write(message_copy.data(), message_copy.size());
        } catch (...) {
        }
        if (written) {
            return true;
        }
        if (!reconnectable) {
            close();
            return false;
        }
        // The event was popped for a stream that just died. Put it back for
        // the client's next stream instead of losing it.
        std::lock_guard<std::mutex> lk(m_);
        queue_.push_front(std::move(message_copy));
        cv_.notify_all();
        return false;
    }

    // Queues only — never touches the socket. The stream writer (the
    // chunked content provider inside wait_event) is the single writer for
    // a session's connection and drains queue_ outside the lock, so a
    // stalled socket never blocks producers here.
    bool send_event(const std::string& message) {
        if (closed_.load(std::memory_order_acquire) || message.empty()) {
            return false;
        }

        try {
            std::lock_guard<std::mutex> lk(m_);

            // finished_ rejects too: after finish() only the final response
            // exists, and it went in under the same lock.
            if (closed_.load(std::memory_order_acquire) || finished_) {
                return false;
            }

            // Drop on overflow. Returning false signals the caller (heartbeat
            // loop / tool response thread) that the connection is wedged so
            // they can decide whether to close it. Silently dropping would
            // mask a stuck consumer.
            if (queue_.size() >= MAX_QUEUED_EVENTS) {
                return false;
            }

            queue_.push_back(message);
            // notify_all — multiple threads may wait on cv_ (wait_event +
            // wait_for_close) with different predicates. notify_one could
            // wake the "wrong" thread (e.g. a heartbeat sleeper), which
            // sees its predicate is still false and goes back to sleep,
            // starving the thread that actually needed the signal.
            cv_.notify_all();
            return true;
        } catch (...) {
            return false;
        }
    }

    // The final response of a streamed reply: queued past the bound in one
    // locked step, then the stream is marked finished, so the response is
    // never dropped even when progress flooded the queue (only progress over
    // the bound is dropped, by send_event). A closed dispatcher refuses —
    // the result is dropped, which is what a dead client asked for. Returns
    // false when the response could not be queued.
    bool finish(std::string final_message) {
        if (final_message.empty()) {
            return false;
        }
        try {
            std::lock_guard<std::mutex> lk(m_);
            if (closed_.load(std::memory_order_acquire) || finished_) {
                return false;
            }
            queue_.push_back(std::move(final_message));
            finished_ = true;
            cv_.notify_all();
            return true;
        } catch (...) {
            return false;
        }
    }

    // True once finish() queued the final response. The provider tells a
    // clean end apart from a dead stream with this plus is_closed().
    bool is_finished() const {
        std::lock_guard<std::mutex> lk(m_);
        return finished_;
    }

    void close() {
        // Change the predicate under the waiter's mutex to avoid a lost wakeup
        // between checking closed_ and entering condition_variable::wait.
        std::lock_guard<std::mutex> lock(m_);
        close_locked();
    }

    bool is_closed() const {
        return closed_.load(std::memory_order_acquire);
    }

    // Queued-but-unsent events. Diagnostics and tests: a stream whose
    // consumer stalls shows a growing queue here.
    size_t queue_size() const {
        std::lock_guard<std::mutex> lk(m_);
        return queue_.size();
    }

    // Sleep for up to `timeout`, returning early if close() is called.
    // Returns true if dispatcher was closed during the wait, false on timeout.
    bool wait_for_close(const std::chrono::milliseconds& timeout) {
        std::unique_lock<std::mutex> lk(m_);
        return cv_.wait_for(lk, timeout, [this] {
            return closed_.load(std::memory_order_acquire);
        });
    }
    
    // Get the last activity time
    std::chrono::steady_clock::time_point last_activity() const {
        std::lock_guard<std::mutex> lk(m_);
        return last_activity_;
    }
    
    // Update the activity time (when sending or receiving a message)
    void update_activity() {
        std::lock_guard<std::mutex> lk(m_);
        last_activity_ = std::chrono::steady_clock::now();
    }

    // Marks a request of this session as in flight until the returned token
    // and all its copies are gone. The session cannot expire meanwhile, and
    // its idle time restarts when a token is released.
    static std::shared_ptr<void> keep_active(std::shared_ptr<event_dispatcher> self) {
        {
            std::lock_guard<std::mutex> lk(self->m_);
            ++self->active_requests_;
        }
        // The deleter also runs if this constructor throws.
        return std::shared_ptr<void>(nullptr, [self](void*) {
            std::lock_guard<std::mutex> lk(self->m_);
            --self->active_requests_;
            self->last_activity_ = std::chrono::steady_clock::now();
        });
    }

    // True when nothing is in flight and the last activity is older than
    // timeout.
    bool idle_longer_than(std::chrono::steady_clock::duration timeout) const {
        std::lock_guard<std::mutex> lk(m_);
        return active_requests_ == 0 &&
               std::chrono::steady_clock::now() - last_activity_ > timeout;
    }

private:
    void close_locked() {
        if (!closed_.exchange(true, std::memory_order_release)) {
            cv_.notify_all();
        }
    }
    mutable std::mutex m_;
    std::condition_variable cv_;
    std::deque<std::string> queue_;
    uint64_t stream_ = 0;
    std::atomic<bool> closed_{false};
    // Set by finish(): the final response is queued and no more events will
    // be accepted. Guarded by m_, like queue_ — wait_event() reads it under
    // the lock, in the wait predicate and in the drained check below the
    // wait loop.
    bool finished_ = false;
    std::chrono::steady_clock::time_point last_activity_{std::chrono::steady_clock::now()};
    // Requests in flight, counted by keep_active(). Guarded by m_.
    size_t active_requests_ = 0;
};

/**
 * @class server
 * @brief Main MCP server class
 * 
 * The server class implements an HTTP server that handles JSON-RPC requests
 * according to the Model Context Protocol specification.
 */
class server {
public:

    /**
     * @struct configuration
     * @brief Configuration settings for the server.
     *
     * This struct holds all configurable parameters for the server, including
     * network bindings, identification, and endpoint paths. If SSL is enabled,
     * it also includes paths to the server certificate and private key.
     */
    struct configuration {
        /** Host to bind to (e.g., "localhost", "0.0.0.0") */
        std::string host{ "localhost" };

        /** Port to listen on */
        int port{ 8080 };

        /** Server name */
        std::string name{ "MCP Server" };

        /** Server version */
        std::string version{ "0.0.1" };

        /** SSE endpoint path */
        std::string sse_endpoint{ "/sse" };

        /** Message endpoint path (legacy HTTP+SSE transport) */
        std::string msg_endpoint{ "/message" };

        /** Streamable HTTP endpoint path (2025-03-26 transport) */
        std::string mcp_endpoint{ "/mcp" };

        unsigned int threadpool_size{ std::thread::hardware_concurrency() };

        /** Maximum queued MCP handler tasks (0 = unlimited) */
        size_t max_queued_tasks{ 1024 };

        /**
         * Number of worker threads in cpp-httplib's task queue. Each active
         * SSE stream parks ONE httplib worker for its entire lifetime
         * (the chunked content provider blocks in wait_event). Httplib's own
         * default is max(8, hardware_concurrency()-1), which is too tight for
         * MCP: an embedded device with 4 cores gets 8 workers, and a single
         * client with multiple subscriptions can park most of them, leaving
         * no capacity to handle new POST traffic. Resulting symptom is "Failed
         * to reconnect" — the server appears hung. Default to 64 to give
         * generous headroom on top of max_sessions.
         */
        unsigned int http_thread_pool_size{ 64 };

        /** Maximum queued HTTP requests in cpp-httplib's task queue (0 = unlimited) */
        size_t max_queued_http_requests{ 128 };

        /**
         * Cap on the number of tools/call, resources/read and prompts/get
         * requests that may run at the same time over Streamable HTTP. A call
         * over the cap is refused immediately with 503 + Retry-After: 1 and a
         * JSON-RPC error body keeping the request id, instead of parking an
         * HTTP worker for its whole (possibly slow) run. Other methods are
         * never capped. 0 means unlimited; start() warns when the cap is
         * unlimited or not below http_thread_pool_size, because admitted calls
         * can then occupy every worker and starve the uncapped methods.
         */
        unsigned int max_concurrent_calls{ 32 };

        /** Maximum HTTP request body size in bytes (0 = cpp-httplib compiled default) */
        size_t max_request_body_size{ 1024 * 1024 };

        /**
         * Deepest nesting of objects and arrays a request may have (0 = no
         * limit). A deeper body is refused before it is parsed: nlohmann's
         * copy and dump recurse once per level, and a few KB nested a few
         * thousand deep end a worker thread's stack. The same limit applies
         * to tool arguments sent as a JSON string.
         */
        size_t max_json_depth{ 64 };

        /** Maximum concurrent sessions (0 = unlimited) */
        unsigned int max_sessions{ MCP_MAX_SESSIONS };

        /**
         * Inactive session timeout in seconds (0 = disabled). A session with a
         * request in flight does not expire; its idle time restarts when the
         * request ends.
         */
        unsigned int session_timeout{ MCP_SESSION_TIMEOUT };

        /**
         * Socket read timeout in seconds, applied to every connection in
         * cpp-httplib's accept loop (SO_RCVTIMEO plus select-based probes).
         * Bounds how long a client may take to deliver request bytes: a
         * slow or trickling request is dropped instead of parking a worker
         * forever. SSE GET streams send nothing after the request, so an
         * idle stream is never cut by this. Note httplib implements these
         * as select() timeouts, where 0 means "do not wait", not
         * "unlimited" -- raise the value for slow links, do not zero it.
         */
        unsigned int read_timeout_sec{ 5 };

        /**
         * Socket write timeout in seconds (SO_SNDTIMEO plus select-based
         * probes). Bites only when the peer stops reading AND the kernel
         * send buffer is full, so healthy SSE streams are never cut by
         * this, however small the value; a stalled peer is disconnected
         * within this window instead of holding a worker indefinitely.
         */
        unsigned int write_timeout_sec{ 5 };

        /**
         * Keep-alive idle timeout in seconds: how long an idle keep-alive
         * connection waits for the next request before being closed, and
         * what clients see in the Keep-Alive response header.
         */
        unsigned int keep_alive_timeout_sec{ 5 };

        /**
         * Origin allowlist (DNS-rebinding protection per spec 2025-11-25).
         * A request whose Origin header is not allowed is rejected with
         * HTTP 403 by the pre-routing gate. Requests without an Origin
         * (non-browser clients) are always allowed; "*" allows any Origin;
         * a non-empty list is otherwise matched exactly. An empty list (the
         * default) allows an Origin only when the server is bound to a
         * loopback address and the Origin itself is a loopback one
         * ("localhost", "127.0.0.1", "[::1]", any port, http or https);
         * bound elsewhere, every Origin is refused. Add e.g.
         * "http://localhost:3000" for a development page.
         */
        std::vector<std::string> allowed_origins;

        /**
         * Host allowlist (DNS-rebinding protection). A request whose Host
         * header does not match an entry is rejected with HTTP 403. An
         * entry without a port matches that host on any port; matching is
         * case-insensitive. "*" disables the check. An empty list (the
         * default) allows "localhost", "127.0.0.1" and "[::1]" with any
         * port when bound to a loopback address, and checks nothing when
         * bound elsewhere, because the server cannot know its public names
         * -- set this list in that case.
         */
        std::vector<std::string> allowed_hosts;

        /** Enable the deprecated 2024-11-05 HTTP+SSE transport endpoints */
        bool enable_legacy_sse_transport{ false };

        /**
         * When true (the default), POST /mcp must carry an Accept header
         * offering both application/json and text/event-stream, as the
         * Streamable HTTP spec requires. Set false for clients that omit
         * Accept or offer only one of the two media types.
         */
        bool require_accept_header{ true };

        /**
         * Which protocol eras the server serves. The default, both, serves
         * the 2026-07-28 revision and the legacy eras concurrently: routing
         * reacts only to the modern per-request _meta, so legacy clients that
         * never send it are unaffected. modern refuses initialize (a legacy
         * client gets a diagnostic error instead); legacy ignores modern _meta
         * and serves every request by the legacy rules.
         */
        mcp::protocol_eras protocol_eras{ mcp::protocol_eras::both };

        /**
         * Cache lifetime advertised on complete cacheable results (server/
         * discover, the four list methods, resources/read), in milliseconds.
         * 0 means immediately stale. Negative values are never emitted.
         */
        std::int64_t cache_ttl_ms{ 0 };

        /**
         * Cache scope advertised on the same results: "public" (no user-
         * specific data, shareable across authorization contexts) or
         * "private" (per authorization context, the default). It is the same
         * on every page of a list, as the caching spec requires.
         */
        std::string cache_scope{ "private" };

        /**
         * Per-method cache settings. A method entry replaces only the fields
         * it sets; anything absent falls back to cache_ttl_ms / cache_scope.
         */
        struct cache_override {
            std::optional<std::int64_t> ttl_ms;
            std::optional<std::string> scope;
        };
        std::unordered_map<std::string, cache_override> cache_overrides;

        /** Include exception details in protocol errors. Keep false for untrusted clients. */
        bool expose_error_details{ false };

        /**
         * RFC 9728 protected-resource metadata URL advertised in Bearer
         * challenges. The application or reverse proxy must serve this URL.
         */
        std::string auth_resource_metadata_url;

        /**
         * Cap on open subscriptions/listen streams (2026-07-28), all clients
         * and both transports together (0 = unlimited). A listen over the
         * cap is refused like a call over max_concurrent_calls: 503 +
         * Retry-After and a JSON-RPC error body keeping the request id (the
         * same JSON-RPC error on stdio). Listens do not count against
         * max_concurrent_calls. Over HTTP each open listen parks one HTTP
         * worker until it ends, so start() warns when this plus
         * max_concurrent_calls is not below http_thread_pool_size, or when
         * either is unlimited.
         */
        unsigned int max_subscriptions{ 16 };

        /**
         * Cap on open subscriptions/listen streams per authenticated
         * principal (0 = unlimited). Applies only when the detailed auth
         * handler reports a principal; otherwise only max_subscriptions
         * does.
         */
        unsigned int max_subscriptions_per_principal{ 4 };

        /**
         * Messages one subscription may have waiting to be written
         * (0 = unlimited, which lets a client that does not read grow the
         * server's memory). On overflow the server ends that subscription
         * with its final result, so the client listens again and re-reads
         * the lists, instead of dropping events silently.
         */
        size_t max_subscription_queue{ 256 };

        /**
         * Most URIs one listen may name in resourceSubscriptions
         * (0 = unlimited). A longer list is refused with -32602.
         */
        size_t max_resource_subscriptions{ 256 };

        /**
         * Protects the state a handler passes to mcp::input_required. Without
         * one the server sends no state and accepts none: such a request is
         * answered -32603, and a requestState from a client -32602.
         */
        std::shared_ptr<mcp::request_state_codec> request_state_codec;

        /**
         * How long a requestState is accepted after it is sent, in seconds.
         * 0 means it has already expired.
         */
        unsigned int request_state_ttl_sec{ 600 };

        /**
         * Longest requestState sent or accepted, in bytes. 0 means none at
         * all, not unlimited. Without MCP_SSL the state holds the request's
         * parameters, so this bounds those too.
         */
        size_t max_request_state_bytes{ 64 * 1024 };

        #ifdef MCP_SSL        
        /**
         * @brief SSL configuration settings.
         *
         * Contains optional paths to the server certificate and private key.
         * These are used when SSL support is enabled.
         */
        struct {
            /** Path to the server certificate */
            std::optional<std::string> server_cert_path{ std::nullopt };

            /** Path to the server private key */
            std::optional<std::string> server_private_key_path{ std::nullopt };
        } ssl;
        #endif
    };

    /**
     * @brief Constructor
     * @param conf The server configuration
     */
    server(const server::configuration& conf);   
    
    /**
     * @brief Destructor. Stops the server. It must not run on one of this
     * server's own threads (a callback or hook): shutdown joins those threads,
     * so that aborts the process with a message.
     */
    ~server();
    
    /**
     * @brief Start the server
     * @param blocking If true, this call blocks until the server stops
     * @return True if the server started successfully
     */
    bool start(bool blocking = true);
    
    /**
     * @brief Stop the server.
     *
     * Runs every session's cleanup hooks, then waits for all running and
     * accepted callbacks to return. From the start of shutdown is_cancelled()
     * reports true, so handlers must return once cancelled, and neither
     * handlers nor hooks may block on a thread that is itself calling stop().
     *
     * Called on one of this server's own threads (from a callback or hook), it
     * starts the shutdown and returns at once, because waiting would join the
     * calling thread. From any other thread it returns only when shutdown has
     * finished, including a shutdown another call already started.
     */
    void stop();

    /**
     * @brief Run the stdio transport: newline-delimited JSON-RPC on standard
     *        input and output.
     *
     * Blocks until the input closes (EOF) or stop() is called from another
     * thread, then returns once the session is closed and nothing will write
     * to the output again. Only MCP messages are written to the output; the
     * logger writes to stderr, so the stream stays clean. The descriptors
     * are owned by the caller and never closed here.
     *
     * Refused (logged, returns at once) while the HTTP transport runs or a
     * shutdown is in progress; start() likewise refuses while this runs.
     * start_stdio() may run at most once per server: a server object serves
     * one transport lifetime.
     *
     * Hosts must ignore SIGPIPE or handle EPIPE: writing to a closed pipe
     * would otherwise terminate the process, and the library does not
     * install a signal handler. On Windows the read is blocking, so stop()
     * takes effect when stdin closes.
     */
    void start_stdio();

    /**
     * @brief stdio transport over explicit file descriptors (testing seam).
     * @param in_fd  Descriptor to read newline-delimited JSON-RPC from.
     * @param out_fd Descriptor to write newline-delimited JSON-RPC to.
     *
     * Same semantics as start_stdio(); the caller keeps ownership of both
     * descriptors and must close them.
     */
    void start_stdio(int in_fd, int out_fd);

    /**
     * @brief Check if the server is running
     * @return True if the server is running
     */
    bool is_running() const;
    
    /**
     * @brief Set server information
     * @param name The name of the server
     * @param version The version of the server
     */
    void set_server_info(const std::string& name, const std::string& version);
    
    /**
     * @brief Set server capabilities
     * @param capabilities The capabilities of the server
     */
    void set_capabilities(const json& capabilities);

    /**
     * @brief Set server instructions (returned in initialize response)
     * @param instructions Human-readable instructions for the client
     */
    void set_instructions(const std::string& instructions);

    /**
     * @brief Register a method handler
     * @param method The method name
     * @param handler The function to call when the method is invoked
     */
    void register_method(const std::string& method, method_handler handler);
    void register_method(const std::string& method, context_method_handler handler);
    
    /**
     * @brief Register a notification handler
     * @param method The notification method name
     * @param handler The function to call when the notification is received
     */
    void register_notification(const std::string& method, notification_handler handler);
    
    /**
     * @brief Register a resource
     * @param path The path to mount the resource at
     * @param resource The resource to register
     */
    void register_resource(const std::string& path, std::shared_ptr<resource> resource);

    /**
     * @brief Register a resource template (2025-03-26 spec)
     * @param uri_template RFC 6570 URI template (e.g. "myapp://items/{id}")
     *        Captures are percent-decoded before they reach the handler; a
     *        URI does not match when a capture is a malformed escape or
     *        decodes to control characters or '..' path segments.
     * @param name Human-readable name
     * @param mime_type MIME type of the resource
     * @param description Description of the template
     * @param handler Function called with (uri, uriParams, session_id) to produce content
     * @throws std::invalid_argument if the template has two variables in a
     *         row, an unclosed '{', or an empty variable name
     */
    using resource_template_handler = std::function<json(
        const std::string& uri,
        const std::map<std::string, std::string>& uri_params,
        const std::string& session_id)>;

    void register_resource_template(
        const std::string& uri_template,
        const std::string& name,
        const std::string& mime_type,
        const std::string& description,
        resource_template_handler handler);

    /**
     * @brief Register a resource template whose handler sees the request
     *
     * Same as the overload above, with the request context in place of the
     * session id. A generic lambda, or a std::bind expression that ignores
     * the third argument, matches both overloads and is ambiguous; use a
     * lambda that spells the parameter types.
     */
    void register_resource_template(
        const std::string& uri_template,
        const std::string& name,
        const std::string& mime_type,
        const std::string& description,
        context_resource_template_handler handler);

    /**
     * @brief Register a tool
     * @param tool The tool to register
     * @param handler The function to call when the tool is invoked
     */
    void register_tool(const tool& tool, tool_handler handler);
    void register_tool(const tool& tool, context_tool_handler handler);

    /**
     * @brief Register a prompt
     * @param prompt The prompt definition
     * @param handler Function called with (arguments, session_id) to produce messages
     *                Must return JSON with a "messages" array of {role, content} objects
     */
    void register_prompt(const prompt& prompt, prompt_handler handler);
    void register_prompt(const prompt& prompt, context_prompt_handler handler);

    /**
     * @brief Tell listening clients that a resource changed
     *
     * Sends notifications/resources/updated to every subscriptions/listen
     * stream that subscribed to exactly this URI. Safe from any thread, a
     * handler included: it only queues and never waits for a client. Legacy
     * sessions get nothing from it.
     *
     * The list_changed notifications need no call: the register_* functions
     * send them.
     * @param uri The URI, spelled as the client subscribed to it
     */
    void notify_resource_updated(const std::string& uri);

    /**
     * @brief Register a session cleanup handler
     * @param key Identifies the registrant, so re-registering replaces rather
     *            than accumulates
     * @param handler Called with the closing session id after its server-side
     *                state has been removed. Invoked outside the server lock.
     */
    void register_session_cleanup(const std::string& key, session_cleanup_handler handler);

    /**
     * @brief Register a session open handler
     * @param key Identifies the registrant, so re-registering replaces rather
     *            than accumulates -- same convention as register_session_cleanup
     * @param handler Called with the session id once initialize has recorded
     *                the client's identity, so get_sessions() already includes
     *                it. Invoked outside the server lock.
     */
    void register_session_open(const std::string& key, session_open_handler handler);

    /**
     * @brief Register a session open handler that also sees the principal
     * @param key Identifies the registrant, so re-registering replaces rather
     *            than accumulates -- whatever handler kind the key held
     *            before is replaced.
     * @param handler Called with the session id and the principal the session
     *                is bound to (empty when bound to a raw token or when no
     *                auth handler is configured), once initialize has
     *                recorded the client's identity. Invoked outside the
     *                server lock.
     */
    void register_session_open(const std::string& key,
                               session_open_principal_handler handler);

    /**
     * @brief Get the list of available tools
     * @return JSON array of available tools
     */
    std::vector<tool> get_tools() const;
    
    /**
     * @brief Set authentication handler
     * @param handler Function that takes a token and optional session ID and
     *        returns true if the token is authorized
     * @note The handler should return true if the token is valid for the
     *       optional session ID, otherwise false. If a handler is configured,
     *       all HTTP transport requests require Authorization: Bearer <token>.
     *       The server binds each session to the credentials that created it.
     *       With this handler the binding is the literal token, so a refreshed
     *       access token no longer reaches an existing session; use
     *       set_detailed_auth_handler and report a stable principal through
     *       auth_result::principal to keep sessions alive across token
     *       refreshes.
     */
    void set_auth_handler(auth_handler handler);

    /**
     * @brief Set an authentication handler capable of returning 401 or 403
     *        authorization results and required scopes
     * @param handler Function that validates a token for the optional session ID
     */
    void set_detailed_auth_handler(detailed_auth_handler handler);

    /**
     * @brief Snapshot of the currently connected sessions.
     * @return One entry per live session, in no particular order.
     */
    std::vector<session_info> get_sessions() const;

  private:
    // Refreshes last_seen and remote_addr for a live session. No-op before
    // initialize, since identity arrives with it.
    void touch_session(const std::string& session_id, const std::string& remote_addr);

  public:

    /**
     * @brief Send a request (or notification) to a client
     * @param session_id The session ID of the client
     * @param req The request to send
     */
    void send_request(const std::string& session_id, const request& req);

    /**
     * @brief Broadcast a notification to all connected, initialized sessions
     * @param notification The notification to send (must be a JSON-RPC notification, i.e. no id)
     */
    void broadcast_notification(const request& notification);

    /**
     * @brief Get list of active session IDs
     * @return Vector of session IDs for connected, initialized clients
     */
    std::vector<std::string> get_active_sessions() const;

    /**
     * @brief Send a log message to a specific client session
     * @param session_id The session ID to send to
     * @param level Log level: "debug", "info", "notice", "warning", "error", "critical", "alert", "emergency"
     * @param logger Logger name (e.g. component identifier)
     * @param data Log message string or structured JSON data
     * @note Only sent if the session's log level (set via logging/setLevel) allows it
     */
    void send_log(const std::string& session_id, const std::string& level,
                  const std::string& logger, const json& data);

    /**
     * @brief Broadcast a log message to all initialized sessions that accept this level
     * @param level Log level
     * @param logger Logger name
     * @param data Log message string or structured JSON data
     */
    void broadcast_log(const std::string& level, const std::string& logger, const json& data);

    /**
     * @brief Send a progress notification to the client that initiated a request
     * @param session_id The session ID of the client
     * @param progress_token The progress token from the request's _meta.progressToken
     * @param progress Current progress value
     * @param total Optional total value (omit if indeterminate)
     * @param message Optional human-readable progress message
     */
    void send_progress(const std::string& session_id, const json& progress_token,
                       double progress, double total = -1, const std::string& message = "");

    /**
     * @brief Check if a request has been cancelled
     * @param request_id The JSON-RPC request ID to check
     * @param session_id The session that sent the request
     * @return True if the request was cancelled via notifications/cancelled,
     *         or the server is no longer running (for example, stopping)
     */
    bool is_cancelled(const json& request_id, const std::string& session_id) const;

    // Context-aware equivalents of the send_*/is_cancelled calls above. They
    // route to whatever transport the request arrived on; callers that hold a
    // request_context should use these rather than pulling out session_id.
    void send_log(const request_context& ctx, const std::string& level,
                  const std::string& logger, const json& data);
    void send_progress(const request_context& ctx, const json& progress_token,
                       double progress, double total = -1, const std::string& message = "");
    bool is_cancelled(const request_context& ctx) const;

    /**
     * @brief Whether a session is still attached.
     *
     * Cheaper and race-tighter than scanning get_sessions(): the answer comes
     * from the same lock that close_session() takes before running cleanup
     * handlers, so a caller holding its own lock around this call and around
     * its cleanup handler sees a consistent ordering.
     */
    bool is_session_alive(const std::string& session_id) const;

    /**
     * @brief Get the negotiated MCP protocol version for a session
     * @param session_id The session ID to query
     * @return The version string the server agreed to during initialize, or
     *         empty if the session is unknown or not yet initialized.
     */
    std::string session_protocol_version(const std::string& session_id) const;

    /**
     * @brief Set mount point for server
     * @param mount_point The mount point to set
     * @param dir The directory to serve from the mount point
     * @param headers Optional headers to include in the response
     * @return True if the mount point was set successfully
     */
    bool set_mount_point(const std::string& mount_point, const std::string& dir, httplib::Headers headers = httplib::Headers());

private:
    std::string host_;
    int port_;

    // The HTTP server
    std::unique_ptr<httplib::Server> http_server_;
    
    // Server thread (for non-blocking mode)
    std::unique_ptr<std::thread> server_thread_;

    // Completion is published only after a heartbeat stops accessing session
    // state. Finished threads can then be joined outside mutex_.
    struct sse_thread {
        std::unique_ptr<std::thread> worker;
        std::shared_future<void> finished;
    };
    std::map<std::string, sse_thread> sse_threads_;
    std::atomic<bool> stop_in_progress_{false};
    // From a start() that bound until the shutdown after it completes.
    std::atomic<bool> started_{false};
    std::mutex stop_mutex_;
    std::condition_variable stop_cv_;
    std::thread deferred_stop_thread_;
    void stop_impl();
    void reap_finished_sse_threads();
    friend struct server_test_access;

    // Event dispatcher for server-sent events
    event_dispatcher sse_dispatcher_;
    
    // Session-specific event dispatchers
    std::map<std::string, std::shared_ptr<event_dispatcher>> session_dispatchers_;

    // Endpoint paths
    std::string sse_endpoint_;
    std::string msg_endpoint_;
    std::string mcp_endpoint_;
    
    // Method handlers
    std::map<std::string, context_method_handler> method_handlers_;
    
    // Notification handlers
    std::map<std::string, notification_handler> notification_handlers_;
    
    // Resource templates (2025-03-26 spec)
    struct resource_template_entry {
        std::string uri_template;
        std::string name;
        std::string mime_type;
        std::string description;
        context_resource_template_handler handler;
    };

    // The whole registration state in one immutable value: everything the
    // register_* and set_* calls write and everything the built-in method
    // handlers read. The server keeps a shared_ptr<const registry> and swaps
    // in a modified copy on every write, so readers never see half-updated
    // state and never block. Registration is rare compared to request
    // handling, so the copy on write costs nothing worth worrying about.
    // A tool argument mirrored into an HTTP header by an x-mcp-header
    // annotation: the header name, the chain of "properties" keys leading
    // to the argument, and its primitive type.
    struct mirrored_param {
        std::string header;
        std::vector<std::string> path;
        std::string type;
    };

    struct registry {
        std::string name;
        std::string version;
        json capabilities;
        std::string instructions;
        std::map<std::string, std::pair<tool, context_tool_handler>> tools;
        // Per tool, the arguments its x-mcp-header annotations mirror.
        std::map<std::string, std::vector<mirrored_param>> tool_headers;
        std::map<std::string, std::shared_ptr<resource>> resources;
        std::vector<resource_template_entry> resource_templates;
        std::map<std::string, std::pair<prompt, context_prompt_handler>> prompts;
    };

    // The current registration state, replaced wholesale on every change.
    std::shared_ptr<const registry> registry_;

    // The current registry: the pointer is copied under mutex_ and the
    // registry itself is immutable, so callers can work on it lock-free.
    std::shared_ptr<const registry> snapshot() const;

    // The built-in resources/read and resources/templates/list handlers are
    // installed lazily by both register_resource and
    // register_resource_template. The factories keep the two install sites
    // on a single copy of each handler body.
    context_method_handler make_resources_read_handler();
    context_method_handler make_resources_templates_list_handler();

    // Authentication handler
    auth_handler auth_handler_;
    detailed_auth_handler detailed_auth_handler_;

    // Per-session log level (session_id -> level string, default "warning")
    std::map<std::string, std::string> session_log_levels_;

    // Mutex for thread safety
    mutable std::mutex mutex_;
    
    // Running flag
    // Atomic: the listener thread clears this when listen() fails, while the
    // thread that called start() is polling is_running() to find out.
    std::atomic<bool> running_{false};

    // Max sessions limit
    unsigned int max_sessions_ = MCP_MAX_SESSIONS;

    // Inactive session timeout
    unsigned int session_timeout_ = MCP_SESSION_TIMEOUT;
    
    // Thread pool for async method handlers
    thread_pool thread_pool_;
    
    // Map to track session initialization status (session_id -> initialized)
    std::map<std::string, bool> session_initialized_;

    // Map to track per-session negotiated MCP protocol version
    std::map<std::string, std::string> session_protocol_versions_;

    // Per-session client identity, populated at initialize and refreshed on
    // each request. Erased with the rest of the session state on cleanup.
    std::map<std::string, session_info> session_clients_;

    // Per-session binding to the credentials that created it. key is the
    // opaque string authorize_request derived from the bearer token (empty
    // when no auth handler was configured at creation, which makes the
    // session reachable by anyone); principal is the identity the detailed
    // handler reported, kept for the session-open hooks.
    struct session_binding {
        std::string key;
        std::string principal;
    };
    std::map<std::string, session_binding> session_bindings_;

    // Origin allowlist (empty = loopback-only Origins on a loopback bind)
    std::vector<std::string> allowed_origins_;

    // Host allowlist (empty = loopback defaults, or no check off loopback)
    std::vector<std::string> allowed_hosts_;

    // Enable deprecated legacy HTTP+SSE endpoints
    bool enable_legacy_sse_transport_ = false;

    // Whether POST /mcp must carry a spec-compliant Accept header
    bool require_accept_header_ = true;

    // Whether to expose exception details to clients
    bool expose_error_details_ = false;

    // RFC 9728 protected-resource metadata URL for Bearer challenges
    std::string auth_resource_metadata_url_;

    // Request/body and queue limits
    size_t max_request_body_size_ = 1024 * 1024;
    size_t max_json_depth_ = 64;

    // The refusal for text nested deeper than max_json_depth_, or empty.
    std::string nesting_error(const std::string& text) const;
    size_t max_queued_http_requests_ = 128;

    // Number of httplib worker threads (set on http_server_->new_task_queue
    // before listen()).
    unsigned int http_thread_pool_size_ = 64;

    // Socket timeouts, applied to httplib in start() before the listener
    // starts (the accept loop reads them per connection).
    unsigned int read_timeout_sec_ = 5;
    unsigned int write_timeout_sec_ = 5;
    unsigned int keep_alive_timeout_sec_ = 5;

    // Concurrent-call cap: counts tools/call, resources/read and prompts/get
    // requests running at the same time over Streamable HTTP. 0 = unlimited.
    // The counter is only ever touched on the admission path in
    // handle_mcp_post, so a stalled call holds its slot until it returns.
    unsigned int max_concurrent_calls_ = 32;
    std::atomic<size_t> concurrent_calls_{0};
    // Source of the per-POST keys of modern HTTP requests.
    std::atomic<std::uint64_t> modern_http_seq_{0};
    // Copied from the configuration in the constructor and read-only after:
    // era routing and the cache hints on modern results.
    protocol_eras protocol_eras_{protocol_eras::both};
    std::int64_t cache_ttl_ms_{0};
    std::string cache_scope_{"private"};
    std::unordered_map<std::string, configuration::cache_override> cache_overrides_;

    // Try to take a concurrent-call slot. Returns true if one was taken; the
    // caller must release it (see call_slot_guard in the .cpp) on every exit.
    bool try_acquire_call_slot();

    // Streamed-reply routing: a POST whose params._meta carries a
    // progressToken replies with text/event-stream instead of application/json.
    // The request's stream is registered here while it runs, so progress
    // notifications and context logs find it. Keys: "t:" + progress token
    // (progress notifications) and "i:" + request id (context logs), the
    // same id keying process_request uses for in-flight tracking.
    //
    // stream_routes_mutex_ is a leaf lock: it is never taken under mutex_
    // and never held while calling event_dispatcher or writing to a socket.
    // Lookups copy the shared_ptr out and release before any delivery.
    std::map<std::string, std::map<std::string, std::shared_ptr<event_dispatcher>>>
        stream_routes_;
    mutable std::mutex stream_routes_mutex_;

    enum class stream_route_result { ok, duplicate_token, stopping };

    // Register a streamed request's routes. Refuses with duplicate_token
    // when the session already routes that progress token (a second request
    // must not steal or share the route) and with stopping while the server
    // is going down — reading running_ under this lock is what closes the
    // stop race: stop_impl() stores running_ = false before taking it, so a
    // registration that acquires the lock after the sweep necessarily sees
    // false.
    stream_route_result register_stream_route(const std::string& session_id,
                                              const std::string& token_key,
                                              const std::string& id_key,
                                              const std::shared_ptr<event_dispatcher>& stream);
    // Remove a streamed request's routes. The id key is only removed when
    // it still points at this request's stream: a colliding request id keeps
    // the route of the request that claimed it first (process_request
    // refuses the colliding id anyway).
    void unregister_stream_route(const std::string& session_id,
                                 const std::string& token_key,
                                 const std::string& id_key,
                                 const std::shared_ptr<event_dispatcher>& stream);
    // The stream a progress token / context log routes to, or nullptr.
    std::shared_ptr<event_dispatcher> find_stream_route(const std::string& session_id,
                                                        const std::string& key) const;

    // Legacy HTTP+SSE transport (2024-11-05)
    void handle_sse(const httplib::Request& req, httplib::Response& res);
    void handle_jsonrpc(const httplib::Request& req, httplib::Response& res);

    // Streamable HTTP transport (2025-03-26)
    void handle_mcp_post(const httplib::Request& req, httplib::Response& res);
    void handle_mcp_get(const httplib::Request& req, httplib::Response& res);
    void handle_mcp_delete(const httplib::Request& req, httplib::Response& res);

    // One open subscriptions/listen stream. Everything but id, principal,
    // final_messages and the filter changes under subscriptions_mutex_.
    struct subscription {
        json id;                 // the listen request id, as sent
        std::string principal;   // empty: no per-principal bound
        bool tools_changed = false;
        bool prompts_changed = false;
        bool resources_changed = false;
        std::set<std::string> resource_uris;
        // Serialized messages waiting to be written, oldest first. The
        // acknowledgment is the first one ever queued.
        std::deque<std::string> queue;
        // The messages that close the stream from the server side, built
        // when the subscription opens.
        std::vector<std::string> final_messages;
        bool ack_unsent = true;
        // Written by the stdio writer thread instead of an HTTP worker.
        bool stdio = false;
        // The final messages are queued: nothing more is accepted.
        bool ending = false;
        std::condition_variable cv;
    };

    // subscriptions_mutex_ is a leaf lock: nothing else is locked and
    // nothing is written while it is held.
    mutable std::mutex subscriptions_mutex_;
    std::vector<std::shared_ptr<subscription>> subscriptions_;
    unsigned int max_subscriptions_ = 16;
    unsigned int max_subscriptions_per_principal_ = 4;
    size_t max_subscription_queue_ = 256;
    size_t max_resource_subscriptions_ = 256;
    // How long an idle listen stream waits before a keepalive comment.
    // A member only so tests can shorten it.
    std::atomic<int> listen_keepalive_ms_{MCP_SSE_KEEPALIVE_MS};

    // requestState protection; set in the constructor, read-only afterwards.
    std::shared_ptr<mcp::request_state_codec> request_state_codec_;
    unsigned int request_state_ttl_sec_ = 600;
    size_t max_request_state_bytes_ = 64 * 1024;
    // The clock expiry is measured by; wall clock, so that servers sharing a
    // key agree. A test replaces it before the first request.
    std::function<std::chrono::system_clock::time_point()> state_clock_ = [] {
        return std::chrono::system_clock::now();
    };
    std::int64_t state_now() const;

    // The capabilities a modern client is told: the configured ones plus
    // the listChanged and subscribe flags for what the server serves.
    static json modern_capabilities(const registry& reg);

    struct listen_outcome {
        std::shared_ptr<subscription> opened;
        json error;          // the error response when nothing was opened
        bool busy = false;   // refused for a bound or because of shutdown
    };

    // Validate a listen request and open its subscription, with the
    // acknowledgment queued.
    listen_outcome open_subscription(const request& req,
                                     const std::string& principal,
                                     bool stdio);
    // Forget a subscription whose stream is gone.
    void close_subscription(const std::shared_ptr<subscription>& sub);
    // Queue a notification on every subscription that wants it. A full
    // queue ends that subscription. uri is added to the params when set.
    void publish(const char* method, const std::string* uri,
                 const std::function<bool(const subscription&)>& wanted);
    // Queue the closing messages. Caller holds subscriptions_mutex_.
    static void end_subscription(subscription& sub);
    // Queue the closing messages of every subscription, for stop().
    void end_all_subscriptions();

    // The stdio half of subscriptions/listen: no worker waits on a stream.
    // One thread, started with the first listen, writes what the stdio
    // subscriptions queue, so neither the reader nor a publisher blocks on
    // a client that reads slowly.
    void stdio_listen_writer();
    // notifications/cancelled for a listen id: the subscription goes and
    // nothing more is written for it. False when no listen has that id.
    // Caller holds mutex_.
    bool cancel_stdio_subscription(const json& id);
    // EOF: the client is gone, so the subscriptions go silently.
    void drop_stdio_subscriptions();
    void join_stdio_listen_writer();
    // Started and joined by the start_stdio() thread only.
    std::thread stdio_listen_thread_;
    std::condition_variable stdio_listen_cv_;
    bool stdio_listen_stop_ = false;  // guarded by subscriptions_mutex_

    // The HTTP half of subscriptions/listen.
    void dispatch_listen(const request& req, const std::string& principal,
                         httplib::Response& res);
    bool write_listen_stream(const std::shared_ptr<subscription>& sub,
                             httplib::DataSink& sink);

    // True when this request's reply streams: params._meta carries a
    // progressToken, or the request is modern (the configured eras allow
    // it) and carries a logLevel, AND the client's Accept header accepts
    // text/event-stream. This is the single decision point for the trigger.
    bool wants_streamed_reply(const request& req, const std::string& accept) const;

    // Streamed half of handle_mcp_post's final branch: cap, route
    // registration, pool dispatch and the chunked reply provider. Every
    // refusal happens before any byte of the stream starts.
    void dispatch_streamed_call(const request& mcp_req,
                                const std::string& session_id,
                                const std::string& remote_addr,
                                const json& body,
                                httplib::Response& res,
                                const std::string& principal = {},
                                const detail::state_caller& caller = {},
                                const std::shared_ptr<void>& busy = {});

    // Returns a (status, message) pair if the request must be rejected, or
    // empty string in .second if the header is acceptable. Missing header is
    // treated as the legacy 2025-03-26 client (per spec compat note).
    std::pair<int, std::string>
    validate_protocol_version_header(const httplib::Request& req,
                                     const std::string& session_id) const;

    // Pre-routing gate for every request (including OPTIONS and the static
    // files of set_mount_point): refuses a bad Host or Origin with 403 and a
    // JSON-RPC error body before any route runs. Returns Handled once a
    // refusal was written, Unhandled otherwise.
    httplib::Server::HandlerResponse guard_request(const httplib::Request& req,
                                                   httplib::Response& res) const;

    // Returns true if the request's Host header is allowed under
    // configuration::allowed_hosts (see that field for the rules).
    bool host_is_allowed(const httplib::Request& req) const;

    // Returns true if the request's Origin header is allowed: absent for
    // non-browser clients, any Origin under "*", an exact match against a
    // non-empty allowlist, or -- with an empty allowlist -- a loopback
    // Origin on a loopback bind.
    bool origin_is_allowed(const httplib::Request& req) const;

    // Sets CORS response headers, but only for a request whose Origin the
    // rules allow: "*" when the allowlist contains "*", otherwise the
    // request's Origin with "Vary: Origin". A request without an Origin
    // gets no CORS headers.
    void set_cors_headers(const httplib::Request& req,
                          httplib::Response& res,
                          const std::string& methods,
                          bool modern_response = false) const;

    // The outcome of authorize_request: the auth decision plus the opaque
    // binding key the session will be bound to (empty when no auth handler is
    // configured, or when the request was rejected).
    struct authorization {
        auth_result result;
        std::string binding_key;
    };

    // Authorize a request if an auth handler is configured, and derive the
    // binding key for the session it belongs to.
    authorization authorize_request(const httplib::Request& req,
                                    const std::string& session_id) const;
    void reject_authorization(httplib::Response& res,
                              const auth_result& result) const;

    // Who a state is bound to for a request with this authorization.
    detail::state_caller caller_of(const authorization& auth) const;

    // The legacy session-based half of handle_mcp_post, after the shared
    // checks (auth, Content-Type, Accept, parsing) ran there.
    void post_legacy(const httplib::Request& req, httplib::Response& res,
                     const json& body, std::string session_id,
                     const authorization& authorization);

    // The 2026-07-28 half: stateless, header-validated, no Mcp-Session-Id.
    void post_modern(const httplib::Request& req, httplib::Response& res,
                     const json& body, const authorization& authorization);

    // Which path a POST takes (see handle_mcp_post). refuse_initialize and
    // header_required are the modern-era refusals of unmarked requests.
    enum class post_path { legacy, modern, refuse_initialize, header_required };
    post_path classify_post(const std::string& header_version, const json& body) const;

    // One key per modern POST: stands in for the session id wherever the
    // per-request bookkeeping is keyed. Never a valid session id.
    static std::string modern_http_key(std::uint64_t n);

    // The error response for a modern request whose _meta is malformed
    // (missing clientCapabilities, bad clientInfo or logLevel); null json
    // when the _meta is fine.
    json modern_meta_error(const request& req, const json& meta) const;

    // Scans a tool's input schema for x-mcp-header annotations: fills out
    // and returns "" when every annotation is valid, else a reason.
    static std::string scan_mirrored_params(const json& schema,
                                            std::vector<mirrored_param>& out);

    // Checks one mirrored argument of a tools/call against the request's
    // Mcp-Param-* header; returns "" when they agree, else a reason.
    static std::string check_mirrored_param(const httplib::Request& req,
                                            const mirrored_param& param,
                                            const json& arguments);

    // True when a method handler is registered for the method.
    bool has_method_handler(const std::string& method) const;

    // Drops the legacy-only response headers a shared prologue set.
    void make_response_modern(httplib::Response& res) const;

    // True when the session has no binding of its own, or its binding matches
    // the presented key. Caller must hold mutex_.
    bool session_binding_matches(const std::string& session_id,
                                 const std::string& binding_key) const;

    // Parse a single JSON-RPC message from JSON
    request parse_jsonrpc_message(const json& j) const;

    // Send a JSON-RPC message to a client
    void send_jsonrpc(const std::string& session_id, const json& message);

    // Delivery half of send_jsonrpc() with the dispatcher already resolved.
    // Broadcasts snapshot (session, dispatcher) pairs under mutex_ and call
    // this outside the lock, so one stalled session cannot hold up the others.
    void deliver_jsonrpc(const std::string& session_id,
                         const std::shared_ptr<event_dispatcher>& dispatcher,
                         const json& message);

    // True when the session's configured log level admits this level
    // (default "warning"). Shared by send_log()'s two forms.
    bool log_level_allowed(const std::string& session_id, const std::string& level) const;
    
    // Process a JSON-RPC request. A transport that must not send a reply for
    // a cancelled request (stdio, for modern requests) passes reply_suppressed:
    // it is set when the request was cancelled by the time its handler
    // returned, and the transport then writes nothing. HTTP passes nothing.
    json process_request(const request& req,
                         const std::string& session_id,
                         const std::string& remote_addr = "",
                         const std::string& principal = "",
                         bool* reply_suppressed = nullptr,
                         const detail::state_caller& caller = {});

    // Serve a request carrying the modern per-request _meta, statelessly:
    // no initialize gate, no session lookup and no session state. The
    // in-flight entry is per-request bookkeeping keyed by the transport id
    // (so duplicate ids and cancellation keep working); it is gone when the
    // request ends.
    json serve_modern_request(const request& req,
                              const json& meta,
                              const std::string& session_id,
                              const std::string& remote_addr,
                              const std::string& principal = "",
                              bool* reply_suppressed = nullptr,
                              const detail::state_caller& caller = {});

    // The finisher every modern result passes through: adds the resultType
    // default, merges the server info into _meta without clobbering anything
    // a handler put there, and adds the cache hints on the cacheable
    // methods: none on input_required, and on a retried request, whose result
    // depends on the client's answers, only ones that forbid caching it.
    // Legacy results never come through here.
    json finish_modern_result(const std::string& method, json result,
                              bool retry = false) const;

    // Before the handler of a request that may ask for input: checks what a
    // retried request carries and fills the context with it. Throws
    // mcp_exception(invalid_params).
    void accept_retry(const json& params, request_context& ctx,
                      const std::string& method,
                      const detail::state_caller& caller) const;

    // The input_required result for what a handler threw. Throws
    // mcp_exception when it cannot or must not be sent.
    json make_input_required_result(const input_required& asked,
                                    const request& req,
                                    const request_context& ctx,
                                    const detail::state_caller& caller) const;

    // The disconnect twin of notifications/cancelled: marks a request
    // cancelled, but only while it is still in flight. A streamed reply
    // whose provider found the peer gone uses this to wind the handler
    // down; a session close erases the in-flight entry first, so marking
    // after a close is a no-op.
    void mark_request_cancelled(const std::string& session_id,
                                const std::string& request_id);
    
    // Handle initialization request
    json handle_initialize(const request& req,
                           const std::string& session_id,
                           const std::string& remote_addr = "");
    
    // Check if a session is initialized
    bool is_session_initialized(const std::string& session_id) const;

    // True once handle_initialize has recorded this session's client info
    bool session_has_client_info(const std::string& session_id) const;
    
    // Set session initialization status
    void set_session_initialized(const std::string& session_id, bool initialized);

    // Generate a random session ID
    std::string generate_session_id() const;

    // Assemble the request_context for a request arriving on a legacy session.
    // Takes mutex_ internally.
    request_context make_request_context(const request& req,
                                         const std::string& session_id,
                                         const std::string& remote_addr) const;

    // Assemble the request_context for a modern request: filled from the
    // request's own _meta only. Never reads session state, so it must not
    // be used for requests on legacy sessions.
    request_context make_modern_context(const request& req,
                                        const json& meta,
                                        const std::string& session_id,
                                        const std::string& remote_addr,
                                        const std::string& principal = "") const;

    // Adapt a legacy (params, session_id) handler onto the context form.
    static context_method_handler adapt_legacy(method_handler handler) {
        return [handler = std::move(handler)](const json& params,
                                              const request_context& ctx) -> json {
            return handler(params, ctx.session_id);
        };
    }
    
    // Auxiliary function to create an async handler from a regular handler
    template<typename F>
    std::function<std::future<json>(const json&, const std::string&)> make_async_handler(F&& handler) {
        return [handler = std::forward<F>(handler)](const json& params, const std::string& session_id) -> std::future<json> {
            return std::async(std::launch::async, [handler, params, session_id]() -> json {
                return handler(params, session_id);
            });
        };
    }

    // Helper class to simplify lock management
    class auto_lock {
    public:
        explicit auto_lock(std::mutex& mutex) : lock_(mutex) {}
    private:
        std::lock_guard<std::mutex> lock_;
    };
    
    // Get auto lock
    auto_lock get_lock() const {
        return auto_lock(mutex_);
    }

    // Running method requests and whether each was cancelled (session_id ->
    // request id -> cancelled). Entries live only while their handler runs.
    std::map<std::string, std::map<std::string, bool>> in_flight_requests_;

    // Session management and maintenance
    void start_maintenance_thread();
    void stop_maintenance_thread();
    void check_inactive_sessions();

    std::mutex maintenance_mutex_;
    std::condition_variable maintenance_cond_;
    std::unique_ptr<std::thread> maintenance_thread_;
    bool maintenance_thread_run_ = false;

    // Stdio transport (newline-delimited JSON-RPC)
    void start_stdio_impl(int in_fd, int out_fd);
    void stdio_handle_frame(const std::string& line);
    void stdio_write_line(const std::string& payload);
    void stdio_write_error(const json& id, error_code code, const std::string& message);
    // True when the stdio process is a legacy-initialized session (the
    // client answered initialize and sent notifications/initialized): the
    // only state in which server requests and session-addressed
    // notifications may be written to the client.
    bool stdio_legacy_active() const;
    // Writes a notification that belongs to one in-flight modern request.
    void stdio_write_request_scoped(const json& request_id, const json& message);
    // True when a cancel already landed for this stdio request while it was
    // queued. Caller holds mutex_.
    bool stdio_pre_cancelled(const std::string& session_id,
                             const std::string& rid) const;
    // Stdio requests read and not yet completed (queued or running), keyed
    // by request id; the value is "cancelled". Bounded by the queue size
    // plus the running tasks. Guarded by mutex_.
    std::map<std::string, bool> stdio_pending_;
    // Wakes the stdio reader so start_stdio() returns promptly on stop().
    void stdio_signal_stop();
    // True when another session may be admitted. The stdio pseudo-session is
    // excluded: it lives as long as the transport and cannot be replaced, so
    // admitting it must not shrink the room left for other sessions. Caller
    // must hold mutex_.
    bool session_capacity_available() const;

    // Fixed id of the stdio pseudo-session; also doubles as its remote
    // address in get_sessions().
    std::string stdio_session_id_ = "stdio";
    // True from the admission until the transport has torn down.
    std::atomic<bool> stdio_active_{false};
    // Set by stop() before it writes to the self-pipe. The reader checks it
    // each bounded poll round, so a stop that beats the pipe setup still lands.
    std::atomic<bool> stdio_stop_requested_{false};
    // Set once start_stdio has been admitted: a server object serves the
    // stdio transport at most once. Atomic so the early fast-path check in
    // start_stdio_impl is a defined read; admission re-checks it under
    // stdio_stop_pipe_mutex_ before retrieving the single-use future.
    std::atomic<bool> stdio_used_{false};
    // Self-pipe for stop(): one byte written to wake the reader out of its
    // poll. The mutex guards close/write, which race at teardown.
    int stdio_stop_pipe_[2] = {-1, -1};
    std::mutex stdio_stop_pipe_mutex_;
    // start_stdio() fulfils this promise once it has fully returned, so
    // stop() can wait for the transport to be gone before closing sessions.
    std::promise<void> stdio_done_promise_;
    std::shared_future<void> stdio_done_;
    // Serialises whole-line writes to the output fd. dead latches on the
    // first write error (e.g. EPIPE) or at teardown: nothing writes after.
    std::mutex stdio_writer_mutex_;
    int stdio_out_fd_ = -1;
    bool stdio_writer_dead_ = false;

    // Session cleanup handler
    std::map<std::string, session_cleanup_handler> session_cleanup_handler_;
    // One map holds both handler kinds: the one-argument form is adapted to
    // the principal-aware signature at registration, so re-registering a key
    // replaces the previous handler whichever kind it was.
    std::map<std::string, session_open_principal_handler> session_open_handler_;

    // Close session
    // only_if_idle: expiry's variant, which leaves the session alone if it has
    // a request in flight or was active within session_timeout_.
    void close_session(const std::string& session_id, bool only_if_idle = false);
};

} // namespace mcp

#endif // MCP_SERVER_H
