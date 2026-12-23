/**
 * @file server_test_access.h
 * @brief Friend-based access to server internals for tests.
 *
 * Defined once, here: every test translation unit that needs it includes
 * this header. A second definition in another translation unit would be an
 * ODR violation.
 */

#ifndef MCP_SERVER_TEST_ACCESS_H
#define MCP_SERVER_TEST_ACCESS_H

#include <future>
#include <memory>
#include <vector>

#include "mcp_server.h"

namespace mcp {
// Inspect retained ownership without adding a public diagnostic API.
struct server_test_access {
    static std::vector<std::shared_future<void>> heartbeat_completions(server &srv) {
        std::lock_guard<std::mutex> lock(srv.mutex_);
        std::vector<std::shared_future<void>> out;
        for (const auto &entry : srv.sse_threads_)
            out.push_back(entry.second.finished);
        return out;
    }
    static size_t heartbeat_count(server &srv) {
        std::lock_guard<std::mutex> lock(srv.mutex_);
        return srv.sse_threads_.size();
    }
    static std::shared_ptr<event_dispatcher> dispatcher(server &srv, const std::string &sid) {
        std::lock_guard<std::mutex> lock(srv.mutex_);
        return srv.session_dispatchers_.at(sid);
    }
    // Queued-but-unsent events for a session; 0 when the session is gone.
    static size_t queued_events(server &srv, const std::string &sid) {
        std::shared_ptr<event_dispatcher> disp;
        {
            std::lock_guard<std::mutex> lock(srv.mutex_);
            auto it = srv.session_dispatchers_.find(sid);
            if (it == srv.session_dispatchers_.end()) return 0;
            disp = it->second;
        }
        return disp ? disp->queue_size() : 0;
    }
    // Socket timeout members: written once in the constructor, read-only
    // afterwards, so no lock is needed here.
    static unsigned int read_timeout_sec(server &srv) {
        return srv.read_timeout_sec_;
    }
    static unsigned int write_timeout_sec(server &srv) {
        return srv.write_timeout_sec_;
    }
    static unsigned int keep_alive_timeout_sec(server &srv) {
        return srv.keep_alive_timeout_sec_;
    }
    static json process(server &srv, const request &req, const std::string &sid) {
        return srv.process_request(req, sid);
    }
    // A request as a transport hands it in for an authenticated caller.
    static json process_as(server &srv, const request &req,
                           const detail::state_caller &caller) {
        return srv.process_request(req, "", "", "", nullptr, caller);
    }
    static void set_state_clock(
        server &srv, std::function<std::chrono::system_clock::time_point()> clock) {
        srv.state_clock_ = std::move(clock);
    }
    static size_t log_level_entries(server &srv) {
        std::lock_guard<std::mutex> lock(srv.mutex_);
        return srv.session_log_levels_.size();
    }
    // In-flight bookkeeping for one transport id. The modern path keys its
    // per-request entries here too (E1); after a request completes the
    // table holds no entry for it, which is what the no-state tests assert.
    static size_t in_flight_entries(server &srv, const std::string &sid) {
        std::lock_guard<std::mutex> lock(srv.mutex_);
        auto it = srv.in_flight_requests_.find(sid);
        return it == srv.in_flight_requests_.end() ? 0 : it->second.size();
    }
    // The streamed-reply decision point (P09), exposed for the stage 8
    // logLevel trigger test.
    static bool wants_streamed_reply(server &srv, const request &req,
                                     const std::string &accept) {
        return srv.wants_streamed_reply(req, accept);
    }
    static bool wait_for_stop_completion(server &srv) {
        std::unique_lock<std::mutex> lock(srv.stop_mutex_);
        return srv.stop_cv_.wait_for(lock, std::chrono::seconds(3),
                                     [&] { return !srv.stop_in_progress_; });
    }

    // Stdio transport internals.
    static bool capacity_available(server &srv) {
        std::lock_guard<std::mutex> lock(srv.mutex_);
        return srv.session_capacity_available();
    }
    static void insert_test_dispatcher(server &srv, const std::string &sid) {
        std::lock_guard<std::mutex> lock(srv.mutex_);
        srv.session_dispatchers_[sid] = std::make_shared<event_dispatcher>();
    }
    static bool stdio_active(server &srv) {
        return srv.stdio_active_.load();
    }
    static size_t dispatcher_count(server &srv) {
        std::lock_guard<std::mutex> lock(srv.mutex_);
        return srv.session_dispatchers_.size();
    }
    // Every in-flight entry across all transport ids, and every registered
    // stream route: the modern HTTP path keys both under a per-POST key and
    // must leave neither behind.
    static size_t in_flight_total(server &srv) {
        std::lock_guard<std::mutex> lock(srv.mutex_);
        size_t n = 0;
        for (const auto &entry : srv.in_flight_requests_) n += entry.second.size();
        return n;
    }
    static size_t stream_route_total(server &srv) {
        std::lock_guard<std::mutex> lock(srv.stream_routes_mutex_);
        size_t n = 0;
        for (const auto &entry : srv.stream_routes_) n += entry.second.size();
        return n;
    }
    // Stdio requests read but not yet completed (queued or running).
    static size_t stdio_pending_total(server &srv) {
        std::lock_guard<std::mutex> lock(srv.mutex_);
        return srv.stdio_pending_.size();
    }
    // True when a cancel has landed on the pending record of this stdio
    // request id (as its JSON dump, e.g. json(2).dump()).
    static bool stdio_pending_cancelled(server &srv, const std::string &rid) {
        std::lock_guard<std::mutex> lock(srv.mutex_);
        auto it = srv.stdio_pending_.find(rid);
        return it != srv.stdio_pending_.end() && it->second;
    }
    // The concurrent-call cap counter: how many calls are admitted right
    // now. Atomic, so no lock needed.
    static size_t active_call_slots(server &srv) {
        return srv.concurrent_calls_.load();
    }
    // Open subscriptions/listen streams.
    static size_t subscription_count(server &srv) {
        std::lock_guard<std::mutex> lock(srv.subscriptions_mutex_);
        return srv.subscriptions_.size();
    }
    // Applies to streams opened after the call.
    static void set_listen_keepalive_ms(server &srv, int ms) {
        srv.listen_keepalive_ms_ = ms;
    }
};
} // namespace mcp

#endif // MCP_SERVER_TEST_ACCESS_H