/**
 * @file mcp_server_sessions.cpp
 * @brief Session state, expiry and the maintenance thread.
 */

#include "mcp_server_internal.h"

#include <array>
#include <iomanip>
#include <random>
#include <sstream>

namespace mcp {

using namespace detail;

void server::touch_session(const std::string& session_id, const std::string& remote_addr) {
    if (session_id.empty()) {
        return;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = session_clients_.find(session_id);
    if (it == session_clients_.end()) {
        return; // not initialized yet; identity arrives with initialize
    }
    it->second.last_seen_unix = unix_now();
    if (!remote_addr.empty()) {
        it->second.remote_addr = remote_addr;
    }
}

std::vector<session_info> server::get_sessions() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<session_info> out;
    out.reserve(session_clients_.size());
    for (const auto& entry : session_clients_) {
        out.push_back(entry.second);
    }
    return out;
}

std::vector<std::string> server::get_active_sessions() const {
    std::vector<std::string> sessions;
    std::lock_guard<std::mutex> lock(mutex_);
    for (const auto& [sid, initialized] : session_initialized_) {
        if (initialized) {
            sessions.push_back(sid);
        }
    }
    return sessions;
}

bool server::is_session_alive(const std::string& session_id) const {
    if (session_id.empty()) {
        return false;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    return session_clients_.count(session_id) > 0;
}

std::string server::session_protocol_version(const std::string& session_id) const {
    if (session_id.empty()) {
        return "";
    }
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = session_protocol_versions_.find(session_id);
    return it != session_protocol_versions_.end() ? it->second : "";
}

bool server::is_session_initialized(const std::string& session_id) const {
    // Check if session ID is valid
    if (session_id.empty()) {
        return false;
    }
    
    try {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = session_initialized_.find(session_id);
        return (it != session_initialized_.end() && it->second);
    } catch (const std::exception& e) {
        LOG_ERROR("Exception checking if session is initialized: ", log_safe(e.what()));
        return false;
    }
}

bool server::session_has_client_info(const std::string& session_id) const {
    // handle_initialize records the client entry the moment it accepts an
    // initialize, before notifications/initialized arrives. So the entry's
    // presence is the signal that an initialize already ran for this session,
    // even when the session never sent the notification.
    if (session_id.empty()) {
        return false;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    return session_clients_.find(session_id) != session_clients_.end();
}

void server::set_session_initialized(const std::string& session_id, bool initialized) {
    // Check if session ID is valid
    if (session_id.empty()) {
        LOG_WARNING("Cannot set initialization state for empty session_id");
        return;
    }

    try {
        std::lock_guard<std::mutex> lock(mutex_);
        // Check if session still exists (either SSE or HTTP mode)
        auto it = session_dispatchers_.find(session_id);
        bool has_dispatcher = (it != session_dispatchers_.end());

        // Both transports reserve a dispatcher. Never resurrect state after
        // a concurrent deletion or shutdown removed it.
        if (!has_dispatcher) {
            return;
        }

        session_initialized_[session_id] = initialized;
    } catch (const std::exception& e) {
        LOG_ERROR("Exception setting session initialization state: ", log_safe(e.what()));
    }
}

std::string server::generate_session_id() const {
    std::array<unsigned char, 16> bytes{};
#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
    arc4random_buf(bytes.data(), bytes.size());
#else
    std::random_device rd;
    for (auto& byte : bytes) {
        byte = static_cast<unsigned char>(rd() & 0xff);
    }
#endif

    // RFC 4122 version 4 UUID bits.
    bytes[6] = static_cast<unsigned char>((bytes[6] & 0x0f) | 0x40);
    bytes[8] = static_cast<unsigned char>((bytes[8] & 0x3f) | 0x80);

    std::stringstream ss;
    ss << std::hex << std::setfill('0');
    for (size_t i = 0; i < bytes.size(); ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) {
            ss << "-";
        }
        ss << std::setw(2) << static_cast<int>(bytes[i]);
    }

    return ss.str();
}

void server::start_maintenance_thread() {
    // Reap completed heartbeat threads even when session expiry is disabled.
    std::lock_guard<std::mutex> lock(maintenance_mutex_);
    if (maintenance_thread_run_) {
        return;
    }

    maintenance_thread_run_ = true;
    maintenance_thread_ = std::make_unique<std::thread>([this]() {
        server_thread_scope scope(this);
        const auto check_interval =
            std::chrono::seconds(1);
        while (true) {
            // Reclaim completed threads promptly, including with expiry disabled.
            std::unique_lock<std::mutex> lock(maintenance_mutex_);
            auto should_exit = maintenance_cond_.wait_for(lock, check_interval, [this] {
                return !maintenance_thread_run_;
            });
            if (should_exit) {
                LOG_INFO("Maintenance thread exiting");
                return;
            }
            lock.unlock();

            try {
                check_inactive_sessions();
                reap_finished_sse_threads();
            } catch (const std::exception& e) {
                LOG_ERROR("Exception in maintenance thread: ", log_safe(e.what()));
            } catch (...) {
                LOG_ERROR("Unknown exception in maintenance thread");
            }
        }
    });
}

void server::stop_maintenance_thread() {
    std::unique_ptr<std::thread> thread_to_join;
    {
        std::lock_guard<std::mutex> lock(maintenance_mutex_);
        maintenance_thread_run_ = false;
        thread_to_join = std::move(maintenance_thread_);
    }

    maintenance_cond_.notify_one();

    if (thread_to_join && thread_to_join->joinable()) {
        try {
            thread_to_join->join();
        } catch (const std::exception& e) {
            LOG_ERROR("Failed to join maintenance thread: ", log_safe(e.what()));
        }
    }
}

void server::check_inactive_sessions() {
    if (!running_ || session_timeout_ == 0) return;

    const auto timeout = std::chrono::seconds(session_timeout_);
    
    std::vector<std::string> sessions_to_close;
    
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& [session_id, dispatcher] : session_dispatchers_) {
            // The stdio session lives as long as the transport does: an idle
            // stdin must not expire it.
            if (session_id == stdio_session_id_) {
                continue;
            }
            if (dispatcher->idle_longer_than(timeout)) {
                // Exceeded idle time limit
                sessions_to_close.push_back(session_id);
            }
        }
    }
    
    // Close inactive sessions
    for (const auto& session_id : sessions_to_close) {
        // A request may have arrived since the scan: check again while closing.
        close_session(session_id, true);
    }
}

bool server::session_capacity_available() const {
    // Caller holds mutex_. The stdio pseudo-session does not count against
    // max_sessions: it exists for the lifetime of the transport and cannot
    // be replaced, so admitting it must not shrink the room left for other
    // sessions.
    if (max_sessions_ == 0) {
        return true;
    }
    size_t used = session_dispatchers_.size();
    if (session_dispatchers_.find(stdio_session_id_) != session_dispatchers_.end()) {
        --used;
    }
    return used < max_sessions_;
}

void server::close_session(const std::string& session_id, bool only_if_idle) {
    // Snapshot state under lock. Idempotent: second concurrent caller finds
    // nothing to clean up and returns silently. Thread ownership stays in
    // sse_threads_ so server::stop() can join on shutdown.
    std::shared_ptr<event_dispatcher> dispatcher_to_close;
    std::map<std::string, session_cleanup_handler> cleanup_handlers_copy;

    {
        std::lock_guard<std::mutex> lock(mutex_);

        auto dispatcher_it = session_dispatchers_.find(session_id);
        if (dispatcher_it == session_dispatchers_.end()) {
            // Already cleaned up by another caller — nothing to do.
            return;
        }
        // Requests pin their session under mutex_, so none can slip in between
        // this check and the removal below.
        if (only_if_idle) {
            if (!dispatcher_it->second->idle_longer_than(
                    std::chrono::seconds(session_timeout_))) {
                return;
            }
            LOG_INFO("Closing inactive session: ", log_session(session_id));
        }

        dispatcher_to_close = dispatcher_it->second;
        session_dispatchers_.erase(dispatcher_it);

        session_initialized_.erase(session_id);
        session_protocol_versions_.erase(session_id);
        session_clients_.erase(session_id);
        session_bindings_.erase(session_id);
        session_log_levels_.erase(session_id);
        in_flight_requests_.erase(session_id);
        // Copy cleanup handlers so we can invoke them without holding the lock.
        cleanup_handlers_copy = session_cleanup_handler_;
    }

    // Take this session's streamed routes out of the routing table and close
    // them outside the locks: a streamed call whose session goes away
    // mid-call must not leak its route or its dispatcher. The in-flight
    // entry was erased above, so a provider waking on one of these closes
    // finds nothing to cancel — a session close does not cancel a running
    // call, same as before streamed replies. Idempotent: the sweep in
    // stop_impl() has usually already taken the whole table by now.
    std::vector<std::shared_ptr<event_dispatcher>> routes_to_close;
    {
        std::lock_guard<std::mutex> lock(stream_routes_mutex_);
        auto routes_it = stream_routes_.find(session_id);
        if (routes_it != stream_routes_.end()) {
            for (const auto& [key, route] : routes_it->second) {
                (void)key;
                routes_to_close.push_back(route);
            }
            stream_routes_.erase(routes_it);
        }
    }
    for (const auto& route : routes_to_close) {
        // The same stream may sit under both route keys; close() is an
        // idempotent exchange.
        if (route && !route->is_closed()) {
            route->close();
        }
    }

    // Close dispatcher outside the lock so threads waiting in wait_event
    // can wake immediately without contending for mutex_.
    if (dispatcher_to_close && !dispatcher_to_close->is_closed()) {
        dispatcher_to_close->close();
    }

    // Invoke cleanup handlers outside the lock. Handlers may do arbitrary
    // work including callbacks that re-enter the server; holding mutex_
    // would deadlock.
    try {
        for (const auto& [key, handler] : cleanup_handlers_copy) {
            (void)key;
            try {
                handler(session_id);
            } catch (const std::exception& e) {
                LOG_WARNING("Session cleanup handler threw: ", log_session(session_id), ", ",
                            log_safe(e.what()));
            } catch (...) {
                LOG_WARNING("Session cleanup handler threw unknown exception: ", log_session(session_id));
            }
        }
    } catch (...) {
        // Defensive — the inner try/catch should have caught everything.
    }

    // The heartbeat publishes completion after returning from cleanup. The
    // maintenance loop / next SSE admission reaps it; stop() joins the rest.
}

}  // namespace mcp
