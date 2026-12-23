/**
 * @file mcp_server_messaging.cpp
 * @brief Messages the server sends: requests, notifications, logs and progress.
 */

#include "mcp_server_internal.h"

namespace mcp {

using namespace detail;

void server::send_jsonrpc(const std::string& session_id, const json& message) {
    // Check if session ID is valid
    if (session_id.empty()) {
        LOG_WARNING("Cannot send message to empty session_id");
        return;
    }

    // Get session dispatcher
    std::shared_ptr<event_dispatcher> dispatcher;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = session_dispatchers_.find(session_id);
        if (it == session_dispatchers_.end()) {
            LOG_ERROR("Session not found: ", log_session(session_id));
            return;
        }
        dispatcher = it->second;
    }

    deliver_jsonrpc(session_id, dispatcher, message);
}

// Delivery half of send_jsonrpc() with the dispatcher already resolved, so
// broadcasts can snapshot targets under mutex_ and do all queue work outside
// it. A stalled session then blocks only its own stream's writer, not the
// dispatcher mutex shared by every session.
void server::deliver_jsonrpc(const std::string& session_id,
                             const std::shared_ptr<event_dispatcher>& dispatcher,
                             const json& message) {
    // Confirm dispatcher is still valid
    if (!dispatcher || dispatcher->is_closed()) {
        LOG_WARNING("Cannot send to closed session: ", log_session(session_id));
        return;
    }

    // Stdio sink: the pseudo-session has no SSE stream; its replies and
    // notifications go to the output fd as plain JSON lines, serialized as
    // whole lines so concurrent producers cannot interleave partial frames.
    if (session_id == stdio_session_id_) {
        // Everything that arrives here is addressed to the session, not to
        // a request. Only a legacy-initialized process may receive that: a
        // modern client has no session, and the stdio page lists exactly
        // three things the server may write (replies, notifications tied to
        // an in-flight request, subscription notifications), none of which
        // is a server request or an unsolicited notification. Request-scoped
        // output takes stdio_write_request_scoped() instead.
        if (!stdio_legacy_active()) {
            LOG_WARNING("stdio: dropped a server-initiated ",
                        message.contains("id") ? "request" : "notification",
                        " (",
                        log_safe(message.value("method", std::string())),
                        "): the client has not initialized a legacy session");
            return;
        }
        stdio_write_line(wire(message));
        return;
    }

    // Send message
    bool result = dispatcher->send_event(sse_frame(message));

    if (!result) {
        LOG_ERROR("Failed to send message to session: ", log_session(session_id));
    }
}

void server::send_request(const std::string& session_id, const request& req) {
    send_jsonrpc(session_id, req.to_json());
}

void server::broadcast_notification(const request& notification) {
    // Snapshot targets under the lock; delivery happens outside it so one
    // stalled session cannot hold up the others.
    std::vector<std::pair<std::string, std::shared_ptr<event_dispatcher>>> targets;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& [sid, initialized] : session_initialized_) {
            if (initialized) {
                auto it = session_dispatchers_.find(sid);
                targets.emplace_back(
                    sid, it != session_dispatchers_.end() ? it->second : nullptr);
            }
        }
    }
    const json message = notification.to_json();
    for (auto& [sid, dispatcher] : targets) {
        if (!dispatcher) {
            LOG_ERROR("Session not found: ", log_session(sid));
            continue;
        }
        try {
            deliver_jsonrpc(sid, dispatcher, message);
        } catch (...) {
            // Best-effort delivery; don't fail if one session is broken
        }
    }
}

// Log level ordering per MCP spec (syslog severity)
static int log_level_severity(const std::string& level) {
    if (level == "emergency") return 0;
    if (level == "alert") return 1;
    if (level == "critical") return 2;
    if (level == "error") return 3;
    if (level == "warning") return 4;
    if (level == "notice") return 5;
    if (level == "info") return 6;
    if (level == "debug") return 7;
    return 4; // default to warning
}

bool server::log_level_allowed(const std::string& session_id, const std::string& level) const {
    std::string session_level;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = session_log_levels_.find(session_id);
        session_level = (it != session_log_levels_.end()) ? it->second : "warning";
    }
    return log_level_severity(level) <= log_level_severity(session_level);
}

void server::send_log(const std::string& session_id, const std::string& level,
                      const std::string& logger, const json& data) {
    if (!log_level_allowed(session_id, level)) {
        return; // Level too verbose for this session
    }

    json params = {{"level", level}, {"logger", logger}, {"data", data}};
    auto notif = request::create_notification("message");
    notif.params = params;
    send_jsonrpc(session_id, notif.to_json());
}

void server::broadcast_log(const std::string& level, const std::string& logger, const json& data) {
    struct target {
        std::string session_id;
        std::shared_ptr<event_dispatcher> dispatcher;
        int severity; // the session's configured log level, as syslog severity
    };

    // One locked pass snapshots sessions, their dispatchers and their log
    // levels; filtering and delivery happen outside the lock, so a stalled
    // session cannot hold up the others.
    std::vector<target> targets;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& [sid, initialized] : session_initialized_) {
            if (!initialized) {
                continue;
            }
            target t;
            t.session_id = sid;
            auto it = session_dispatchers_.find(sid);
            t.dispatcher = (it != session_dispatchers_.end()) ? it->second : nullptr;
            auto lvl = session_log_levels_.find(sid);
            t.severity = log_level_severity(
                (lvl != session_log_levels_.end()) ? lvl->second : "warning");
            targets.push_back(std::move(t));
        }
    }

    const int wanted = log_level_severity(level);
    json params = {{"level", level}, {"logger", logger}, {"data", data}};
    auto notif = request::create_notification("message");
    notif.params = params;
    const json message = notif.to_json();

    for (auto& t : targets) {
        if (wanted > t.severity) {
            continue; // Level too verbose for this session
        }
        if (!t.dispatcher) {
            LOG_ERROR("Session not found: ", log_session(t.session_id));
            continue;
        }
        try {
            deliver_jsonrpc(t.session_id, t.dispatcher, message);
        } catch (...) {
        }
    }
}

// The notifications/progress message for one progress report, shared by the
// session-id and context forms of send_progress.
static json make_progress_message(const json& progress_token, double progress,
                                  double total, const std::string& message) {
    json params = {
        {"progressToken", progress_token},
        {"progress", progress}
    };
    if (total >= 0) {
        params["total"] = total;
    }
    if (!message.empty()) {
        params["message"] = message;
    }
    auto notif = request::create_notification("progress");
    notif.params = params;
    return notif.to_json();
}

void server::send_progress(const std::string& session_id, const json& progress_token,
                           double progress, double total, const std::string& message) {
    const json message_json =
        make_progress_message(progress_token, progress, total, message);

    // A streamed request's progress rides its POST reply stream, not the
    // session's GET stream. A token with no live route (the request already
    // finished, or it never streamed) keeps today's behaviour: the session
    // stream.
    auto stream = find_stream_route(session_id, "t:" + progress_token.dump());
    if (stream) {
        // No fallback on write failure: the event is dropped, like every
        // other overflow on a dispatcher queue. Falling back to the session
        // stream would duplicate or reorder it.
        stream->send_event(sse_frame(message_json));
        return;
    }
    send_jsonrpc(session_id, message_json);
}

bool server::is_cancelled(const json& request_id, const std::string& session_id) const {
    // A stopping server cancels everything: no notifications/cancelled can
    // still arrive, and stop() waits for these handlers to return.
    if (!running_) {
        return true;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    auto session = in_flight_requests_.find(session_id);
    if (session == in_flight_requests_.end()) {
        return false;
    }
    auto running = session->second.find(request_id.dump());
    return running != session->second.end() && running->second;
}

void server::send_log(const request_context& ctx, const std::string& level,
                      const std::string& logger, const json& data) {
    // A modern request logs only when its _meta asked for logs: without a
    // logLevel the server sends no notifications/message for that request
    // at all, and a present one filters at exactly that level. The session
    // level does not apply — a modern request belongs to no session.
    if (ctx.modern_request) {
        if (!ctx.request_log_level) {
            return;
        }
        if (log_level_severity(level) > log_level_severity(*ctx.request_log_level)) {
            return; // Below the level this request asked for
        }
        json params = {{"level", level}, {"logger", logger}, {"data", data}};
        auto notif = request::create_notification("message");
        notif.params = params;
        // The request's own reply stream first — a streamed reply carries
        // that request's logs — otherwise the transport the request arrived
        // on (stdio writes the line straight out).
        if (!ctx.request_id.is_null()) {
            auto stream = find_stream_route(ctx.session_id, "i:" + ctx.request_id.dump());
            if (stream) {
                stream->send_event(sse_frame(notif.to_json()));
                return;
            }
        }
        if (ctx.session_id == stdio_session_id_) {
            stdio_write_request_scoped(ctx.request_id, notif.to_json());
            return;
        }
        send_jsonrpc(ctx.session_id, notif.to_json());
        return;
    }
    // A streamed request's context logs ride its POST reply stream, with
    // the same level filtering as the session form. The route key is the
    // request id, keyed exactly like in_flight_requests_.
    if (!ctx.request_id.is_null()) {
        auto stream = find_stream_route(ctx.session_id, "i:" + ctx.request_id.dump());
        if (stream) {
            if (!log_level_allowed(ctx.session_id, level)) {
                return; // Level too verbose for this session
            }
            json params = {{"level", level}, {"logger", logger}, {"data", data}};
            auto notif = request::create_notification("message");
            notif.params = params;
            stream->send_event(sse_frame(notif.to_json()));
            return;
        }
    }
    send_log(ctx.session_id, level, logger, data);
}

void server::send_progress(const request_context& ctx, const json& progress_token,
                           double progress, double total, const std::string& message) {
    if (ctx.modern_request && ctx.session_id == stdio_session_id_) {
        // A modern stdio request's progress is tied to that request.
        stdio_write_request_scoped(
            ctx.request_id,
            make_progress_message(progress_token, progress, total, message));
        return;
    }
    send_progress(ctx.session_id, progress_token, progress, total, message);
}

bool server::is_cancelled(const request_context& ctx) const {
    return is_cancelled(ctx.request_id, ctx.session_id);
}

}  // namespace mcp
