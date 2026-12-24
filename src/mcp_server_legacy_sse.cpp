/**
 * @file mcp_server_legacy_sse.cpp
 * @brief The legacy HTTP+SSE transport: /sse and /message.
 */

#include "mcp_server_internal.h"
#include "mcp_mrtr.h"

#include <sstream>

namespace mcp {

using namespace detail;

void server::handle_sse(const httplib::Request& req, httplib::Response& res) {
    set_cors_headers(req, res, "GET, OPTIONS");

    const auto authorization = authorize_request(req, "");
    if (authorization.result.status != auth_status::authorized) {
        reject_authorization(res, authorization.result);
        return;
    }
    // httplib routes HEAD here too, and never runs a HEAD reply's content
    // provider: the session it created would hold its slot with no stream.
    if (req.method == "HEAD") {
        res.set_header("Allow", "GET, OPTIONS");
        set_jsonrpc_error(res, 405, nullptr, error_code::invalid_request, "Method not allowed");
        return;
    }

    reap_finished_sse_threads();

    std::string session_id = generate_session_id();
    std::string session_uri = msg_endpoint_ + "?session_id=" + session_id;
    
    // Setup SSE response headers (set_chunked_content_provider sets Content-Type)
    res.set_header("Cache-Control", "no-cache");
    res.set_header("Connection", "keep-alive");
    // Reverse proxies buffer text/event-stream by default, swallowing
    // keepalives and delaying events until the buffer fills or the stream
    // ends. This header turns proxy buffering off (nginx and friends).
    res.set_header("X-Accel-Buffering", "no");
    
    // Create session-specific event dispatcher
    auto session_dispatcher = std::make_shared<event_dispatcher>();
    
    // Initialize activity time
    session_dispatcher->update_activity();
    
    auto completion = std::make_shared<std::promise<void>>();
    auto finished = completion->get_future().share();
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_ || !session_capacity_available()) {
            res.status = 503;
            res.set_content("{\"error\":\"Server unavailable\"}", "application/json");
            return;
        }
        session_dispatchers_[session_id] = session_dispatcher;
        // Bind the session to the credentials that created it.
        session_bindings_[session_id] = session_binding{authorization.binding_key,
                                                        authorization.result.principal};

        // Create session thread
        auto thread = std::make_unique<std::thread>([this, session_id, session_uri, session_dispatcher, completion]() {
            server_thread_scope scope(this);
            try {
                // Send initial session URI
                if (session_dispatcher->wait_for_close(std::chrono::milliseconds(500))) {
                    completion->set_value();
                    return;
                }
                std::stringstream ss;
                ss << "event: endpoint\r\ndata: " << session_uri << "\r\n\r\n";
                session_dispatcher->send_event(ss.str());
            
                // Update activity time (after sending message)
                session_dispatcher->update_activity();
            
                // Periodic SSE keepalives. Use bare ":" comments rather than a
                // custom "event: heartbeat" so spec-compliant clients ignore them
                // outright; some MCP clients treat unknown event types as
                // protocol violations and tear down the stream, which we saw on
                // the Aurora device producing ~30-55s session lifetimes.
                //
                // Uses an interruptible wait so server::stop() (which calls
                // dispatcher close()) can wake this thread immediately —
                // previously a naked sleep_for(5s) meant stop() had to either
                // wait up to 5s or detach the thread (hazardous: detached thread
                // outlives server and crashes on use-after-free).
                while (running_ && !session_dispatcher->is_closed()) {
                    auto timeout = std::chrono::seconds(5) +
                                   std::chrono::milliseconds(rand() % 500);
                    if (session_dispatcher->wait_for_close(timeout)) {
                        break; // Dispatcher closed — exit cleanly
                    }

                    if (session_dispatcher->is_closed() || !running_) {
                        break;
                    }

                    try {
                        bool sent = session_dispatcher->send_event(":\n\n");
                        if (!sent) {
                            LOG_WARNING("Failed to send keepalive, client may have closed connection: ", log_session(session_id));
                            break;
                        }
                        session_dispatcher->update_activity();
                    } catch (const std::exception& e) {
                        LOG_ERROR("Failed to send keepalive: ", log_safe(e.what()));
                        break;
                    }
                }
            } catch (const std::exception& e) {
                LOG_ERROR("SSE session thread exception: ", log_session(session_id), ", ",
                          log_safe(e.what()));
            }
        
            close_session(session_id);
            completion->set_value();
        });
        sse_threads_.emplace(session_id, sse_thread{std::move(thread), std::move(finished)});
    }
    
    // Setup chunked content provider
    res.set_chunked_content_provider("text/event-stream", [this, session_id, session_dispatcher](size_t /* offset */, httplib::DataSink& sink) {
        try {
            // Check if session is closed - directly get status from dispatcher, reduce lock contention
            if (session_dispatcher->is_closed()) {
                return false;
            }
            
            // Update activity time (received request)
            session_dispatcher->update_activity();
            
            // Wait for event
            bool result = session_dispatcher->wait_event(&sink);
            if (!result) {
                LOG_WARNING("Failed to wait for event, closing connection: ", log_session(session_id));
                
                close_session(session_id);
                
                return false;
            }
            
            // Update activity time (successfully received message)
            session_dispatcher->update_activity();

            return true;
        } catch (const std::exception& e) {
            LOG_ERROR("SSE content provider exception: ", log_safe(e.what()));
            
            close_session(session_id);
            
            return false;
        }
    },
    // The stream is the session, so the session ends however the response does.
    // The provider alone cannot see to that: httplib does not call it again, or
    // at all, once it has noticed that the peer is gone.
    [this, session_id](bool) { close_session(session_id); });
}

void server::handle_jsonrpc(const httplib::Request& req, httplib::Response& res) {
    auto sid_it = req.params.find("session_id");
    std::string session_id = sid_it != req.params.end() ? sid_it->second : "";

    // Setup response headers
    res.set_header("Content-Type", "application/json");
    set_cors_headers(req, res, "POST, OPTIONS");

    const auto authorization = authorize_request(req, session_id);
    if (authorization.result.status != auth_status::authorized) {
        reject_authorization(res, authorization.result);
        return;
    }

    // Same Content-Type gate as /mcp: a cross-site text/plain POST must
    // not reach the JSON-RPC layer. Only POST is routed here, so no Accept
    // check applies (legacy clients predate the streamable requirement).
    if (!content_type_is_json(req.get_header_value("Content-Type"))) {
        set_jsonrpc_error(res, 415, nullptr, error_code::invalid_request,
                          "Content-Type must be application/json");
        return;
    }

    // Handle OPTIONS request (CORS pre-flight)
    if (req.method == "OPTIONS") {
        res.status = 204; // No Content
        return;
    }

    // Update session activity time — but only for the session's own caller:
    // a request whose binding does not match must not extend the idle clock.
    if (!session_id.empty()) {
        std::shared_ptr<event_dispatcher> dispatcher;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto disp_it = session_dispatchers_.find(session_id);
            if (disp_it != session_dispatchers_.end() &&
                session_binding_matches(session_id, authorization.binding_key)) {
                dispatcher = disp_it->second;
            }
        }

        if (dispatcher) {
            dispatcher->update_activity();
        }
    }
    
    // Parse request. The parse failures answer as JSON-RPC errors with a
    // null id, the same shape /mcp gives, instead of a bare {"error":...}
    // body clients cannot parse as JSON-RPC.
    const auto too_deep = nesting_error(req.body);
    if (!too_deep.empty()) {
        set_jsonrpc_error(res, 400, nullptr, error_code::parse_error, too_deep);
        return;
    }
    json req_json;
    try {
        req_json = json::parse(req.body);
    } catch (const json::exception& e) {
        LOG_ERROR("Failed to parse JSON request: ", log_safe(e.what()));
        set_jsonrpc_error(res, 400, nullptr, error_code::parse_error, "Invalid JSON");
        return;
    }

    // A body that is not an object cannot be a JSON-RPC message at all.
    // Refuse it here, before any session logic touches it: below, the ping
    // check indexes into the parsed body, which throws for arrays, strings
    // and numbers (answering 500) and silently reads null as an object.
    if (!req_json.is_object()) {
        set_jsonrpc_error(res, 400, nullptr, error_code::invalid_request,
                          "JSON-RPC message must be an object");
        return;
    }
    
    // Check if the session exists — and belongs to this caller. A mismatched
    // binding is answered exactly like an unknown session.
    std::shared_ptr<event_dispatcher> dispatcher;
    // Keeps the session from expiring until the queued work below is done.
    std::shared_ptr<void> busy;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto disp_it = session_dispatchers_.find(session_id);
        if (disp_it == session_dispatchers_.end() ||
            !session_binding_matches(session_id, authorization.binding_key)) {
            // Handle ping request
            if (req_json["method"] == "ping") {
                res.status = 202;
                res.set_content("Accepted", "text/plain");
                return;
            }
            LOG_ERROR("Session not found: ", log_session(session_id));
            set_jsonrpc_error(res, 404, request_id_or_null(req_json),
                              error_code::invalid_request, "Session not found");
            return;
        }
        dispatcher = disp_it->second;
        busy = event_dispatcher::keep_active(dispatcher);
    }

    // The request passed auth and binding: only now does it count as activity.
    touch_session(session_id, req.remote_addr);

    // An explicit null id is an invalid request; notifications omit id.
    if (req_json.contains("id") && req_json["id"].is_null()) {
        set_jsonrpc_error(res, 400, request_id_or_null(req_json),
                          error_code::invalid_request,
                          "JSON-RPC id must be a string or an integer");
        return;
    }

    // Create request object
    request mcp_req;
    try {
        mcp_req.jsonrpc = req_json["jsonrpc"].get<std::string>();
        if (req_json.contains("id") && !req_json["id"].is_null()) {
            mcp_req.id = req_json["id"];
        }
        mcp_req.method = req_json["method"].get<std::string>();
        if (req_json.contains("params")) {
            mcp_req.params = req_json["params"];
        }
    } catch (const std::exception& e) {
        LOG_ERROR("Failed to create request object: ", log_safe(e.what()));
        res.status = 400;
        res.set_content("{\"error\":\"Invalid request format\"}", "application/json");
        return;
    }
    
    // If it is a notification (no ID), process it directly and return 202 status code
    if (mcp_req.is_notification()) {
        // Process it asynchronously in the thread pool
        try {
            const std::string remote_addr = req.remote_addr;
            thread_pool_.enqueue([this, mcp_req, session_id, remote_addr, busy]() {
                server_thread_scope scope(this);
                if (!running_) {
                    return; // Shutdown drops work that has not started.
                }
                process_request(mcp_req, session_id, remote_addr);
            });
        } catch (const std::exception& e) {
            LOG_WARNING("Failed to enqueue notification: ", log_safe(e.what()));
            res.status = 503;
            res.set_content("{\"error\":\"Server busy\"}", "application/json");
            return;
        }
        
        // Return 202 Accepted
        res.status = 202;
        res.set_content("Accepted", "text/plain");
        return;
    }
    
    // For requests with ID, process it asynchronously in the thread pool and return the result via SSE
    try {
        const std::string remote_addr = req.remote_addr;
        const detail::state_caller caller = caller_of(authorization);
        thread_pool_.enqueue([this, mcp_req, session_id, remote_addr, dispatcher, caller, busy]() {
            server_thread_scope scope(this);
            // Shutdown drops work that has not started: its response can no
            // longer be delivered, and stop() would wait out its side effects.
            if (!running_) {
                return;
            }
            // Process the request
            json response_json = process_request(mcp_req, session_id, remote_addr, "",
                                                 nullptr, caller);

            // Send response via SSE
            std::stringstream ss;
            ss << "event: message\r\ndata: " << wire(response_json) << "\r\n\r\n";
            bool result = dispatcher->send_event(ss.str());

            if (!result) {
                LOG_ERROR("Failed to send response via SSE: session_id=", log_session(session_id));
            }
        });
    } catch (const std::exception& e) {
        LOG_WARNING("Failed to enqueue request: ", log_safe(e.what()));
        res.status = 503;
        res.set_content("{\"error\":\"Server busy\"}", "application/json");
        return;
    }
    
    // Return 202 Accepted
    res.status = 202;
    res.set_content("Accepted", "text/plain");
}

}  // namespace mcp
