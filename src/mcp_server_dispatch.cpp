/**
 * @file mcp_server_dispatch.cpp
 * @brief From a parsed JSON-RPC message to its response: era routing, the
 * initialize handshake, handler calls and 2026-07-28 results.
 */

#include "mcp_server_internal.h"
#include "mcp_mrtr.h"

#include <algorithm>

namespace mcp {

using namespace detail;

namespace {

// The eight syslog levels: the same set logging/setLevel validates, and the
// set the logging page names for the modern _meta logLevel. Anything else
// (including a non-string) is rejected with -32602.
bool is_valid_log_level(const mcp::json& value) {
    if (!value.is_string()) {
        return false;
    }
    const std::string level = value.get<std::string>();
    return level == "debug" || level == "info" || level == "notice" ||
           level == "warning" || level == "error" || level == "critical" ||
           level == "alert" || level == "emergency";
}

}  // namespace

std::string server::nesting_error(const std::string& text) const {
    if (max_json_depth_ == 0 || !json_nesting_exceeds(text, max_json_depth_)) return {};
    return "JSON nested deeper than " + std::to_string(max_json_depth_) + " levels";
}

request server::parse_jsonrpc_message(const json& j) const {
    if (!j.is_object()) {
        throw mcp_exception(error_code::invalid_request, "JSON-RPC message must be an object");
    }

    request req;
    if (!j.contains("jsonrpc") || !j["jsonrpc"].is_string() ||
        j["jsonrpc"].get<std::string>() != "2.0") {
        throw mcp_exception(error_code::invalid_request, "Expected jsonrpc to be \"2.0\"");
    }
    req.jsonrpc = "2.0";

    if (j.contains("id")) {
        if (!is_valid_jsonrpc_id(j["id"])) {
            throw mcp_exception(error_code::invalid_request,
                                "JSON-RPC id must be a string or an integer");
        }
        req.id = j["id"];
    }

    if (!j.contains("method") || !j["method"].is_string() ||
        j["method"].get<std::string>().empty()) {
        throw mcp_exception(error_code::invalid_request,
                            "Expected non-empty string for JSON-RPC method");
    }
    req.method = j["method"].get<std::string>();

    if (j.contains("params")) {
        if (!j["params"].is_object()) {
            throw mcp_exception(error_code::invalid_params,
                                "Expected object for JSON-RPC params");
        }
        req.params = j["params"];
    }
    return req;
}

bool server::has_method_handler(const std::string& method) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return method_handlers_.find(method) != method_handlers_.end();
}

json server::modern_meta_error(const request& req, const json& meta) const {
    // The required keys of the modern _meta, checked before anything runs.
    // A missing or malformed required field is invalid params; the version
    // itself was already checked by the routing.
    if (!meta.contains(kMetaClientCapabilities) ||
        !meta[kMetaClientCapabilities].is_object()) {
        return response::create_error(
                   req.id, error_code::invalid_params,
                   "Missing required _meta field: "
                   "io.modelcontextprotocol/clientCapabilities")
            .to_json();
    }
    if (meta.contains(kMetaClientInfo) && !meta[kMetaClientInfo].is_object()) {
        return response::create_error(
                   req.id, error_code::invalid_params,
                   "Invalid _meta: clientInfo must be an object")
            .to_json();
    }
    // The logging page: an invalid _meta logLevel is rejected with -32602
    // rather than silently ignored, so the client learns its logs will not
    // arrive.
    if (meta.contains(kMetaLogLevel) && !is_valid_log_level(meta[kMetaLogLevel])) {
        return response::create_error(
                   req.id, error_code::invalid_params,
                   "Invalid _meta: logLevel must be one of the syslog levels")
            .to_json();
    }
    return nullptr;
}

json server::process_request(const request& req,
                             const std::string& session_id,
                             const std::string& remote_addr,
                             const std::string& principal,
                             bool* reply_suppressed,
                             const detail::state_caller& caller) {
    // 2026-07-28 routing, ahead of everything else. The order matters:
    // initialize under the modern era is refused outright; an initialized
    // legacy session outranks modern _meta (its client established legacy
    // semantics, and serving its requests statelessly would ignore the
    // session); only then does modern _meta select the stateless path.
    if (req.method == "initialize" && protocol_eras_ == protocol_eras::modern) {
        // The versioning page leaves the code implementation-defined for a
        // modern-only server facing a legacy client, and asks it to name its
        // supported versions in any error returned to initialize. -32601 is
        // the honest code — initialize is an unknown method under modern —
        // and the supported list is the diagnostic a legacy client needs.
        return response::create_error(
                   req.id, error_code::method_not_found,
                   "Method not found: " + req.method,
                   json{{"supported", supported_mcp_versions(protocol_eras_)}})
            .to_json();
    }

    if (protocol_eras_ != protocol_eras::legacy && req.method != "initialize" &&
        req.params.is_object() && req.params.contains("_meta") &&
        req.params["_meta"].is_object()) {
        const json& meta = req.params["_meta"];
        if (meta.contains(kMetaProtocolVersion)) {
            const json& version = meta[kMetaProtocolVersion];
            if (is_session_initialized(session_id)) {
                // An initialized legacy session wins over modern _meta: the
                // request rides the legacy path unchanged, below.
            } else if (!version.is_string()) {
                // Malformed _meta, not a version the server could be asked
                // about: invalid params, not an unsupported version.
                return response::create_error(
                           req.id, error_code::invalid_params,
                           "Invalid _meta: protocolVersion must be a string")
                    .to_json();
            } else if (is_modern_version(version)) {
                if (req.is_notification()) {
                    if (is_removed_modern_method(req.method)) {
                        // A removed method under modern answers -32601 even
                        // as a notification: JSON-RPC carries no reply to one,
                        // so transports discard this; tests read it directly.
                        return response::create_error(
                                   req.id, error_code::method_not_found,
                                   "Method not found: " + req.method)
                            .to_json();
                    }
                    // Any other modern notification rides the legacy
                    // notification machinery below, unchanged.
                } else {
                    return serve_modern_request(req, meta, session_id,
                                                remote_addr, principal,
                                                reply_suppressed, caller);
                }
            } else {
                // The versioning page: a server that does not implement the
                // requested version (one unknown to it, or one it knows but
                // has chosen not to support) MUST answer with an
                // UnsupportedProtocolVersionError. Under the modern era the
                // legacy versions are exactly that. A legacy version the
                // server still serves (the "both" era) is not a modern
                // request: the spec's dual-era fallback depends on it taking
                // the legacy rules below as if the _meta were absent, so a
                // probing client falls back to initialize naturally.
                const std::string requested = version.get<std::string>();
                const std::vector<std::string> supported =
                    supported_mcp_versions(protocol_eras_);
                if (std::find(supported.begin(), supported.end(), requested) ==
                    supported.end()) {
                    return response::create_error(
                               req.id,
                               error_code::unsupported_protocol_version,
                               "Unsupported protocol version",
                               unsupported_protocol_version_data(supported,
                                                                 requested))
                        .to_json();
                }
            }
        }
    }

    // Check if it is a notification
    if (req.is_notification()) {
        if (req.method == "notifications/initialized") {
            // The stdio pseudo-session exists before any client speaks, so
            // the notification alone must not make the process legacy: that
            // takes an answered initialize first. A modern-only server never
            // answers one, so there the notification is always ignored.
            if (session_id == stdio_session_id_ &&
                (protocol_eras_ == protocol_eras::modern ||
                 !session_has_client_info(session_id))) {
                LOG_WARNING("stdio: ignoring notifications/initialized "
                            "without a completed initialize");
            } else {
                set_session_initialized(session_id, true);
            }
        } else if (req.method == "notifications/cancelled") {
            // Only a running request can be cancelled. Ignoring other ids
            // keeps a stream of cancels from growing memory without bound.
            if (req.params.contains("requestId")) {
                const std::string rid = req.params["requestId"].dump();
                std::lock_guard<std::mutex> lock(mutex_);
                auto session = in_flight_requests_.find(session_id);
                if (session != in_flight_requests_.end()) {
                    auto running = session->second.find(rid);
                    if (running != session->second.end()) {
                        running->second = true;
                    }
                }
                // A stdio request can still be waiting in the pool queue,
                // where no in-flight entry exists yet. Marking its pending
                // record makes the cancel stick: the task reads it when it
                // registers its entry. Unknown ids stay ignored.
                if (session_id == stdio_session_id_) {
                    auto pending = stdio_pending_.find(rid);
                    if (cancel_stdio_subscription(req.params["requestId"])) {
                        stdio_pending_.erase(rid);
                    } else if (pending != stdio_pending_.end()) {
                        pending->second = true;
                    }
                }
            }
        }

        // Dispatch to registered notification handlers
        notification_handler handler;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = notification_handlers_.find(req.method);
            if (it != notification_handlers_.end()) {
                handler = it->second;
            }
        }
        if (handler) {
            try {
                handler(req.params, session_id);
            } catch (const std::exception& e) {
                LOG_ERROR("Notification handler exception for ", log_safe(req.method), ": ",
                          log_safe(e.what()));
            } catch (...) {
                LOG_ERROR("Unknown notification handler exception for ", log_safe(req.method));
            }
        }

        return json::object();
    }
    
    // Process method call
    try {
        LOG_INFO("Processing method call: ", log_safe(req.method));
        
        // Special case: initialization
        if (req.method == "initialize") {
            // The legacy transport routes initialize here; /mcp refuses a
            // second one earlier, by session existence. A legacy session
            // exists before its first initialize, so the client entry
            // handle_initialize records is the signal that an initialize
            // already ran. Refuse rather than overwrite the first client's
            // identity and negotiated version.
            if (session_has_client_info(session_id)) {
                return response::create_error(req.id, error_code::invalid_request,
                                              "Session already initialized").to_json();
            }
            return handle_initialize(req, session_id, remote_addr);
        } else if (req.method == "ping") {
            return response::create_success(req.id, json::object()).to_json();
        } else if (req.method == "logging/setLevel") {
            if (!req.params.contains("level") || !req.params["level"].is_string()) {
                return response::create_error(req.id, error_code::invalid_params,
                    "Missing or invalid 'level' parameter").to_json();
            }
            std::string level = req.params["level"].get<std::string>();
            if (level != "debug" && level != "info" && level != "notice" &&
                level != "warning" && level != "error" && level != "critical" &&
                level != "alert" && level != "emergency") {
                return response::create_error(req.id, error_code::invalid_params,
                    "Invalid log level").to_json();
            }
            {
                std::lock_guard<std::mutex> lock(mutex_);
                // The session may have closed while this request waited; do not
                // recreate state that nothing would remove.
                if (session_dispatchers_.count(session_id) == 0) {
                    return response::create_error(req.id, error_code::invalid_request,
                                                  "Session not found").to_json();
                }
                session_log_levels_[session_id] = level;
            }
            LOG_INFO("Session ", log_session(session_id), " set log level to: ", level);
            return response::create_success(req.id, json::object()).to_json();
        }

        if (!is_session_initialized(session_id)) {
            LOG_WARNING("Session not initialized: ", log_session(session_id));
            return response::create_error(
                req.id,
                error_code::invalid_request,
                "Session not initialized"
            ).to_json();
        }
        
        // Find registered method handler
        context_method_handler handler;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = method_handlers_.find(req.method);
            if (it != method_handlers_.end()) {
                handler = it->second;
            }
        }
        
        if (handler) {
            const std::string rid = req.id.dump();
            {
                std::lock_guard<std::mutex> lock(mutex_);
                // Two requests sharing an id would overwrite one in-flight
                // slot, and whichever finished first would erase the other's
                // cancellation state, so the duplicate is refused instead.
                if (in_flight_requests_[session_id].count(rid) != 0) {
                    return response::create_error(
                        req.id,
                        error_code::invalid_request,
                        "Duplicate request id"
                    ).to_json();
                }
                // A stdio cancel that landed while this request was queued
                // is not lost: the handler sees it from the start (the
                // legacy reply is still sent).
                in_flight_requests_[session_id][rid] = stdio_pre_cancelled(session_id, rid);
            }
            struct in_flight_guard {
                server& self;
                const std::string& session_id;
                const std::string& rid;
                ~in_flight_guard() {
                    std::lock_guard<std::mutex> lock(self.mutex_);
                    auto session = self.in_flight_requests_.find(session_id);
                    if (session != self.in_flight_requests_.end()) {
                        session->second.erase(rid);
                        if (session->second.empty()) {
                            self.in_flight_requests_.erase(session);
                        }
                    }
                }
            } guard{*this, session_id, rid};

            // Call handler
            LOG_INFO("Calling method handler: ", log_safe(req.method));            
            json result = handler(req.params, make_request_context(req, session_id, remote_addr));
            
            // Create success response
            LOG_INFO("Method call successful: ", log_safe(req.method));
            return response::create_success(req.id, result).to_json();
        }
        
        // Method not found
        LOG_WARNING("Method not found: ", log_safe(req.method));
        return response::create_error(
            req.id,
            error_code::method_not_found,
            "Method not found: " + req.method
        ).to_json();
    } catch (const input_required&) {
        LOG_ERROR("Handler for ", log_safe(req.method),
                  " asked for input on a legacy request");
        return response::create_error(req.id, error_code::internal_error,
                                      detail::kInputUnsupportedMessage)
            .to_json();
    } catch (const mcp_exception& e) {
        // MCP exception. The payload rides along when the exception carries
        // one (the modern -32021/-32022 shapes); a null payload attaches
        // nothing, so every older throw site keeps its exact wire format.
        LOG_ERROR("MCP exception: ", log_safe(e.what()), ", code: ",
                  static_cast<int>(e.code()));
        return response::create_error(
            req.id,
            e.code(),
            mcp_exception_message(e, expose_error_details_, "Internal error"),
            e.data()
        ).to_json();
    } catch (const std::exception& e) {
        // Other exceptions
        LOG_ERROR("Exception while processing request: ", log_safe(e.what()));
        return response::create_error(
            req.id,
            error_code::internal_error,
            expose_error_details_ ? "Internal error: " + std::string(e.what()) : "Internal error"
        ).to_json();
    } catch (...) {
        // Unknown exception
        LOG_ERROR("Unknown exception while processing request");
        return response::create_error(
            req.id,
            error_code::internal_error,
            "Unknown internal error"
        ).to_json();
    }
}

json server::serve_modern_request(const request& req, const json& meta,
                                  const std::string& session_id,
                                  const std::string& remote_addr,
                                  const std::string& principal,
                                  bool* reply_suppressed,
                                  const detail::state_caller& caller) {
    {
        json meta_error = modern_meta_error(req, meta);
        if (!meta_error.is_null()) {
            return meta_error;
        }
    }
    if (is_removed_modern_method(req.method)) {
        // The routing sends only requests here (notifications are answered
        // above); a removed method under modern answers -32601.
        return response::create_error(
                   req.id, error_code::method_not_found,
                   "Method not found: " + req.method)
            .to_json();
    }

    // A stdio listen is not a running handler: it opens its subscription
    // here, on the reader, and reply_suppressed tells the caller that no
    // reply is due. Over HTTP the transport never gets this far.
    if (req.method == "subscriptions/listen" && session_id == stdio_session_id_ &&
        reply_suppressed != nullptr) {
        listen_outcome outcome = open_subscription(req, principal, true);
        if (!outcome.opened) {
            return outcome.error;
        }
        stdio_listen_cv_.notify_all();
        *reply_suppressed = true;
        return json::object();
    }

    // Find the registered method handler, the same single-lock lookup the
    // legacy path uses.
    context_method_handler handler;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = method_handlers_.find(req.method);
        if (it != method_handlers_.end()) {
            handler = it->second;
        }
    }
    if (!handler) {
        LOG_WARNING("Method not found: ", log_safe(req.method));
        return response::create_error(
                   req.id, error_code::method_not_found,
                   "Method not found: " + req.method)
            .to_json();
    }

    // In-flight tracking is per-request bookkeeping, not session state: it
    // is created when the request starts and erased when it ends, keyed by
    // the transport id the caller passed in. The modern path keeps the
    // duplicate-id refusal and cancellability this way without writing
    // anything a session owns.
    const std::string rid = req.id.dump();
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (in_flight_requests_[session_id].count(rid) != 0) {
            return response::create_error(
                req.id,
                error_code::invalid_request,
                "Duplicate request id"
            ).to_json();
        }
        in_flight_requests_[session_id][rid] = stdio_pre_cancelled(session_id, rid);
    }
    struct modern_in_flight_guard {
        server& self;
        const std::string& session_id;
        const std::string& rid;
        ~modern_in_flight_guard() {
            std::lock_guard<std::mutex> lock(self.mutex_);
            auto session = self.in_flight_requests_.find(session_id);
            if (session != self.in_flight_requests_.end()) {
                session->second.erase(rid);
                if (session->second.empty()) {
                    self.in_flight_requests_.erase(session);
                }
            }
        }
    } guard{*this, session_id, rid};

    // Whether the client cancelled this request, read under mutex_. The
    // reply of a cancelled modern stdio request is never written (the stdio
    // page: no further messages once cancelled), so the transport has to
    // learn the answer before the guard erases the entry. This read is the
    // moment the request counts as completed: a cancel that lands after it
    // finds no entry and is ignored, which the cancellation page allows.
    auto cancelled_now = [&]() {
        std::lock_guard<std::mutex> lock(mutex_);
        auto session = in_flight_requests_.find(session_id);
        if (session == in_flight_requests_.end()) {
            return false;
        }
        auto running = session->second.find(rid);
        return running != session->second.end() && running->second;
    };
    auto note_reply = [&]() {
        if (reply_suppressed != nullptr) {
            *reply_suppressed = cancelled_now();
        }
    };
    // Cancelled while it sat in the queue: the handler never runs and no
    // reply is sent.
    if (reply_suppressed != nullptr && cancelled_now()) {
        *reply_suppressed = true;
        return json::object();
    }

    try {
        LOG_INFO("Calling modern method handler: ", log_safe(req.method));
        request_context ctx =
            make_modern_context(req, meta, session_id, remote_addr, principal);
        const bool may_ask = detail::allows_input_required(req.method);
        if (may_ask) {
            accept_retry(req.params, ctx, req.method, caller);
        }
        // A handler never sees the raw requestState, only the verified value.
        std::optional<json> stripped;
        if (may_ask && req.params.contains("requestState")) {
            stripped = req.params;
            stripped->erase("requestState");
        }

        json result;
        try {
            result = handler(stripped ? *stripped : req.params, ctx);
            // Built by hand it would skip the capability check and the
            // protection of the state.
            if (result.is_object() && result.contains("resultType") &&
                result["resultType"] == "input_required") {
                throw mcp_exception(
                    error_code::internal_error,
                    "A handler returned resultType input_required; throw "
                    "mcp::input_required instead");
            }
        } catch (const input_required& asked) {
            result = make_input_required_result(asked, req, ctx, caller);
        }
        LOG_INFO("Modern method call successful: ", log_safe(req.method));
        json reply = response::create_success(
                         req.id, finish_modern_result(req.method, result, ctx.is_retry))
                         .to_json();
        note_reply();
        return reply;
    } catch (const mcp_exception& e) {
        // Same mapping as the legacy path, data payload included.
        LOG_ERROR("MCP exception: ", log_safe(e.what()), ", code: ",
                  static_cast<int>(e.code()));
        note_reply();
        return response::create_error(
            req.id,
            e.code(),
            mcp_exception_message(e, expose_error_details_, "Internal error"),
            e.data()
        ).to_json();
    } catch (const std::exception& e) {
        LOG_ERROR("Exception while processing modern request: ",
                  log_safe(e.what()));
        note_reply();
        return response::create_error(
            req.id,
            error_code::internal_error,
            expose_error_details_ ? "Internal error: " + std::string(e.what())
                                  : "Internal error"
        ).to_json();
    } catch (...) {
        LOG_ERROR("Unknown exception while processing modern request");
        note_reply();
        return response::create_error(
            req.id,
            error_code::internal_error,
            "Unknown internal error"
        ).to_json();
    }
}

detail::state_caller server::caller_of(const authorization& auth) const {
    detail::state_caller caller;
    // Only a state needs it, and without a codec there is none.
    if (!request_state_codec_ || auth.binding_key.empty()) {
        return caller;
    }
    if (!auth.result.principal.empty()) {
        caller.type = detail::state_caller::kind::principal;
        caller.value = auth.result.principal;
        return caller;
    }
    // The binding key is then the raw token, which must go nowhere.
#ifdef MCP_SSL
    caller.type = detail::state_caller::kind::token;
    caller.value = detail::sha256_hex(auth.binding_key);
#else
    caller.type = detail::state_caller::kind::unbindable;
#endif
    return caller;
}

std::int64_t server::state_now() const {
    return std::chrono::duration_cast<std::chrono::seconds>(
               state_clock_().time_since_epoch())
        .count();
}

void server::accept_retry(const json& params, request_context& ctx,
                          const std::string& method,
                          const detail::state_caller& caller) const {
    detail::read_input_responses(params, ctx);
    if (params.is_object() && params.contains("requestState")) {
        const std::int64_t now = state_now();
        ctx.request_state = detail::open_state(
            request_state_codec_.get(), {caller, method, params, now},
            params["requestState"], max_request_state_bytes_, max_json_depth_);
    }
}

json server::make_input_required_result(const input_required& asked,
                                        const request& req,
                                        const request_context& ctx,
                                        const detail::state_caller& caller) const {
    if (!detail::allows_input_required(req.method)) {
        throw mcp_exception(error_code::internal_error,
                            "input_required thrown for " + req.method +
                                ", which cannot ask for input");
    }
    json result = {{"resultType", "input_required"}};
    json requests =
        detail::checked_input_requests(asked.input_requests(), ctx.client_capabilities);
    if (!requests.empty()) {
        result["inputRequests"] = std::move(requests);
    }
    if (!asked.state().is_null()) {
        const std::int64_t now = state_now();
        result["requestState"] = detail::seal_state(
            request_state_codec_.get(), {caller, req.method, req.params, now},
            asked.state(), request_state_ttl_sec_, max_request_state_bytes_,
            max_json_depth_);
    }
    if (result.size() == 1) {
        throw mcp_exception(error_code::internal_error,
                            "input_required has neither input requests nor a state");
    }
    return result;
}

json server::finish_modern_result(const std::string& method, json result,
                                  bool retry) const {
    // A result that is not an object carries nothing to annotate; handlers
    // return objects by contract, so this only keeps the finisher honest.
    if (!result.is_object()) {
        return result;
    }

    // Every modern result states its completeness; an input_required result
    // arrives here saying so already.
    if (!result.contains("resultType")) {
        result["resultType"] = "complete";
    }

    // The server info rides in _meta. Merge, never clobber: whatever keys a
    // handler put in _meta stay, including a serverInfo it set itself.
    if (!result.contains("_meta") || !result["_meta"].is_object()) {
        result["_meta"] = json::object();
    }
    auto reg = snapshot();
    if (!result["_meta"].contains(kMetaServerInfo)) {
        result["_meta"][kMetaServerInfo] = {{"name", reg->name}, {"version", reg->version}};
    }

    // Cache hints go on the cacheable methods only, as configured, with a
    // per-method override winning where one exists. The spec bounds hold
    // whatever the configuration says: ttlMs is never negative, cacheScope
    // is one of the two names, and the same scope rides every page of a
    // list because it comes from configuration, not from the handler.
    static const std::vector<std::string> cacheable_methods = {
        "server/discover", "tools/list", "prompts/list",
        "resources/list", "resources/templates/list", "resources/read"};
    if (std::find(cacheable_methods.begin(), cacheable_methods.end(), method)
            == cacheable_methods.end() ||
        result["resultType"] == "input_required") {
        return result;
    }

    std::int64_t ttl_ms = cache_ttl_ms_;
    std::string scope = cache_scope_;
    auto method_override = cache_overrides_.find(method);
    if (method_override != cache_overrides_.end()) {
        if (method_override->second.ttl_ms) {
            ttl_ms = *method_override->second.ttl_ms;
        }
        if (method_override->second.scope) {
            scope = *method_override->second.scope;
        }
    }
    if (ttl_ms < 0) {
        ttl_ms = 0;
    }
    if (scope != "public" && scope != "private") {
        scope = "private";
    }
    // A retried request's result depends on the client's answers, which are
    // no part of a cache key: it must not be cached, whatever anyone set.
    if (retry) {
        result["ttlMs"] = 0;
        result["cacheScope"] = "private";
    }
    if (!result.contains("ttlMs")) {
        result["ttlMs"] = ttl_ms;
    }
    if (!result.contains("cacheScope")) {
        result["cacheScope"] = scope;
    }
    return result;
}

request_context server::make_modern_context(const request& req, const json& meta,
                                            const std::string& session_id,
                                            const std::string& remote_addr,
                                            const std::string& principal) const {
    // Filled from the request's own _meta only — never from session state,
    // which a modern request does not have. The session id keeps the
    // transport's id (stdio reply routing and in-flight keying need it) but
    // belongs to no session.
    request_context ctx;
    ctx.session_id = session_id;
    ctx.remote_addr = remote_addr;
    ctx.request_id = req.id;
    ctx.meta = meta;
    ctx.modern_request = true;
    ctx.protocol_version = meta[kMetaProtocolVersion].get<std::string>();
    ctx.client_capabilities = meta[kMetaClientCapabilities];
    if (meta.contains(kMetaClientInfo)) {
        const json& info = meta[kMetaClientInfo];
        if (info.contains("name") && info["name"].is_string()) {
            ctx.client_name = info["name"].get<std::string>();
        }
        if (info.contains("version") && info["version"].is_string()) {
            ctx.client_version = info["version"].get<std::string>();
        }
    }
    // The principal is this request's own authentication result, handed in
    // by the transport (empty without an auth handler, or when the handler
    // reports none): a modern request has no session binding to read it from.
    ctx.principal = principal;
    // The routing validated the logLevel already (a missing or invalid one
    // never reaches a handler); when present, the modern log machinery
    // filters by it instead of any session level, and sends nothing at all
    // when it is absent.
    if (meta.contains(kMetaLogLevel)) {
        ctx.request_log_level = meta[kMetaLogLevel].get<std::string>();
    }
    return ctx;
}

// The disconnect twin of notifications/cancelled: a streamed reply whose
// provider found the peer gone marks the request cancelled here, so a
// handler still running sees is_cancelled() and can wind down. Only a
// request that is still in flight can be marked — one that already
// finished is gone from the table, and a session close erases the whole
// session entry first, which makes a later mark a no-op (a session close
// does not cancel a running call, same as before streamed replies).
void server::mark_request_cancelled(const std::string& session_id,
                                    const std::string& request_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto session = in_flight_requests_.find(session_id);
    if (session == in_flight_requests_.end()) {
        return;
    }
    auto running = session->second.find(request_id);
    if (running != session->second.end()) {
        running->second = true;
    }
}

json server::handle_initialize(const request& req,
                               const std::string& session_id,
                               const std::string& remote_addr) {
    const json& params = req.params;

    // One snapshot for everything this function reads from the registry:
    // the answer describes a single consistent registration state.
    auto reg = snapshot();

    // Version negotiation
    if (!params.contains("protocolVersion") || !params["protocolVersion"].is_string()) {
        LOG_ERROR("Missing or invalid protocolVersion parameter");
        return response::create_error(
            req.id, 
            error_code::invalid_params, 
            "Expected string for 'protocolVersion' parameter"
        ).to_json();
    }

    std::string requested_version = params["protocolVersion"].get<std::string>();
    LOG_INFO("Client requested protocol version: ", log_safe(requested_version));

    // Spec: if the client requests a version we support, return that version;
    // otherwise return our latest supported version and let the client decide
    // whether to disconnect.
    std::string negotiated_version;
    if (is_supported_version(requested_version)) {
        negotiated_version = requested_version;
    } else {
        LOG_WARNING("Client requested unsupported version ", log_safe(requested_version),
                    ", falling back to latest ", LATEST_MCP_VERSION);
        negotiated_version = LATEST_MCP_VERSION;
    }

    // Extract client info
    std::string client_name = "UnknownClient";
    std::string client_version = "UnknownVersion";
    
    if (params.contains("clientInfo")) {
        const auto& client = params["clientInfo"];
        if (!client.is_object() ||
            (client.contains("name") && !client["name"].is_string()) ||
            (client.contains("version") && !client["version"].is_string())) {
            return response::create_error(req.id, error_code::invalid_params,
                                          "Invalid clientInfo").to_json();
        }
        client_name = client.value("name", client_name);
        client_version = client.value("version", client_version);
    }

    // Log connection
    LOG_INFO("Client connected: ", log_safe(client_name), " ", log_safe(client_version));
    
    // Return server info and capabilities
    json server_info = {
        {"name", reg->name},
        {"version", reg->version}
    };

    std::string principal;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        // A concurrent stop/delete can remove the reservation during validation.
        if (!running_ || session_dispatchers_.count(session_id) == 0) {
            return response::create_error(req.id, error_code::internal_error,
                                          "Session closed during initialization").to_json();
        }
        session_protocol_versions_[session_id] = negotiated_version;

        // The binding was stored when the session was created; the principal
        // it carries (empty for raw-token or no-auth bindings) is part of the
        // session's identity from now on.
        auto binding_it = session_bindings_.find(session_id);
        if (binding_it != session_bindings_.end()) {
            principal = binding_it->second.principal;
        }

        // clientInfo arrives once, here. Keeping it is what lets an operator
        // tell their own tooling apart from a client they did not start.
        auto& info = session_clients_[session_id];
        info.session_id = session_id;
        info.client_name = client_name;
        info.client_version = client_version;
        info.remote_addr = remote_addr;
        info.protocol_version = negotiated_version;
        info.client_capabilities = params.value("capabilities", json::object());
        info.principal = principal;
        info.connected_at_unix = unix_now();
        info.last_seen_unix = info.connected_at_unix;
    }

    // Announce the session now that session_clients_ holds it, so a handler
    // that calls get_sessions() sees the client it is being told about. Copied
    // under the lock and invoked outside it: a handler is host code and may do
    // arbitrary work, including calling back into this server.
    {
        std::map<std::string, session_open_principal_handler> open_handlers_copy;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            open_handlers_copy = session_open_handler_;
        }
        for (const auto& entry : open_handlers_copy) {
            if (entry.second) {
                entry.second(session_id, principal);
            }
        }
    }

    json result = {
        {"protocolVersion", negotiated_version},
        {"capabilities", reg->capabilities},
        {"serverInfo", server_info}
    };

    if (!reg->instructions.empty()) {
        result["instructions"] = reg->instructions;
    }

    LOG_INFO("Initialization successful, waiting for notifications/initialized notification");
    
    return response::create_success(req.id, result).to_json();
}

request_context server::make_request_context(const request& req,
                                             const std::string& session_id,
                                             const std::string& remote_addr) const {
    request_context ctx;
    ctx.session_id = session_id;
    ctx.remote_addr = remote_addr;
    ctx.request_id = req.id;
    if (req.params.is_object() && req.params.contains("_meta") && req.params["_meta"].is_object()) {
        ctx.meta = req.params["_meta"];
    }

    std::lock_guard<std::mutex> lock(mutex_);
    auto client = session_clients_.find(session_id);
    if (client != session_clients_.end()) {
        ctx.protocol_version = client->second.protocol_version;
        ctx.client_name = client->second.client_name;
        ctx.client_version = client->second.client_version;
        ctx.client_capabilities = client->second.client_capabilities;
        ctx.principal = client->second.principal;
    }
    auto level = session_log_levels_.find(session_id);
    if (level != session_log_levels_.end()) {
        ctx.log_level = level->second;
    }
    return ctx;
}

}  // namespace mcp
