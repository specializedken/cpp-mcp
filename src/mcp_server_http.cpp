/**
 * @file mcp_server_http.cpp
 * @brief The Streamable HTTP endpoint, legacy and 2026-07-28.
 */

#include "mcp_server_internal.h"
#include "mcp_mrtr.h"

#include <cctype>

namespace mcp {

using namespace detail;

namespace {

// Methods that count against the concurrent-call cap: the ones that can run
// long enough to occupy a worker. Everything else (tools/list, ping,
// prompts/list, resources/list, notifications, ...) is cheap and never capped.
bool is_capped_call_method(const std::string& method) {
    return method == "tools/call" || method == "resources/read" ||
           method == "prompts/get";
}

// Releases a concurrent-call slot when it goes out of scope, so every exit
// path from handle_mcp_post (including an unexpected exception) gives the
// slot back. process_request never throws, but the guard keeps the accounting
// correct regardless.
class call_slot_guard {
public:
    explicit call_slot_guard(std::atomic<size_t>& counter) : counter_(counter) {}
    ~call_slot_guard() { counter_.fetch_sub(1, std::memory_order_release); }
    call_slot_guard(const call_slot_guard&) = delete;
    call_slot_guard& operator=(const call_slot_guard&) = delete;
private:
    std::atomic<size_t>& counter_;
};

// True when an Accept header offers the given (lowercase) media type. A
// token matches exactly or through a wildcard (*/* accepts everything,
// application/* any application type). A "q=0" parameter marks the token
// as not accepted; other parameters and malformed q values are ignored,
// so a sloppy client is not punished for a typo in a parameter it did not
// mean to use.
bool accept_header_offers(const std::string& accept, const std::string& media_type) {
    size_t pos = 0;
    while (pos < accept.size()) {
        const auto comma = accept.find(',', pos);
        std::string token = accept.substr(
            pos, comma == std::string::npos ? std::string::npos : comma - pos);
        pos = comma == std::string::npos ? accept.size() : comma + 1;

        // Split the token into the media type and its parameters on ';'.
        std::string type;
        std::vector<std::string> params;
        size_t part = 0;
        bool first_part = true;
        while (true) {
            const auto semi = token.find(';', part);
            std::string piece = token.substr(
                part, semi == std::string::npos ? std::string::npos : semi - part);
            if (first_part) {
                type = piece;
                first_part = false;
            } else {
                params.push_back(piece);
            }
            if (semi == std::string::npos) {
                break;
            }
            part = semi + 1;
        }

        const auto first = type.find_first_not_of(" \t");
        const auto last = type.find_last_not_of(" \t");
        if (first == std::string::npos) {
            continue;  // empty token
        }
        type = type.substr(first, last - first + 1);
        for (char& c : type) {
            c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        }

        bool rejected = false;
        for (const std::string& param : params) {
            const auto eq = param.find('=');
            if (eq == std::string::npos) {
                continue;
            }
            std::string name = param.substr(0, eq);
            std::string value = param.substr(eq + 1);
            const auto nb = name.find_first_not_of(" \t");
            const auto ne = name.find_last_not_of(" \t");
            const auto vb = value.find_first_not_of(" \t");
            const auto ve = value.find_last_not_of(" \t");
            if (nb == std::string::npos || ne == std::string::npos ||
                vb == std::string::npos || ve == std::string::npos) {
                continue;
            }
            if (name.substr(nb, ne - nb + 1) != "q") {
                continue;
            }
            try {
                if (std::stod(value.substr(vb, ve - vb + 1)) == 0.0) {
                    rejected = true;
                }
            } catch (const std::exception&) {
                // Malformed q: ignore the parameter.
            }
        }
        if (rejected) {
            continue;
        }

        if (type == media_type || type == "*/*") {
            return true;
        }
        const auto slash = media_type.find('/');
        if (slash != std::string::npos && type == media_type.substr(0, slash) + "/*") {
            return true;
        }
    }
    return false;
}

}  // namespace

// Take a concurrent-call slot if the cap allows it. Exact CAS loop so the
// counter never overshoots the cap: with N callers and a cap of C, exactly C
// slots are taken and the rest are refused. max_concurrent_calls_ of 0 means
// unlimited and is handled by the caller (no admission needed).
bool server::try_acquire_call_slot() {
    const size_t cap = max_concurrent_calls_;
    size_t expected = concurrent_calls_.load(std::memory_order_acquire);
    while (expected < cap) {
        if (concurrent_calls_.compare_exchange_weak(
                expected, expected + 1, std::memory_order_acq_rel,
                std::memory_order_acquire)) {
            return true;
        }
    }
    return false;
}

void server::handle_mcp_post(const httplib::Request& req, httplib::Response& res) {
    // A request that declares a modern version in its header (or any request
    // to a modern-only server) has no session: Mcp-Session-Id is ignored,
    // even for the auth handler.
    const std::string header_version = req.get_header_value("MCP-Protocol-Version");
    const bool modern_header = protocol_eras_ != protocol_eras::legacy &&
                               is_modern_version(header_version);
    const bool ignore_session = modern_header || protocol_eras_ == protocol_eras::modern;
    set_cors_headers(req, res, "GET, POST, DELETE, OPTIONS",
                     modern_header || protocol_eras_ == protocol_eras::modern);

    // Get or create session
    std::string session_id = ignore_session ? "" : req.get_header_value("Mcp-Session-Id");

    const auto authorization = authorize_request(req, session_id);
    if (authorization.result.status != auth_status::authorized) {
        reject_authorization(res, authorization.result);
        return;
    }

    // Content-Type and Accept gate the body. They run after auth, so an
    // unauthenticated caller learns nothing from them, and before the body
    // is parsed, so a "simple" cross-site POST (text/plain needs no
    // preflight) never reaches the JSON-RPC layer.
    if (!content_type_is_json(req.get_header_value("Content-Type"))) {
        set_jsonrpc_error(res, 415, nullptr, error_code::invalid_request,
                          "Content-Type must be application/json");
        return;
    }
    if (require_accept_header_) {
        const std::string accept = req.get_header_value("Accept");
        if (!accept_header_offers(accept, "application/json") ||
            !accept_header_offers(accept, "text/event-stream")) {
            set_jsonrpc_error(res, 406, nullptr, error_code::invalid_request,
                              "Accept must include application/json and text/event-stream");
            return;
        }
    }

    // Reflect the protocol version of this exchange on every response. A
    // modern response carries none: the header is request metadata there.
    if (!modern_header) {
        std::string ver = !session_id.empty() ? session_protocol_version(session_id) : "";
        if (ver.empty()) ver = LATEST_MCP_VERSION;
        res.set_header("MCP-Protocol-Version", ver);
    }

    // Parse JSON body. Refuse deep nesting first: parse, copy and dump would
    // recurse once per level.
    const auto too_deep = nesting_error(req.body);
    if (!too_deep.empty()) {
        res.status = 400;
        res.set_content(
            response::create_error(nullptr, error_code::parse_error, too_deep).to_json().dump(),
            "application/json");
        return;
    }
    json body;
    try {
        body = json::parse(req.body);
    } catch (const json::exception& e) {
        LOG_ERROR("Failed to parse JSON: ", log_safe(e.what()));
        res.status = 400;
        res.set_content(
            response::create_error(nullptr, error_code::parse_error, "Invalid JSON").to_json().dump(),
            "application/json");
        return;
    }

    if (!body.is_object()) {
        set_jsonrpc_error(res, 400, nullptr, error_code::invalid_request,
                          "JSON-RPC message must be an object");
        return;
    }

    switch (classify_post(header_version, body)) {
    case post_path::refuse_initialize:
        // initialize is a removed method under the modern era, and a legacy
        // client is told which versions the server does speak.
        make_response_modern(res);
        set_jsonrpc_error(res, 404, request_id_or_null(body), error_code::method_not_found,
                          "Method not found: initialize",
                          json{{"supported", supported_mcp_versions(protocol_eras_)}});
        return;
    case post_path::header_required:
        // A modern-only server supports no client that omits the header
        // (streamable-http, Protocol Version Header): Server Validation.
        make_response_modern(res);
        set_jsonrpc_error(res, 400, request_id_or_null(body), error_code::header_mismatch,
                          "Header mismatch: MCP-Protocol-Version header is required");
        return;
    case post_path::modern:
        post_modern(req, res, body, authorization);
        return;
    case post_path::legacy:
        break;
    }
    // The legacy path sees the session id exactly as the client sent it.
    session_id = req.get_header_value("Mcp-Session-Id");
    post_legacy(req, res, body, std::move(session_id), authorization);
}

server::post_path server::classify_post(const std::string& header_version,
                                        const json& body) const {
    if (protocol_eras_ == protocol_eras::legacy) {
        return post_path::legacy;
    }
    // initialize is never modern: legacy under both, refused under modern.
    if (body.contains("method") && body["method"].is_string() &&
        body["method"] == "initialize") {
        return protocol_eras_ == protocol_eras::modern ? post_path::refuse_initialize
                                                       : post_path::legacy;
    }
    bool modern = is_modern_version(header_version);
    const std::vector<std::string> supported = supported_mcp_versions(protocol_eras_);
    const auto serves = [&](const std::string& v) {
        return std::find(supported.begin(), supported.end(), v) != supported.end();
    };
    if (body.contains("params") && body["params"].is_object() &&
        body["params"].contains("_meta") && body["params"]["_meta"].is_object()) {
        const json& meta = body["params"]["_meta"];
        if (meta.contains(kMetaProtocolVersion) && meta[kMetaProtocolVersion].is_string()) {
            const std::string v = meta[kMetaProtocolVersion].get<std::string>();
            if (is_modern_version(v) || !serves(v)) {
                modern = true;
            }
        }
    }
    // A version header the modern-only era does not serve is answered with
    // the unsupported-version error, not the legacy rules.
    if (protocol_eras_ == protocol_eras::modern && !header_version.empty() &&
        !is_modern_version(header_version)) {
        modern = true;
    }
    if (modern) {
        return post_path::modern;
    }
    return protocol_eras_ == protocol_eras::modern ? post_path::header_required
                                                   : post_path::legacy;
}

std::string server::modern_http_key(std::uint64_t n) {
    // Not a valid session id: real ones are UUIDs over [0-9a-f-].
    return "http-modern:" + std::to_string(n);
}

void server::make_response_modern(httplib::Response& res) const {
    res.headers.erase("MCP-Protocol-Version");
    res.headers.erase("Mcp-Session-Id");
    if (res.headers.find("Access-Control-Expose-Headers") != res.headers.end()) {
        res.headers.erase("Access-Control-Expose-Headers");
        res.set_header("Access-Control-Expose-Headers", "Retry-After");
    }
}

// The legacy Streamable HTTP POST path (2025-03-26 to 2025-11-25): sessions
// minted at initialize, every other request tied to one. The shared checks
// (auth, Content-Type, Accept, parsing) already ran in handle_mcp_post.
void server::post_legacy(const httplib::Request& req, httplib::Response& res,
                         const json& body, std::string session_id,
                         const authorization& authorization) {
    // Check if this is an initialize request (no session needed)
    bool is_initialize = false;
    if (body.contains("method") && body["method"].is_string() && body["method"] == "initialize") {
        is_initialize = true;
    }

    // Reject re-initialization on an existing session. A session id whose
    // binding does not match this caller is invisible here, exactly like an
    // unknown session: the request falls through to fresh-session creation.
    if (is_initialize && !session_id.empty()) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (session_dispatchers_.find(session_id) != session_dispatchers_.end() &&
            session_binding_matches(session_id, authorization.binding_key)) {
            set_jsonrpc_error(res, 400, request_id_or_null(body),
                              error_code::invalid_request,
                              "Session already initialized. Delete and re-create.");
            return;
        }
    }

    // Keeps the session from expiring until this request is done, including a
    // streamed call that outlives this function.
    std::shared_ptr<void> busy;

    // Validate session for non-initialize requests
    if (!is_initialize) {
        if (session_id.empty()) {
            set_jsonrpc_error(res, 400, request_id_or_null(body),
                              error_code::invalid_request, "Missing Mcp-Session-Id header");
            return;
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto dispatcher_it = session_dispatchers_.find(session_id);
            if (dispatcher_it == session_dispatchers_.end() ||
                !session_binding_matches(session_id, authorization.binding_key)) {
                // Session expired, invalid, or not this caller's — client
                // must re-initialize.
                set_jsonrpc_error(res, 404, request_id_or_null(body),
                                  error_code::invalid_request, "Session not found");
                return;
            }
            busy = event_dispatcher::keep_active(dispatcher_it->second);
        }
        // Auth and binding passed: only now does the request count as activity.
        touch_session(session_id, req.remote_addr);
        auto [vstatus, vmsg] = validate_protocol_version_header(req, session_id);
        if (vstatus != 200) {
            res.status = vstatus;
            res.set_content(
                response::create_error(nullptr, error_code::invalid_request, vmsg)
                    .to_json().dump(),
                "application/json");
            return;
        }
    }

    // JSON-RPC responses sent by clients are accepted and ignored.
    if (!body.contains("method") && body.contains("id") &&
        (body.contains("result") || body.contains("error"))) {
        if (!session_id.empty()) {
            res.status = 202;
            return;
        }
        set_jsonrpc_error(res, 400, request_id_or_null(body), error_code::invalid_request,
                          "Missing Mcp-Session-Id header");
        return;
    }

    request mcp_req;
    try {
        mcp_req = parse_jsonrpc_message(body);
    } catch (const mcp_exception& e) {
        set_jsonrpc_error(res, 400, request_id_or_null(body), e.code(), e.what());
        return;
    } catch (const std::exception& e) {
        LOG_WARNING("Invalid JSON-RPC request: ", log_safe(e.what()));
        set_jsonrpc_error(res, 400, request_id_or_null(body), error_code::invalid_request,
                          "Invalid JSON-RPC request");
        return;
    }

    // Notifications (no id member): fire and forget. An explicit null id
    // never reaches here; parse_jsonrpc_message already refused it.
    bool has_request_id = body.contains("id");
    if (!has_request_id) {
        if (!session_id.empty()) {
            process_request(mcp_req, session_id, req.remote_addr);
        }
        res.status = 202;
        return;
    }

    // Has requests — process and decide response format
    // For initialize: create session, return inline JSON with Mcp-Session-Id header
    if (is_initialize) {
        session_id = generate_session_id();
        auto session_dispatcher = std::make_shared<event_dispatcher>();
        session_dispatcher->update_activity();
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!running_ || !session_capacity_available()) {
                res.status = 503;
                res.set_content("{\"error\":\"Too many sessions or server stopping\"}", "application/json");
                return;
            }
            session_dispatchers_[session_id] = session_dispatcher;
            // A slow session-open hook must not expire the new session.
            busy = event_dispatcher::keep_active(session_dispatcher);
            // Bind the session to the credentials that created it.
            session_bindings_[session_id] = session_binding{authorization.binding_key,
                                                            authorization.result.principal};
        }

        // Every unsuccessful initialize must release its reservation, including
        // exceptions thrown by validation or a host's session-open hook.
        json result;
        try {
            result = handle_initialize(mcp_req, session_id, req.remote_addr);
        } catch (...) {
            close_session(session_id);
            throw;
        }
        if (result.contains("error")) {
            close_session(session_id);
            res.set_content(wire(result), "application/json");
            return;
        }

        res.set_header("Mcp-Session-Id", session_id);
        // Override the placeholder set at the top of the handler now that we
        // know what version was negotiated.
        std::string negotiated = session_protocol_version(session_id);
        if (!negotiated.empty()) {
            res.headers.erase("MCP-Protocol-Version");
            res.set_header("MCP-Protocol-Version", negotiated);
        }
        res.set_header("Content-Type", "application/json");
        res.set_content(wire(result), "application/json");
        return;
    }

    // A request carrying a progress token in params._meta gets a streamed
    // reply instead of inline JSON — but only when the client accepts
    // text/event-stream (a server may not push a stream nobody asked for).
    // Every refusal happens before any byte of the stream starts.
    if (wants_streamed_reply(mcp_req, req.get_header_value("Accept"))) {
        dispatch_streamed_call(mcp_req, session_id, req.remote_addr, body, res, "",
                               caller_of(authorization), busy);
        return;
    }

    // Non-initialize request with an id: process synchronously and return inline JSON.
    // Capped methods take a concurrency slot first; a call over the cap is
    // refused immediately instead of parking a worker for its whole run. The
    // guard gives the slot back on every exit path below.
    std::optional<call_slot_guard> slot;
    if (is_capped_call_method(mcp_req.method) && max_concurrent_calls_ > 0) {
        if (!try_acquire_call_slot()) {
            res.set_header("Retry-After", "1");
            set_jsonrpc_error(res, 503, request_id_or_null(body),
                              error_code::internal_error, "Server busy");
            return;
        }
        slot.emplace(concurrent_calls_);
    }

    json result = process_request(mcp_req, session_id, req.remote_addr, "", nullptr,
                                  caller_of(authorization));
    res.set_header("Content-Type", "application/json");
    res.set_content(wire(result), "application/json");
}

// The 2026-07-28 POST path. Stateless: Mcp-Session-Id is never read, nothing
// session-keyed is created, and the per-request bookkeeping lives under a key
// unique to this POST. Every header or _meta refusal is a plain JSON body with
// a 4xx status and happens before anything is dispatched or streamed.
void server::post_modern(const httplib::Request& req, httplib::Response& res,
                         const json& body, const authorization& authorization) {
    make_response_modern(res);
    const json id = request_id_or_null(body);

    const auto reject = [&](int status, error_code code, const std::string& message,
                            const json& data = json::object()) {
        set_jsonrpc_error(res, status, id, code, message, data);
    };
    const auto mismatch = [&](const std::string& message) {
        reject(400, error_code::header_mismatch, "Header mismatch: " + message);
    };
    // A mirrored header must appear at most once: components may pick
    // different copies of a repeated one.
    const auto duplicated = [&](const char* name) {
        return req.get_header_value_count(name) > 1;
    };

    request mcp_req;
    try {
        mcp_req = parse_jsonrpc_message(body);
    } catch (const mcp_exception& e) {
        reject(400, e.code(), e.what());
        return;
    } catch (const std::exception& e) {
        LOG_WARNING("Invalid JSON-RPC request: ", log_safe(e.what()));
        reject(400, error_code::invalid_request, "Invalid JSON-RPC request");
        return;
    }
    const bool notification = mcp_req.is_notification();

    // Protocol version: header against _meta.
    if (duplicated("MCP-Protocol-Version")) {
        mismatch("MCP-Protocol-Version appears more than once");
        return;
    }
    const std::string header_version = req.get_header_value("MCP-Protocol-Version");
    const std::vector<std::string> supported = supported_mcp_versions(protocol_eras_);
    const auto serves = [&](const std::string& v) {
        return std::find(supported.begin(), supported.end(), v) != supported.end();
    };
    if (!header_version.empty() && !serves(header_version)) {
        reject(400, error_code::unsupported_protocol_version,
               "Unsupported protocol version",
               unsupported_protocol_version_data(supported, header_version));
        return;
    }
    const json* meta = nullptr;
    if (mcp_req.params.is_object() && mcp_req.params.contains("_meta") &&
        mcp_req.params["_meta"].is_object()) {
        meta = &mcp_req.params["_meta"];
    }
    const json* body_version = nullptr;
    if (meta != nullptr && meta->contains(kMetaProtocolVersion)) {
        body_version = &(*meta)[kMetaProtocolVersion];
        if (body_version->is_string()) {
            const std::string v = body_version->get<std::string>();
            if (!serves(v)) {
                reject(400, error_code::unsupported_protocol_version,
                       "Unsupported protocol version",
                       unsupported_protocol_version_data(supported, v));
                return;
            }
        } else {
            reject(400, error_code::invalid_params,
                   "Invalid _meta: protocolVersion must be a string");
            return;
        }
    }
    if (header_version.empty()) {
        mismatch("MCP-Protocol-Version header is required");
        return;
    }
    if (body_version != nullptr) {
        if (body_version->get<std::string>() != header_version) {
            mismatch("MCP-Protocol-Version header does not match _meta protocolVersion");
            return;
        }
    } else if (!notification) {
        mismatch("_meta protocolVersion is required");
        return;
    }

    // Mcp-Method mirrors the method.
    if (duplicated("Mcp-Method")) {
        mismatch("Mcp-Method appears more than once");
        return;
    }
    const bool has_method_header = req.has_header("Mcp-Method");
    const std::string method_header = req.get_header_value("Mcp-Method");
    if (has_method_header && method_header != mcp_req.method) {
        mismatch("Mcp-Method does not match the request method");
        return;
    }

    if (notification) {
        // The core defines no client notification over HTTP: accept and
        // ignore. One naming a removed method cannot be accepted.
        if (is_removed_modern_method(mcp_req.method)) {
            set_jsonrpc_error(res, 404, nullptr, error_code::method_not_found,
                              "Method not found: " + mcp_req.method);
            return;
        }
        res.status = 202;
        return;
    }

    if (!has_method_header) {
        mismatch("Mcp-Method header is required");
        return;
    }

    // Mcp-Name mirrors params.name / params.uri.
    const char* name_field = nullptr;
    if (mcp_req.method == "tools/call" || mcp_req.method == "prompts/get") {
        name_field = "name";
    } else if (mcp_req.method == "resources/read") {
        name_field = "uri";
    }
    if (name_field != nullptr) {
        if (duplicated("Mcp-Name")) {
            mismatch("Mcp-Name appears more than once");
            return;
        }
        const bool has_name_header = req.has_header("Mcp-Name");
        const bool has_body_name = mcp_req.params.is_object() &&
                                   mcp_req.params.contains(name_field) &&
                                   !mcp_req.params[name_field].is_null();
        if (has_name_header) {
            if (!has_body_name || !mcp_req.params[name_field].is_string()) {
                mismatch(std::string("Mcp-Name is present but params.") + name_field +
                         " is missing or not a string");
                return;
            }
            std::string decoded, reason;
            if (!decode_mirrored_header(req.get_header_value("Mcp-Name"), decoded, reason)) {
                mismatch("Mcp-Name has " + reason);
                return;
            }
            if (decoded != mcp_req.params[name_field].get<std::string>()) {
                mismatch("Mcp-Name does not match params." + std::string(name_field));
                return;
            }
        } else if (has_body_name) {
            mismatch("Mcp-Name header is required");
            return;
        }
    }

    // _meta contents (required keys, clientInfo, logLevel): answered here so
    // a handler's own -32602 stays a 200, and never as a stream.
    {
        static const json no_meta = json::object();
        json meta_error = modern_meta_error(mcp_req, meta != nullptr ? *meta : no_meta);
        if (!meta_error.is_null()) {
            res.status = 400;
            res.set_content(wire(meta_error), "application/json");
            return;
        }
    }

    // A listen is answered with its own long-lived stream.
    if (mcp_req.method == "subscriptions/listen") {
        dispatch_listen(mcp_req, authorization.result.principal, res);
        return;
    }

    // Mcp-Param-*: the arguments a tool's x-mcp-header annotations mirror.
    if (mcp_req.method == "tools/call" && mcp_req.params.is_object() &&
        mcp_req.params.contains("name") && mcp_req.params["name"].is_string()) {
        const auto reg = snapshot();
        const auto mirrored = reg->tool_headers.find(mcp_req.params["name"].get<std::string>());
        if (mirrored != reg->tool_headers.end()) {
            static const json no_arguments = json::object();
            const json& arguments = mcp_req.params.contains("arguments")
                                        ? mcp_req.params["arguments"] : no_arguments;
            for (const auto& param : mirrored->second) {
                const std::string problem = check_mirrored_param(req, param, arguments);
                if (!problem.empty()) {
                    mismatch(log_safe(problem));
                    return;
                }
            }
        }
    }

    // Streamed replies refuse unknown and removed methods before the stream
    // starts: its status is fixed at 200 once the first byte is out.
    const std::string key = modern_http_key(modern_http_seq_.fetch_add(1) + 1);
    if (wants_streamed_reply(mcp_req, req.get_header_value("Accept"))) {
        if (is_removed_modern_method(mcp_req.method) ||
            !has_method_handler(mcp_req.method)) {
            reject(404, error_code::method_not_found,
                   "Method not found: " + mcp_req.method);
            return;
        }
        dispatch_streamed_call(mcp_req, key, req.remote_addr, body, res,
                               authorization.result.principal,
                               caller_of(authorization));
        return;
    }

    std::optional<call_slot_guard> slot;
    if (is_capped_call_method(mcp_req.method) && max_concurrent_calls_ > 0) {
        if (!try_acquire_call_slot()) {
            res.set_header("Retry-After", "1");
            reject(503, error_code::internal_error, "Server busy");
            return;
        }
        slot.emplace(concurrent_calls_);
    }

    json result = process_request(mcp_req, key, req.remote_addr,
                                  authorization.result.principal, nullptr,
                                  caller_of(authorization));
    res.status = modern_status_for(result);
    res.set_content(wire(result), "application/json");
}

// The single decision point for the streamed-reply trigger: a request whose
// params._meta carries a progressToken gets a text/event-stream reply — but
// only when the client's Accept header accepts that media type. A server may
// not push a stream nobody asked for: with require_accept_header turned off,
// a client sending Accept: application/json alone (or no Accept at all) must
// keep getting inline JSON. The acceptance rules are the P02 gate's own
// (exact match, */*, type/* wildcards, q=0 rejects). The modern logLevel
// trigger lands here when stage 8 arrives; nothing else needs to change then.
bool server::wants_streamed_reply(const request& req, const std::string& accept) const {
    if (!accept_header_offers(accept, "text/event-stream")) {
        return false;
    }
    if (!req.params.is_object()) {
        return false;
    }
    if (!req.params.contains("_meta") || !req.params["_meta"].is_object()) {
        return false;
    }
    const json& meta = req.params["_meta"];
    if (meta.contains("progressToken") && !meta["progressToken"].is_null()) {
        return true;
    }
    // A modern request that asked for logs at a level streams too, so its
    // notifications/message can ride the reply stream (stage 8). The version
    // itself is checked by the routing; an unsupported version simply makes
    // the stream's final frame that error.
    if (protocol_eras_ != protocol_eras::legacy && meta.contains(kMetaProtocolVersion) &&
        meta.contains(kMetaLogLevel)) {
        return true;
    }
    return false;
}

server::stream_route_result server::register_stream_route(
    const std::string& session_id, const std::string& token_key,
    const std::string& id_key, const std::shared_ptr<event_dispatcher>& stream) {
    std::lock_guard<std::mutex> lk(stream_routes_mutex_);
    // Refuse while stopping: the sweep in stop_impl() has already run or is
    // about to, and a route registered after it would never be closed by
    // it. Reading running_ here is what closes the stop race: stop_impl()
    // stores running_ = false before taking this lock, so a registration
    // that acquires the lock after the sweep necessarily sees false.
    if (!running_) {
        return stream_route_result::stopping;
    }
    auto& routes = stream_routes_[session_id];
    // An empty token key means the request has no progress token (streaming
    // was triggered by logLevel): it carries the log route only. Nothing
    // looks an empty key up, and a bare key would collide with every other
    // tokenless stream of the session.
    if (!token_key.empty()) {
        if (routes.count(token_key) != 0) {
            // A second streamed request with a token already in flight must
            // not steal or share the route.
            return stream_route_result::duplicate_token;
        }
        routes[token_key] = stream;
    }
    // First request with this id keeps the log route; a colliding id is
    // refused by process_request's duplicate check anyway.
    routes.emplace(id_key, stream);
    return stream_route_result::ok;
}

void server::unregister_stream_route(
    const std::string& session_id, const std::string& token_key,
    const std::string& id_key, const std::shared_ptr<event_dispatcher>& stream) {
    std::lock_guard<std::mutex> lk(stream_routes_mutex_);
    auto session = stream_routes_.find(session_id);
    if (session == stream_routes_.end()) {
        return;
    }
    if (!token_key.empty()) {
        session->second.erase(token_key);
    }
    // Only the owner of the id key removes it: a colliding request keeps
    // the route of the request that claimed it first.
    auto id_it = session->second.find(id_key);
    if (id_it != session->second.end() && id_it->second == stream) {
        session->second.erase(id_it);
    }
    if (session->second.empty()) {
        stream_routes_.erase(session);
    }
}

std::shared_ptr<event_dispatcher> server::find_stream_route(
    const std::string& session_id, const std::string& key) const {
    std::lock_guard<std::mutex> lk(stream_routes_mutex_);
    auto session = stream_routes_.find(session_id);
    if (session == stream_routes_.end()) {
        return nullptr;
    }
    auto it = session->second.find(key);
    return it != session->second.end() ? it->second : nullptr;
}

void server::dispatch_streamed_call(const request& mcp_req,
                                    const std::string& session_id,
                                    const std::string& remote_addr,
                                    const json& body,
                                    httplib::Response& res,
                                    const std::string& principal,
                                    const detail::state_caller& caller,
                                    const std::shared_ptr<void>& busy) {
    // Cap first: a call over the cap is refused before any stream byte,
    // exactly like the inline path's 503. The worker takes the slot directly
    // and holds no guard on its stack: the pool task below owns the slot
    // for the whole run — including for calls whose client has already gone
    // — and the task must stay copy-constructible (thread_pool::enqueue
    // binds it into a std::function). Every refusal below releases the slot
    // by hand, the same fetch_sub the guard's destructor does.
    bool slot_held = false;
    if (is_capped_call_method(mcp_req.method) && max_concurrent_calls_ > 0) {
        if (!try_acquire_call_slot()) {
            res.set_header("Retry-After", "1");
            set_jsonrpc_error(res, 503, request_id_or_null(body),
                              error_code::internal_error, "Server busy");
            return;
        }
        slot_held = true;
    }

    // Route keys: "t:" + token for progress notifications, "i:" + request id
    // for context logs. A request without a progress token (streaming can be
    // triggered by logLevel alone) gets no token route: a bare key would
    // collide with every other tokenless stream of the session.
    std::string token_key;
    if (mcp_req.params.contains("_meta") && mcp_req.params["_meta"].contains("progressToken")) {
        token_key = "t:" + mcp_req.params["_meta"]["progressToken"].dump();
    }
    const std::string id_key = "i:" + mcp_req.id.dump();
    // The bare id as process_request keys in-flight tracking: the provider
    // below marks this request cancelled when it finds the peer gone.
    const std::string request_id = mcp_req.id.dump();

    auto stream = std::make_shared<event_dispatcher>();
    switch (register_stream_route(session_id, token_key, id_key, stream)) {
    case stream_route_result::stopping:
        // The server is going down: plain cap-shaped 503, no stream starts.
        if (slot_held) {
            concurrent_calls_.fetch_sub(1, std::memory_order_release);
        }
        res.set_header("Retry-After", "1");
        set_jsonrpc_error(res, 503, request_id_or_null(body),
                          error_code::internal_error, "Server busy");
        return;
    case stream_route_result::duplicate_token:
        // Refused before any stream byte, keeping the request id.
        if (slot_held) {
            concurrent_calls_.fetch_sub(1, std::memory_order_release);
        }
        set_jsonrpc_error(res, 400, request_id_or_null(body),
                          error_code::invalid_params, "progressToken already in use");
        return;
    case stream_route_result::ok:
        break;
    }

    try {
        thread_pool_.enqueue([this, mcp_req, session_id, remote_addr, principal,
                              stream, token_key, id_key, slot_held, caller, busy] {
            // The worker admitted this call and handed the slot over: the
            // guard gives it back on every exit path below.
            std::optional<call_slot_guard> call_slot;
            if (slot_held) {
                call_slot.emplace(concurrent_calls_);
            }
            // The route dies with the task: every exit path unregisters.
            struct route_cleaner {
                server& self;
                std::string session_id;
                std::string token_key;
                std::string id_key;
                std::shared_ptr<event_dispatcher> stream;
                ~route_cleaner() {
                    self.unregister_stream_route(session_id, token_key, id_key, stream);
                }
            } cleaner{*this, session_id, token_key, id_key, stream};

            // process_request never throws (it catches everything into a
            // JSON-RPC error), so there is always a result to hand to the
            // stream — even when the server stopped mid-call: the handler
            // saw is_cancelled(), and the finish below is a no-op on the
            // closed stream.
            json result = process_request(mcp_req, session_id, remote_addr, principal,
                                          nullptr, caller);

            // The final response is the last event and ends the stream.
            // finish() pushes it past the queue bound in one locked step,
            // so it is never dropped even when progress flooded the queue.
            stream->finish(sse_frame(result));
        });
    } catch (const std::exception& e) {
        // Pool stopped or queue full: nothing runs, so unwind everything.
        LOG_WARNING("Failed to dispatch streamed call: ", log_safe(e.what()));
        unregister_stream_route(session_id, token_key, id_key, stream);
        if (slot_held) {
            concurrent_calls_.fetch_sub(1, std::memory_order_release);
        }
        res.set_header("Retry-After", "1");
        set_jsonrpc_error(res, 503, request_id_or_null(body),
                          error_code::internal_error, "Server busy");
        return;
    }

    // Headers mirror the JSON reply exactly (no Mcp-Session-Id: the session
    // was handed to the client at initialize) plus the stream ones.
    res.set_header("Cache-Control", "no-cache");
    res.set_header("X-Accel-Buffering", "no");

    res.set_chunked_content_provider(
        "text/event-stream",
        [this, session_id, request_id, stream](size_t, httplib::DataSink& sink) {
            // Drain the request's queue until the final response went out,
            // the peer is gone, or the server is stopping. wait_event()
            // returns false on all of those; is_finished() tells the clean
            // end apart.
            while (true) {
                if (!running_) {
                    // Defense in depth: the stop sweep closes every
                    // registered stream, so this only matters for a race.
                    stream->close();
                    return false;
                }
                const bool more = stream->wait_event(
                    &sink, std::chrono::milliseconds(MCP_SSE_KEEPALIVE_MS), 0);
                if (!more) {
                    break;
                }
            }
            if (stream->is_finished() && !stream->is_closed()) {
                // Clean end: the final response was written and the queue
                // drained. sink.done() emits the chunked terminator so the
                // client sees the stream end instead of a reset.
                try {
                    sink.done();
                } catch (...) {
                }
                return true;
            }
            // Abnormal end (peer gone, dispatcher closed, stopping): the
            // handler's result, whenever it comes, is dropped — finish()
            // refuses on a closed stream.
            //
            // A dead peer while the server is still up is a disconnect:
            // mark the request cancelled the way notifications/cancelled
            // does, so a handler still running sees is_cancelled() and can
            // wind down. A session close erases the in-flight entry before
            // it closes the stream, so the mark is a no-op there — same as
            // before streamed replies, where closing a session does not
            // cancel a running call. The slot is given back when the
            // handler returns, even if that is long after this point.
            //
            // Accepted limitation: a client that vanishes before this
            // provider's first wait_event never gets probed. The handler
            // then runs to completion and its result is dropped on the
            // dead-socket write instead.
            if (running_) {
                mark_request_cancelled(session_id, request_id);
            }
            return false;
        });
}

void server::handle_mcp_get(const httplib::Request& req, httplib::Response& res) {
    const bool modern_only = protocol_eras_ == protocol_eras::modern;
    set_cors_headers(req, res, modern_only ? "POST, OPTIONS" : "GET, OPTIONS", modern_only);

    // Under the modern era there are no sessions: Mcp-Session-Id is ignored,
    // even by the auth handler.
    std::string session_id = modern_only ? "" : req.get_header_value("Mcp-Session-Id");
    const auto authorization = authorize_request(req, session_id);
    if (authorization.result.status != auth_status::authorized) {
        reject_authorization(res, authorization.result);
        return;
    }
    if (modern_only) {
        // The GET stream was removed in 2026-07-28; Last-Event-ID is never read.
        res.set_header("Allow", "POST, OPTIONS");
        set_jsonrpc_error(res, 405, nullptr, error_code::invalid_request,
                          "Method not allowed: this server speaks 2026-07-28 only");
        return;
    }
    // httplib routes HEAD here too. Attaching a stream for it would supersede
    // the session's live one, and a HEAD reply is never streamed.
    if (req.method == "HEAD") {
        res.set_header("Allow", "GET, POST, DELETE, OPTIONS");
        set_jsonrpc_error(res, 405, nullptr, error_code::invalid_request, "Method not allowed");
        return;
    }

    {
        std::string ver = !session_id.empty() ? session_protocol_version(session_id) : "";
        if (ver.empty()) ver = LATEST_MCP_VERSION;
        res.set_header("MCP-Protocol-Version", ver);
    }
    if (session_id.empty()) {
        set_jsonrpc_error(res, 400, nullptr, error_code::invalid_request,
                          "Missing Mcp-Session-Id header");
        return;
    }

    // Validate session — and its binding: a mismatched caller is answered
    // exactly like an unknown session.
    std::shared_ptr<event_dispatcher> dispatcher;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = session_dispatchers_.find(session_id);
        if (it == session_dispatchers_.end() ||
            !session_binding_matches(session_id, authorization.binding_key)) {
            set_jsonrpc_error(res, 404, nullptr, error_code::invalid_request,
                              "Session not found");
            return;
        }
        dispatcher = it->second;
    }
    touch_session(session_id, req.remote_addr);

    if (!is_session_initialized(session_id)) {
        set_jsonrpc_error(res, 400, nullptr, error_code::invalid_request,
                          "Session not initialized");
        return;
    }

    auto [vstatus, vmsg] = validate_protocol_version_header(req, session_id);
    if (vstatus != 200) {
        res.status = vstatus;
        res.set_content(
            response::create_error(nullptr, error_code::invalid_request, vmsg)
                .to_json().dump(),
            "application/json");
        return;
    }

    // Open SSE stream for server-initiated notifications (set_chunked_content_provider sets
    // Content-Type)
    res.set_header("Cache-Control", "no-cache");
    res.set_header("Connection", "keep-alive");
    // Reverse proxies buffer text/event-stream by default, swallowing
    // keepalives and delaying events until the buffer fills or the stream
    // ends. This header turns proxy buffering off (nginx and friends).
    res.set_header("X-Accel-Buffering", "no");

    // Emit an initial SSE comment immediately so clients know the stream is
    // established before the first keepalive interval elapses.
    auto sent_initial_comment = std::make_shared<std::atomic<bool>>(false);
    const auto stream = dispatcher->attach_stream();

    // Use chunked content provider — same pattern as legacy SSE
    res.set_chunked_content_provider(
        "text/event-stream",
        [this, session_id, dispatcher, sent_initial_comment, stream](size_t,
                                                                     httplib::DataSink& sink) {
            try {
                if (dispatcher->is_closed() || !running_) {
                    return false;
                }

                if (!sent_initial_comment->exchange(true, std::memory_order_acq_rel)) {
                    if (!sink.write(":\n\n", 3)) {
                        return false;
                    }
                }

                dispatcher->update_activity();
                bool result = dispatcher->wait_event(
                    &sink, std::chrono::milliseconds(MCP_SSE_KEEPALIVE_MS), stream);
                if (!result) {
                    return false;
                }
                dispatcher->update_activity();
                return true;
            } catch (...) {
                return false;
            }
        });
}

void server::handle_mcp_delete(const httplib::Request& req, httplib::Response& res) {
    const bool modern_only = protocol_eras_ == protocol_eras::modern;
    set_cors_headers(req, res, modern_only ? "POST, OPTIONS" : "DELETE, OPTIONS",
                     modern_only);

    std::string session_id = modern_only ? "" : req.get_header_value("Mcp-Session-Id");
    const auto authorization = authorize_request(req, session_id);
    if (authorization.result.status != auth_status::authorized) {
        reject_authorization(res, authorization.result);
        return;
    }
    if (modern_only) {
        // Sessions were removed in 2026-07-28: there is nothing to delete.
        res.set_header("Allow", "POST, OPTIONS");
        set_jsonrpc_error(res, 405, nullptr, error_code::invalid_request,
                          "Method not allowed: this server speaks 2026-07-28 only");
        return;
    }

    {
        std::string ver = !session_id.empty() ? session_protocol_version(session_id) : "";
        if (ver.empty()) ver = LATEST_MCP_VERSION;
        res.set_header("MCP-Protocol-Version", ver);
    }
    if (session_id.empty()) {
        set_jsonrpc_error(res, 400, nullptr, error_code::invalid_request,
                          "Missing Mcp-Session-Id header");
        return;
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (session_dispatchers_.find(session_id) == session_dispatchers_.end() ||
            !session_binding_matches(session_id, authorization.binding_key)) {
            set_jsonrpc_error(res, 404, nullptr, error_code::invalid_request,
                              "Session not found");
            return;
        }
    }
    touch_session(session_id, req.remote_addr);

    auto [vstatus, vmsg] = validate_protocol_version_header(req, session_id);
    if (vstatus != 200) {
        res.status = vstatus;
        res.set_content(
            response::create_error(nullptr, error_code::invalid_request, vmsg)
                .to_json().dump(),
            "application/json");
        return;
    }

    close_session(session_id);
    res.status = 200;
}

}  // namespace mcp
