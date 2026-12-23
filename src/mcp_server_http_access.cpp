/**
 * @file mcp_server_http_access.cpp
 * @brief Who may use the HTTP transports: Host and Origin checks, CORS and
 * authorization.
 */

#include "mcp_server_internal.h"

#include <algorithm>
#include <cctype>

namespace mcp {

using namespace detail;

namespace {

bool starts_with_case_insensitive(const std::string& value, const std::string& prefix) {
    if (value.size() < prefix.size()) {
        return false;
    }
    for (size_t i = 0; i < prefix.size(); ++i) {
        if (std::tolower(static_cast<unsigned char>(value[i])) !=
            std::tolower(static_cast<unsigned char>(prefix[i]))) {
            return false;
        }
    }
    return true;
}

bool iequals(const std::string& a, const std::string& b) {
    return a.size() == b.size() &&
           std::equal(a.begin(), a.end(), b.begin(), [](char x, char y) {
               return std::tolower(static_cast<unsigned char>(x)) ==
                      std::tolower(static_cast<unsigned char>(y));
           });
}

// Compares two strings without leaking where they diverge through timing.
// Every byte is folded into the accumulator even after a mismatch, so the
// run time depends only on the lengths, not on the first differing byte.
// Binding keys are derived from bearer tokens, and a host must not be able
// to probe a session's binding byte by byte.
bool constant_time_string_equals(const std::string& a, const std::string& b) {
    if (a.size() != b.size()) {
        return false;
    }
    unsigned char diff = 0;
    for (size_t i = 0; i < a.size(); ++i) {
        diff |= static_cast<unsigned char>(a[i]) ^ static_cast<unsigned char>(b[i]);
    }
    return diff == 0;
}

// True for the loopback addresses and names the gate accepts: "localhost",
// "127.0.0.1", and the IPv6 loopback in bracketed ("[::1]") or bare ("::1")
// form, in any case. Used for the server's bind host and for Origin/Host
// values alike.
bool is_loopback_address(const std::string& value) {
    if (value.size() >= 2 && value.front() == '[' && value.back() == ']') {
        return iequals(value.substr(1, value.size() - 2), "::1");
    }
    return iequals(value, "localhost") || iequals(value, "127.0.0.1") ||
           iequals(value, "::1");
}

// Splits "host", "host:port", "[ipv6]" or "[ipv6]:port" into its parts. A
// port, when present, must be all digits; the brackets stay in the host so
// "[::1]" remains comparable with is_loopback_address().
bool split_host_port(const std::string& value, std::string& host, std::string& port) {
    const auto all_digits = [](const std::string& s) {
        return !s.empty() &&
               std::all_of(s.begin(), s.end(), [](char c) {
                   return std::isdigit(static_cast<unsigned char>(c)) != 0;
               });
    };
    if (!value.empty() && value.front() == '[') {
        const auto close = value.find(']');
        if (close == std::string::npos) {
            return false;
        }
        host = value.substr(0, close + 1);
        const std::string tail = value.substr(close + 1);
        if (tail.empty()) {
            return true;
        }
        if (tail.front() != ':' || !all_digits(tail.substr(1))) {
            return false;
        }
        port = tail.substr(1);
        return true;
    }
    const auto colon = value.rfind(':');
    if (colon == std::string::npos) {
        host = value;
        return true;
    }
    host = value.substr(0, colon);
    port = value.substr(colon + 1);
    if (host.empty() || !all_digits(port)) {
        return false;
    }
    return true;
}

// Parses an Origin strictly as "scheme://host[:port]" with nothing after
// it. Anything else -- including the literal "null" Origin sent by
// sandboxed pages and file:// documents -- fails, so callers refuse what
// they cannot verify. The scheme is lowercased; the host keeps its form.
bool parse_origin(const std::string& origin, std::string& scheme,
                  std::string& host, std::string& port) {
    const auto sep = origin.find("://");
    if (sep == std::string::npos || sep == 0) {
        return false;
    }
    scheme = origin.substr(0, sep);
    for (char& c : scheme) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    const std::string rest = origin.substr(sep + 3);
    if (rest.empty()) {
        return false;
    }
    return split_host_port(rest, host, port);
}

// True when a Host header matches a configuration entry: the host parts
// match case-insensitively (bracketed IPv6 included), and an entry with a
// port must match the port exactly -- an entry without one accepts any.
bool host_matches_entry(const std::string& host_header, const std::string& entry) {
    std::string header_host, header_port, entry_host, entry_port;
    if (!split_host_port(host_header, header_host, header_port) ||
        !split_host_port(entry, entry_host, entry_port)) {
        return false;
    }
    if (!iequals(header_host, entry_host)) {
        return false;
    }
    return entry_port.empty() || header_port == entry_port;
}

std::string quoted_auth_parameter(const std::string& value) {
    std::string escaped;
    escaped.reserve(value.size() + 2);
    escaped.push_back('"');
    for (char c : value) {
        if (c == '\r' || c == '\n') {
            continue;
        }
        if (c == '\\' || c == '"') {
            escaped.push_back('\\');
        }
        escaped.push_back(c);
    }
    escaped.push_back('"');
    return escaped;
}

}  // namespace

// ---------------------------------------------------------------------------
// Streamable HTTP transport (2025-03-26 spec)
// ---------------------------------------------------------------------------

httplib::Server::HandlerResponse server::guard_request(const httplib::Request& req,
                                                       httplib::Response& res) const {
    // Host first: a rebinding Host makes any Origin verdict meaningless,
    // and the refusal should say so.
    const char* refusal = nullptr;
    if (!host_is_allowed(req)) {
        refusal = "Forbidden host";
    } else if (!origin_is_allowed(req)) {
        refusal = "Forbidden origin";
    }
    if (refusal == nullptr) {
        return httplib::Server::HandlerResponse::Unhandled;
    }

    set_jsonrpc_error(res, 403, nullptr, error_code::invalid_request, refusal);
    // httplib does not drain an unread request body, so this connection
    // must not be reused: without the close, the client's (or a proxy's)
    // next request would be parsed out of the leftover body bytes.
    res.set_header("Connection", "close");
    return httplib::Server::HandlerResponse::Handled;
}

bool server::host_is_allowed(const httplib::Request& req) const {
    if (std::find(allowed_hosts_.begin(), allowed_hosts_.end(), "*") !=
        allowed_hosts_.end()) {
        return true;  // explicit opt-out of the Host check
    }

    const std::string host_header = req.get_header_value("Host");
    if (!allowed_hosts_.empty()) {
        if (host_header.empty()) {
            return false;  // HTTP/1.1 requires Host; refuse while checking
        }
        for (const std::string& entry : allowed_hosts_) {
            if (host_matches_entry(host_header, entry)) {
                return true;
            }
        }
        return false;
    }

    // Empty allowlist: a loopback bind only answers its own loopback names;
    // bound elsewhere the server cannot know its public names, so there is
    // nothing to check against (the README says to set allowed_hosts then).
    if (!is_loopback_address(host_)) {
        return true;
    }
    if (host_header.empty()) {
        return false;
    }
    std::string host, port;
    if (!split_host_port(host_header, host, port)) {
        return false;
    }
    return is_loopback_address(host);
}

bool server::origin_is_allowed(const httplib::Request& req) const {
    const std::string origin = req.get_header_value("Origin");
    if (origin.empty()) {
        return true;  // non-browser clients omit Origin; nothing to check
    }
    if (std::find(allowed_origins_.begin(), allowed_origins_.end(), "*") !=
        allowed_origins_.end()) {
        return true;  // explicit opt-in to allowing any Origin
    }
    if (!allowed_origins_.empty()) {
        return std::find(allowed_origins_.begin(), allowed_origins_.end(), origin)
               != allowed_origins_.end();
    }
    // Empty allowlist (the default): only a loopback page may talk to a
    // loopback-bound server. This keeps a drive-by POST from a web page --
    // the DNS-rebinding case -- out while local development keeps working.
    // The literal "null" Origin (sandboxed frames, file:// documents) fails
    // to parse and is refused unless listed above.
    if (!is_loopback_address(host_)) {
        return false;
    }
    std::string scheme, origin_host, port;
    if (!parse_origin(origin, scheme, origin_host, port)) {
        return false;
    }
    return (scheme == "http" || scheme == "https") && is_loopback_address(origin_host);
}

void server::set_cors_headers(const httplib::Request& req,
                              httplib::Response& res,
                              const std::string& methods,
                              bool modern_response) const {
    const std::string origin = req.get_header_value("Origin");
    if (origin.empty() || !origin_is_allowed(req)) {
        return;  // no browser (or a refused one): no CORS headers
    }

    // Allow-Headers. The legacy era keeps its fixed list. Otherwise the
    // allowed set is the static names plus every Mcp-Param-* a registered
    // tool can mirror; a preflight is answered with the requested headers
    // that are in that set (in the request's spelling) so the response stays
    // bounded and reflects nothing outside it. Allow-Headers has no wildcard
    // prefix, so "Mcp-Param-*" cannot be listed.
    std::string vary = "Origin";
    std::string allow_headers =
        "Authorization, Content-Type, Accept, Mcp-Session-Id, MCP-Protocol-Version";
    if (protocol_eras_ != protocol_eras::legacy) {
        std::vector<std::string> allowed = {"Authorization", "Content-Type", "Accept",
                                            "MCP-Protocol-Version", "Mcp-Method", "Mcp-Name"};
        if (protocol_eras_ != protocol_eras::modern) {
            allowed.insert(allowed.begin() + 3, "Mcp-Session-Id");
        }
        const std::string requested = req.get_header_value("Access-Control-Request-Headers");
        if (requested.empty()) {
            allow_headers.clear();
            for (const auto& name : allowed) {
                allow_headers += (allow_headers.empty() ? "" : ", ") + name;
            }
        } else {
            for (const auto& entry : snapshot()->tool_headers) {
                for (const auto& param : entry.second) {
                    allowed.push_back(param.header);
                }
            }
            allow_headers.clear();
            size_t pos = 0;
            while (pos <= requested.size()) {
                size_t comma = requested.find(',', pos);
                if (comma == std::string::npos) comma = requested.size();
                std::string name = requested.substr(pos, comma - pos);
                const size_t b = name.find_first_not_of(" \t");
                const size_t e = name.find_last_not_of(" \t");
                name = b == std::string::npos ? "" : name.substr(b, e - b + 1);
                if (!name.empty() &&
                    std::any_of(allowed.begin(), allowed.end(),
                                [&](const std::string& a) { return iequals(a, name); })) {
                    allow_headers += (allow_headers.empty() ? "" : ", ") + name;
                }
                pos = comma + 1;
            }
            vary += ", Access-Control-Request-Headers";
        }
    }

    if (std::find(allowed_origins_.begin(), allowed_origins_.end(), "*") !=
        allowed_origins_.end()) {
        res.set_header("Access-Control-Allow-Origin", "*");
        if (vary != "Origin") res.set_header("Vary", "Access-Control-Request-Headers");
    } else {
        res.set_header("Access-Control-Allow-Origin", origin);
        res.set_header("Vary", vary);
    }
    res.set_header("Access-Control-Allow-Methods", methods);
    if (!allow_headers.empty()) {
        res.set_header("Access-Control-Allow-Headers", allow_headers);
    }
    // A modern response has no session id and no version header to expose;
    // the one header a browser client needs is the cap's Retry-After.
    res.set_header("Access-Control-Expose-Headers",
                   modern_response ? "Retry-After"
                                   : "Mcp-Session-Id, MCP-Protocol-Version");
}

server::authorization server::authorize_request(const httplib::Request& req,
                                                const std::string& session_id) const {
    auth_handler handler;
    detailed_auth_handler detailed_handler;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        handler = auth_handler_;
        detailed_handler = detailed_auth_handler_;
    }

    if (!handler && !detailed_handler) {
        // No auth configured: nothing to bind a session to.
        return {auth_result::allow(), ""};
    }

    const std::string auth = req.get_header_value("Authorization");
    constexpr const char* bearer_prefix = "Bearer ";
    if (!starts_with_case_insensitive(auth, bearer_prefix)) {
        // Empty error keeps the bare "Bearer" challenge: no credentials were
        // presented, so there is nothing to diagnose.
        return {auth_result{auth_status::unauthorized, "", ""}, ""};
    }

    std::string token = auth.substr(std::string(bearer_prefix).size());
    if (token.empty()) {
        return {auth_result{auth_status::unauthorized, "", ""}, ""};
    }

    try {
        if (detailed_handler) {
            auth_result result = detailed_handler(token, session_id);
            if (result.status != auth_status::authorized) {
                return {std::move(result), ""};
            }
            // A reported principal binds the session to that identity, so a
            // refreshed token for the same principal keeps the session. With
            // no principal reported, the raw token is the binding. Build the
            // key before moving result: reading result.principal after the
            // move would see the moved-from (empty) string.
            const std::string binding_key =
                result.principal.empty() ? "t:" + token : "p:" + result.principal;
            return {std::move(result), std::move(binding_key)};
        }
        if (!handler(token, session_id)) {
            return {auth_result::reject(), ""};
        }
    } catch (const std::exception& e) {
        LOG_WARNING("Auth handler rejected request with exception: ", log_safe(e.what()));
        return {auth_result::reject(), ""};
    } catch (...) {
        LOG_WARNING("Auth handler rejected request with unknown exception");
        return {auth_result::reject(), ""};
    }

    return {auth_result::allow(), "t:" + token};
}

bool server::session_binding_matches(const std::string& session_id,
                                     const std::string& binding_key) const {
    // Caller holds mutex_.
    auto it = session_bindings_.find(session_id);
    if (it == session_bindings_.end()) {
        // No binding recorded for this session; treat it as reachable so a
        // session created before an auth handler was configured (or by an
        // older code path) keeps working.
        return true;
    }
    if (it->second.key.empty()) {
        // Created without an auth handler: nothing to bind to.
        return true;
    }
    return constant_time_string_equals(it->second.key, binding_key);
}

void server::reject_authorization(httplib::Response& res,
                                  const auth_result& result) const {
    const bool forbidden = result.status == auth_status::forbidden;
    res.status = forbidden ? 403 : 401;

    std::string challenge = "Bearer";
    if (!result.error.empty()) {
        challenge += " error=" + quoted_auth_parameter(result.error);
    }
    if (!result.scope.empty()) {
        challenge += " scope=" + quoted_auth_parameter(result.scope);
    }
    if (!auth_resource_metadata_url_.empty()) {
        challenge += " resource_metadata=" +
                     quoted_auth_parameter(auth_resource_metadata_url_);
    }
    res.set_header("WWW-Authenticate", challenge);
    res.set_content(
        response::create_error(nullptr, error_code::invalid_request,
                               forbidden ? "Forbidden" : "Unauthorized")
            .to_json().dump(),
        "application/json");
}

std::pair<int, std::string>
server::validate_protocol_version_header(const httplib::Request& req,
                                         const std::string& session_id) const {
    std::string header = req.get_header_value("MCP-Protocol-Version");
    if (header.empty()) {
        // Spec compat: missing header implies 2025-03-26.
        return {200, ""};
    }
    if (!is_supported_version(header)) {
        return {400, "Unsupported MCP-Protocol-Version: " + header};
    }
    std::string negotiated = session_protocol_version(session_id);
    if (!negotiated.empty() && header != negotiated) {
        return {400,
            "MCP-Protocol-Version header (" + header +
            ") does not match negotiated session version (" + negotiated + ")"};
    }
    return {200, ""};
}

}  // namespace mcp
