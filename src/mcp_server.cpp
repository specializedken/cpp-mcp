/**
 * @file mcp_server.cpp
 * @brief Implementation of the MCP server
 * 
 * This file implements the server-side functionality for the Model Context Protocol.
 * Follows the 2024-11-05 basic protocol specification.
 */

#include "mcp_server.h"
#include "mcp_mrtr.h"
#include <algorithm>
#include <array>
#include <cctype>
#include <cmath>
#include <cstdlib>
#include <cerrno>
#include <charconv>
#include <climits>
#include <cstring>
#include <iomanip>
#include <random>
#include <regex>
#include <stdexcept>
#include <string_view>
#include <sys/stat.h>
#ifndef _WIN32
#include <poll.h>
#include <unistd.h>
#else
#include <io.h>
#endif

namespace {
bool file_exists(const std::string& path) {
    struct stat st;
    return ::stat(path.c_str(), &st) == 0;
}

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

// MCP request ids are strings or integers; a notification omits the id
// member entirely, so null is not a valid id.
bool is_valid_jsonrpc_id(const mcp::json& id) {
    return id.is_string() || id.is_number_integer() || id.is_number_unsigned();
}

mcp::json request_id_or_null(const mcp::json& message) {
    if (message.is_object() && message.contains("id") && is_valid_jsonrpc_id(message["id"])) {
        return message["id"];
    }
    return nullptr;
}

// Serializes a message for the wire. Host data can hold invalid UTF-8, and a
// plain dump() throws on it, which loses the whole reply.
std::string wire(const mcp::json& message) {
    return message.dump(-1, ' ', false, mcp::json::error_handler_t::replace);
}

// One SSE frame for a JSON-RPC message: the framing every stream sink uses
// for notifications and responses — the session dispatcher's queue, a
// streamed POST reply's queue.
std::string sse_frame(const mcp::json& message) {
    std::stringstream ss;
    ss << "event: message\r\ndata: " << wire(message) << "\r\n\r\n";
    return ss.str();
}

// Methods that count against the concurrent-call cap: the ones that can run
// long enough to occupy a worker. Everything else (tools/list, ping,
// prompts/list, resources/list, notifications, ...) is cheap and never capped.
bool is_capped_call_method(const std::string& method) {
    return method == "tools/call" || method == "resources/read" ||
           method == "prompts/get";
}

// The reserved per-request _meta keys of the 2026-07-28 revision.
constexpr const char* kMetaProtocolVersion = "io.modelcontextprotocol/protocolVersion";
constexpr const char* kMetaClientCapabilities = "io.modelcontextprotocol/clientCapabilities";
constexpr const char* kMetaClientInfo = "io.modelcontextprotocol/clientInfo";
constexpr const char* kMetaLogLevel = "io.modelcontextprotocol/logLevel";
constexpr const char* kMetaServerInfo = "io.modelcontextprotocol/serverInfo";
constexpr const char* kMetaSubscriptionId = "io.modelcontextprotocol/subscriptionId";

// How long stop() lets a stdio client take nothing before it gives up on
// writing to it.
constexpr std::chrono::milliseconds kStdioStopStall{1000};

// Methods the 2026-07-28 revision removed from the core: sessions and the
// initialize handshake, ping, session logging, roots notifications, resource
// subscriptions (subscriptions/listen replaces them) and the tasks extension.
// A modern request for one of them gets -32601. The transport-level removals
// (the GET stream, Mcp-Session-Id) are the transport's concern, stage 9.
bool is_removed_modern_method(const std::string& method) {
    static const std::vector<std::string> removed = {
        "initialize", "notifications/initialized", "ping", "logging/setLevel",
        "notifications/roots/list_changed", "resources/subscribe",
        "resources/unsubscribe", "tasks/list", "tasks/result",
        "notifications/elicitation/complete"};
    return std::find(removed.begin(), removed.end(), method) != removed.end();
}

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

// Strict standard-alphabet Base64 with padding: no whitespace, no URL
// alphabet, padding only at the very end.
bool base64_decode_strict(const std::string& in, std::string& out) {
    out.clear();
    if (in.size() % 4 != 0) {
        return false;
    }
    const auto value_of = [](char c) -> int {
        if (c >= 'A' && c <= 'Z') return c - 'A';
        if (c >= 'a' && c <= 'z') return c - 'a' + 26;
        if (c >= '0' && c <= '9') return c - '0' + 52;
        if (c == '+') return 62;
        if (c == '/') return 63;
        return -1;
    };
    for (size_t i = 0; i < in.size(); i += 4) {
        int v[4] = {0, 0, 0, 0};
        int pad = 0;
        for (int j = 0; j < 4; ++j) {
            const char c = in[i + j];
            if (c == '=') {
                if (i + 4 != in.size() || j < 2) {
                    return false;
                }
                ++pad;
            } else {
                if (pad != 0) {
                    return false;
                }
                v[j] = value_of(c);
                if (v[j] < 0) {
                    return false;
                }
            }
        }
        const unsigned n = (static_cast<unsigned>(v[0]) << 18) |
                           (static_cast<unsigned>(v[1]) << 12) |
                           (static_cast<unsigned>(v[2]) << 6) |
                           static_cast<unsigned>(v[3]);
        out.push_back(static_cast<char>((n >> 16) & 0xff));
        if (pad < 2) out.push_back(static_cast<char>((n >> 8) & 0xff));
        if (pad < 1) out.push_back(static_cast<char>(n & 0xff));
    }
    return true;
}

// Decodes the value of a header that mirrors a body field (Mcp-Name,
// Mcp-Param-*): the "=?base64?...?=" sentinel (case-sensitive) is Base64 of
// the UTF-8 value; anything else must be a plain ASCII field value (visible
// characters, interior space or tab). Returns false with a reason otherwise.
bool decode_mirrored_header(const std::string& raw, std::string& out,
                            std::string& reason) {
    static const std::string prefix = "=?base64?";
    static const std::string suffix = "?=";
    if (raw.size() >= prefix.size() + suffix.size() &&
        raw.compare(0, prefix.size(), prefix) == 0 &&
        raw.compare(raw.size() - suffix.size(), suffix.size(), suffix) == 0) {
        const std::string payload =
            raw.substr(prefix.size(), raw.size() - prefix.size() - suffix.size());
        if (!base64_decode_strict(payload, out)) {
            reason = "invalid Base64";
            return false;
        }
        return true;
    }
    for (const char ch : raw) {
        const unsigned char c = static_cast<unsigned char>(ch);
        if (!((c >= 0x21 && c <= 0x7e) || c == ' ' || c == '\t')) {
            reason = "invalid characters";
            return false;
        }
    }
    out = raw;
    return true;
}

// The HTTP status of a modern reply that went through process_request: the
// protocol errors with a mandated status, and nothing else. A handler's own
// errors (a tool failure, invalid params, an internal error) stay 200, the
// same as the legacy path.
int modern_status_for(const mcp::json& result) {
    if (result.is_object() && result.contains("error") && result["error"].is_object() &&
        result["error"].contains("code") && result["error"]["code"].is_number_integer()) {
        const int code = result["error"]["code"].get<int>();
        if (code == static_cast<int>(mcp::error_code::header_mismatch) ||
            code == static_cast<int>(mcp::error_code::missing_required_client_capability) ||
            code == static_cast<int>(mcp::error_code::unsupported_protocol_version)) {
            return 400;
        }
        if (code == static_cast<int>(mcp::error_code::method_not_found)) {
            return 404;
        }
    }
    return 200;
}

// A header name token character (RFC 9110 5.6.2).
bool is_tchar(char c) {
    const unsigned char u = static_cast<unsigned char>(c);
    return std::isalnum(u) != 0 || c == '!' || c == '#' || c == '$' || c == '%' ||
           c == '&' || c == '\'' || c == '*' || c == '+' || c == '-' || c == '.' ||
           c == '^' || c == '_' || c == '`' || c == '|' || c == '~';
}

constexpr double kMaxSafeInteger = 9007199254740991.0;  // 2^53 - 1

// The primitive type an x-mcp-header parameter declares: a single string
// type, or an array holding exactly one allowed type besides "null".
std::string mirrored_type_of(const mcp::json& property) {
    if (!property.contains("type")) {
        return "";
    }
    const mcp::json& type = property["type"];
    const auto allowed = [](const std::string& t) {
        return t == "string" || t == "integer" || t == "boolean";
    };
    if (type.is_string()) {
        return allowed(type.get<std::string>()) ? type.get<std::string>() : "";
    }
    if (type.is_array()) {
        std::string found;
        for (const auto& member : type) {
            if (!member.is_string()) {
                return "";
            }
            const std::string t = member.get<std::string>();
            if (t == "null") {
                continue;
            }
            if (!allowed(t) || !found.empty()) {
                return "";
            }
            found = t;
        }
        return found;
    }
    return "";
}

// Parses a header's integer text: an optional minus, digits, an optional
// fraction and exponent, finite. "42.0" is the number 42.
bool parse_header_number(const std::string& text, double& value) {
    size_t i = 0;
    if (i < text.size() && text[i] == '-') ++i;
    const size_t int_start = i;
    while (i < text.size() && std::isdigit(static_cast<unsigned char>(text[i]))) ++i;
    if (i == int_start) return false;
    if (i < text.size() && text[i] == '.') {
        ++i;
        const size_t frac_start = i;
        while (i < text.size() && std::isdigit(static_cast<unsigned char>(text[i]))) ++i;
        if (i == frac_start) return false;
    }
    if (i < text.size() && (text[i] == 'e' || text[i] == 'E')) {
        ++i;
        if (i < text.size() && (text[i] == '+' || text[i] == '-')) ++i;
        const size_t exp_start = i;
        while (i < text.size() && std::isdigit(static_cast<unsigned char>(text[i]))) ++i;
        if (i == exp_start) return false;
    }
    if (i != text.size()) return false;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
    return result.ec == std::errc() && result.ptr == text.data() + text.size() &&
           std::isfinite(value);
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

// Splits a stdio byte stream into newline-delimited frames and enforces the
// frame size limit: a line longer than max_frame is dropped whole and
// reported once through on_oversize, so the next frame starts aligned. An
// empty line is skipped, and a trailing partial line at end of input still
// counts as a frame. max_frame of 0 means no limit.
class stdio_frame_splitter {
public:
    stdio_frame_splitter(size_t max_frame,
                         std::function<void(const std::string&)> on_frame,
                         std::function<void()> on_oversize)
        : max_frame_(max_frame), on_frame_(std::move(on_frame)),
          on_oversize_(std::move(on_oversize)) {}

    void feed(const char* data, size_t len) {
        for (size_t i = 0; i < len; ++i) {
            const char c = data[i];
            if (c == '\n') {
                if (discarding_) {
                    discarding_ = false;
                    on_oversize_();
                } else if (!line_.empty()) {
                    on_frame_(line_);
                }
                line_.clear();
            } else if (!discarding_) {
                line_.push_back(c);
                if (max_frame_ > 0 && line_.size() > max_frame_) {
                    discarding_ = true;
                    line_.clear();
                }
            }
        }
    }

    void finish() {
        if (discarding_) {
            discarding_ = false;
            on_oversize_();
        } else if (!line_.empty()) {
            on_frame_(line_);
        }
        line_.clear();
    }

private:
    size_t max_frame_;
    std::function<void(const std::string&)> on_frame_;
    std::function<void()> on_oversize_;
    std::string line_;
    bool discarding_ = false;
};

void set_jsonrpc_error(httplib::Response& res,
                       int status,
                       const mcp::json& id,
                       mcp::error_code code,
                       const std::string& message,
                       const mcp::json& data = mcp::json::object()) {
    res.status = status;
    res.set_content(wire(mcp::response::create_error(id, code, message, data).to_json()),
                    "application/json");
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

// Escape one request-derived string before it reaches the logs. Control
// characters (which could forge a log line or paint a terminal) become
// visible \xNN text, and anything past 256 bytes is cut with a marker naming
// the original length so one hostile argument cannot bloat a line. Valid
// UTF-8 above 0x7F is left alone: it is printable text, not a control code.
// The cap is applied to the escaped output in whole units, so neither a
// \xNN escape nor a multi-byte UTF-8 sequence is ever split.
std::string log_safe(std::string_view value) {
    static constexpr size_t kMaxLoggedBytes = 256;

    std::string out;
    out.reserve(kMaxLoggedBytes + 24);
    bool cut = false;

    for (size_t i = 0; i < value.size(); ++i) {
        const unsigned char c = static_cast<unsigned char>(value[i]);
        if (c < 0x20 || c == 0x7F) {
            // One \xNN unit, copied whole or not at all.
            if (out.size() + 4 > kMaxLoggedBytes) {
                cut = true;
                break;
            }
            static const char hex[] = "0123456789abcdef";
            out += '\\';
            out += 'x';
            out += hex[(c >> 4) & 0x0F];
            out += hex[c & 0x0F];
        } else if (c >= 0x80) {
            // Copy the whole UTF-8 sequence as one unit so a cut cannot
            // split it; an invalid lead byte simply travels on its own.
            size_t seq_len = 1;
            if ((c & 0xE0) == 0xC0) seq_len = 2;
            else if ((c & 0xF0) == 0xE0) seq_len = 3;
            else if ((c & 0xF8) == 0xF0) seq_len = 4;
            if (i + seq_len > value.size() || out.size() + seq_len > kMaxLoggedBytes) {
                cut = true;
                break;
            }
            out.append(value, i, seq_len);
            i += seq_len - 1;
        } else {
            if (out.size() + 1 > kMaxLoggedBytes) {
                cut = true;
                break;
            }
            out += static_cast<char>(c);
        }
    }

    if (cut) {
        out += "...(";
        out += std::to_string(value.size());
        out += " bytes)";
    }
    return out;
}

// Session ids are truncated for the logs: the first 8 characters plus an
// ellipsis. A log reader must not be able to lift a usable session id out of
// the logs; 8 hex characters are far short of a full UUID and still enough
// to correlate lines that refer to the same session. The truncated id also
// goes through log_safe so a crafted id cannot smuggle control characters.
std::string log_session(const std::string& session_id) {
    const std::string truncated =
        session_id.size() > 8 ? session_id.substr(0, 8) + "..." : session_id;
    return log_safe(truncated);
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

// True when a Content-Type header is exactly the application/json media
// type: parameters such as charset are allowed, and the case does not
// matter.
bool content_type_is_json(const std::string& content_type) {
    const auto semicolon = content_type.find(';');
    std::string media = content_type.substr(0, semicolon);
    const auto first = media.find_first_not_of(" \t");
    const auto last = media.find_last_not_of(" \t");
    if (first == std::string::npos) {
        return false;
    }
    media = media.substr(first, last - first + 1);
    for (char& c : media) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return media == "application/json";
}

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

std::string mcp_exception_message(const mcp::mcp_exception& exception,
                                  bool expose_error_details,
                                  const std::string& fallback) {
    if (exception.code() == mcp::error_code::internal_error &&
        !expose_error_details) {
        return fallback;
    }
    return exception.what();
}

bool validate_schema_type(const mcp::json& schema,
                          const mcp::json& value,
                          const std::string& path,
                          std::string& error);

size_t utf8_code_point_count(const std::string& value) {
    size_t count = 0;
    for (unsigned char c : value) {
        if ((c & 0xc0) != 0x80) {
            ++count;
        }
    }
    return count;
}

bool schema_type_matches(const std::string& type, const mcp::json& value) {
    if (type == "object") return value.is_object();
    if (type == "array") return value.is_array();
    if (type == "string") return value.is_string();
    if (type == "number") return value.is_number();
    if (type == "integer") {
        return value.is_number_integer() || value.is_number_unsigned();
    }
    if (type == "boolean") return value.is_boolean();
    if (type == "null") return value.is_null();
    return false;
}

bool validate_size_constraint(const mcp::json& schema, const char* keyword,
                              size_t actual, bool minimum, const std::string& path,
                              const char* failure, std::string& error) {
    if (!schema.contains(keyword)) {
        return true;
    }
    // JSON Schema bounds are non-negative integers, and 3.0 is one. A bound
    // that is not one fails closed rather than going silently unenforced.
    const auto& bound = schema[keyword];
    const double limit = bound.is_number() ? bound.get<double>() : -1;
    if (limit < 0 || std::trunc(limit) != limit) {
        error = path + " has invalid " + keyword + " schema";
        return false;
    }
    const auto size = static_cast<double>(actual);
    if (minimum ? size < limit : size > limit) {
        error = path + failure;
        return false;
    }
    return true;
}

bool validate_schema_combinators(const mcp::json& schema,
                                 const mcp::json& value,
                                 const std::string& path,
                                 std::string& error) {
    if (schema.contains("allOf")) {
        if (!schema["allOf"].is_array()) {
            error = path + " has invalid allOf schema";
            return false;
        }
        for (const auto& subschema : schema["allOf"]) {
            if (!validate_schema_type(subschema, value, path, error)) {
                return false;
            }
        }
    }

    if (schema.contains("anyOf")) {
        if (!schema["anyOf"].is_array() || schema["anyOf"].empty()) {
            error = path + " has invalid anyOf schema";
            return false;
        }
        bool matched = false;
        for (const auto& subschema : schema["anyOf"]) {
            std::string ignored;
            if (validate_schema_type(subschema, value, path, ignored)) {
                matched = true;
                break;
            }
        }
        if (!matched) {
            error = path + " must match at least one anyOf schema";
            return false;
        }
    }

    if (schema.contains("oneOf")) {
        if (!schema["oneOf"].is_array() || schema["oneOf"].empty()) {
            error = path + " has invalid oneOf schema";
            return false;
        }
        size_t matches = 0;
        for (const auto& subschema : schema["oneOf"]) {
            std::string ignored;
            if (validate_schema_type(subschema, value, path, ignored)) {
                ++matches;
            }
        }
        if (matches != 1) {
            error = path + " must match exactly one oneOf schema";
            return false;
        }
    }

    if (schema.contains("not")) {
        std::string ignored;
        if (validate_schema_type(schema["not"], value, path, ignored)) {
            error = path + " matches a forbidden schema";
            return false;
        }
    }

    return true;
}

bool validate_object_schema(const mcp::json& schema,
                            const mcp::json& value,
                            const std::string& path,
                            std::string& error) {
    if (!value.is_object()) {
        error = path + " must be an object";
        return false;
    }

    if (!validate_size_constraint(schema, "minProperties", value.size(), true, path,
                                  " has too few properties", error) ||
        !validate_size_constraint(schema, "maxProperties", value.size(), false, path,
                                  " has too many properties", error)) {
        return false;
    }

    if (schema.contains("required") && !schema["required"].is_array()) {
        error = path + " has invalid required schema";
        return false;
    }
    if (schema.contains("required")) {
        for (const auto& required : schema["required"]) {
            if (!required.is_string()) {
                error = path + " has non-string required property";
                return false;
            }
            const auto key = required.get<std::string>();
            if (!value.contains(key)) {
                error = "Missing required parameter '" + key + "'";
                return false;
            }
        }
    }

    if (schema.contains("properties") && !schema["properties"].is_object()) {
        error = path + " has invalid properties schema";
        return false;
    }
    if (schema.contains("properties")) {
        const auto& properties = schema["properties"];
        for (const auto& [key, property_schema] : properties.items()) {
            if (!value.contains(key)) {
                continue;
            }
            if (!validate_schema_type(property_schema, value[key], path + "." + key, error)) {
                return false;
            }
        }
    }

    if (schema.contains("additionalProperties")) {
        const auto& additional = schema["additionalProperties"];
        if (!additional.is_boolean() && !additional.is_object()) {
            error = path + " has invalid additionalProperties schema";
            return false;
        }
        for (const auto& [key, item] : value.items()) {
            const bool declared = schema.contains("properties") &&
                                  schema["properties"].contains(key);
            if (declared) {
                continue;
            }
            if (additional.is_boolean() && !additional.get<bool>()) {
                error = "Unexpected parameter '" + key + "'";
                return false;
            }
            if (additional.is_object() &&
                !validate_schema_type(additional, item, path + "." + key, error)) {
                return false;
            }
        }
    }

    return true;
}

bool validate_schema_type(const mcp::json& schema,
                          const mcp::json& value,
                          const std::string& path,
                          std::string& error) {
    if (schema.is_boolean()) {
        if (schema.get<bool>()) {
            return true;
        }
        error = path + " is not allowed";
        return false;
    }
    if (!schema.is_object()) {
        error = path + " has an invalid JSON Schema";
        return false;
    }

    static const std::array<const char*, 13> unsupported_keywords = {
        "$ref", "$dynamicRef", "contains", "dependentSchemas", "else", "if",
        "maxContains", "minContains", "patternProperties", "prefixItems",
        "propertyNames", "then", "unevaluatedProperties"
    };
    for (const char* keyword : unsupported_keywords) {
        if (schema.contains(keyword)) {
            error = path + " uses unsupported JSON Schema keyword '" + keyword + "'";
            return false;
        }
    }

    if (schema.contains("const") && value != schema["const"]) {
        error = path + " must equal the schema's const value";
        return false;
    }
    if (schema.contains("enum")) {
        if (!schema["enum"].is_array() || schema["enum"].empty()) {
            error = path + " has invalid enum schema";
            return false;
        }
        bool matched = false;
        for (const auto& candidate : schema["enum"]) {
            if (candidate == value) {
                matched = true;
                break;
            }
        }
        if (!matched) {
            error = path + " must be one of the allowed values";
            return false;
        }
    }

    if (!validate_schema_combinators(schema, value, path, error)) {
        return false;
    }

    if (schema.contains("type")) {
        bool matched = false;
        if (schema["type"].is_string()) {
            const auto expected_type = schema["type"].get<std::string>();
            matched = schema_type_matches(expected_type, value);
            if (!matched) {
                error = path + " must be of type '" + expected_type + "'";
                return false;
            }
        } else if (schema["type"].is_array()) {
            for (const auto& type : schema["type"]) {
                if (!type.is_string()) {
                    error = path + " has invalid type schema";
                    return false;
                }
                if (schema_type_matches(type.get<std::string>(), value)) {
                    matched = true;
                }
            }
        } else {
            error = path + " has invalid type schema";
            return false;
        }
        if (!matched) {
            error = path + " has the wrong type";
            return false;
        }
    }

    if (value.is_object()) {
        return validate_object_schema(schema, value, path, error);
    }

    if (value.is_array()) {
        if (!validate_size_constraint(schema, "minItems", value.size(), true, path,
                                      " has too few items", error) ||
            !validate_size_constraint(schema, "maxItems", value.size(), false, path,
                                      " has too many items", error)) {
            return false;
        }
        if (schema.contains("uniqueItems") && !schema["uniqueItems"].is_boolean()) {
            error = path + " has invalid uniqueItems schema";
            return false;
        }
        if (schema.value("uniqueItems", false)) {
            for (size_t i = 0; i < value.size(); ++i) {
                for (size_t j = i + 1; j < value.size(); ++j) {
                    if (value[i] == value[j]) {
                        error = path + " must contain unique items";
                        return false;
                    }
                }
            }
        }
        if (schema.contains("items")) {
            for (size_t i = 0; i < value.size(); ++i) {
                if (!validate_schema_type(schema["items"], value[i],
                                          path + "[" + std::to_string(i) + "]", error)) {
                    return false;
                }
            }
        }
        return true;
    }

    if (value.is_string()) {
        const auto string_value = value.get<std::string>();
        const size_t length = utf8_code_point_count(string_value);
        if (!validate_size_constraint(schema, "minLength", length, true, path,
                                      " is too short", error) ||
            !validate_size_constraint(schema, "maxLength", length, false, path,
                                      " is too long", error)) {
            return false;
        }
        if (schema.contains("pattern")) {
            if (!schema["pattern"].is_string()) {
                error = path + " has invalid pattern schema";
                return false;
            }
            try {
                const std::regex pattern(schema["pattern"].get<std::string>());
                if (!std::regex_search(string_value, pattern)) {
                    error = path + " does not match the required pattern";
                    return false;
                }
            } catch (const std::regex_error&) {
                error = path + " has invalid pattern schema";
                return false;
            }
        }
        return true;
    }

    if (value.is_number()) {
        const double number = value.get<double>();
        if (schema.contains("minimum") && schema["minimum"].is_number() &&
            number < schema["minimum"].get<double>()) {
            error = path + " is below the minimum";
            return false;
        }
        if (schema.contains("maximum") && schema["maximum"].is_number() &&
            number > schema["maximum"].get<double>()) {
            error = path + " is above the maximum";
            return false;
        }
        if (schema.contains("exclusiveMinimum") && schema["exclusiveMinimum"].is_number() &&
            number <= schema["exclusiveMinimum"].get<double>()) {
            error = path + " must be greater than the exclusive minimum";
            return false;
        }
        if (schema.contains("exclusiveMaximum") && schema["exclusiveMaximum"].is_number() &&
            number >= schema["exclusiveMaximum"].get<double>()) {
            error = path + " must be less than the exclusive maximum";
            return false;
        }
        if (schema.contains("multipleOf") && schema["multipleOf"].is_number()) {
            const double divisor = schema["multipleOf"].get<double>();
            if (divisor <= 0.0 ||
                std::abs(std::remainder(number, divisor)) > 1e-9 * std::max(1.0, std::abs(number))) {
                error = path + " must be a multiple of the configured value";
                return false;
            }
        }
    }

    return true;
}

int64_t unix_now() {
    return static_cast<int64_t>(
        std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
}

bool validate_tool_arguments(const mcp::json& schema,
                             const mcp::json& args,
                             std::string& error) {
    return validate_schema_type(schema, args, "arguments", error);
}

// Marks threads that run on a server's behalf: its HTTP and legacy pool
// workers, heartbeat and maintenance threads, and whichever thread is running
// its shutdown. Shutdown joins those threads, so stop() and ~server() must
// know when they are on one. Marking the threads, not each callback entry
// point, covers every callback a thread runs, including future ones.
thread_local const mcp::server* current_server = nullptr;
struct server_thread_scope {
    const mcp::server* previous;
    explicit server_thread_scope(const mcp::server* owner) : previous(current_server) {
        current_server = owner;
    }
    ~server_thread_scope() { current_server = previous; }
};

// httplib's worker pool, with each request marked as running on a server thread.
class server_task_queue : public httplib::TaskQueue {
  public:
    server_task_queue(const mcp::server* owner, size_t threads, size_t max_queued)
        : owner_(owner), pool_(threads, max_queued) {}
    bool enqueue(std::function<void()> fn) override {
        return pool_.enqueue([owner = owner_, fn = std::move(fn)] {
            server_thread_scope scope(owner);
            fn();
        });
    }
    void shutdown() override { pool_.shutdown(); }

  private:
    const mcp::server* owner_;
    httplib::ThreadPool pool_;
};
} // anonymous namespace

namespace mcp {


server::server(const server::configuration& conf)
    : host_(conf.host)
    , port_(conf.port)
    , registry_(std::make_shared<registry>(
          registry{conf.name, conf.version, json(), {}, {}, {}, {}, {}}))
    , sse_endpoint_(conf.sse_endpoint)
    , msg_endpoint_(conf.msg_endpoint)
    , mcp_endpoint_(conf.mcp_endpoint)
    , thread_pool_(conf.threadpool_size, conf.max_queued_tasks)
    , max_sessions_(conf.max_sessions)
    , session_timeout_(conf.session_timeout)
    , allowed_origins_(conf.allowed_origins)
    , allowed_hosts_(conf.allowed_hosts)
    , enable_legacy_sse_transport_(conf.enable_legacy_sse_transport)
    , require_accept_header_(conf.require_accept_header)
    , expose_error_details_(conf.expose_error_details)
    , auth_resource_metadata_url_(conf.auth_resource_metadata_url)
    , max_request_body_size_(conf.max_request_body_size)
    , max_json_depth_(conf.max_json_depth)
    , max_queued_http_requests_(conf.max_queued_http_requests)
    , http_thread_pool_size_(conf.http_thread_pool_size > 0 ? conf.http_thread_pool_size : 64)
    , read_timeout_sec_(conf.read_timeout_sec)
    , write_timeout_sec_(conf.write_timeout_sec)
    , keep_alive_timeout_sec_(conf.keep_alive_timeout_sec)
    , max_concurrent_calls_(conf.max_concurrent_calls)
    , protocol_eras_(conf.protocol_eras)
    , cache_ttl_ms_(conf.cache_ttl_ms)
    , cache_scope_(conf.cache_scope)
    , cache_overrides_(conf.cache_overrides)
{
    max_subscriptions_ = conf.max_subscriptions;
    max_subscriptions_per_principal_ = conf.max_subscriptions_per_principal;
    max_subscription_queue_ = conf.max_subscription_queue;
    max_resource_subscriptions_ = conf.max_resource_subscriptions;
    request_state_codec_ = conf.request_state_codec;
    request_state_ttl_sec_ = conf.request_state_ttl_sec;
    max_request_state_bytes_ = conf.max_request_state_bytes;

    #ifdef MCP_SSL
    if (conf.ssl.server_cert_path && conf.ssl.server_private_key_path) {
        if (!file_exists(*conf.ssl.server_cert_path)) {
            LOG_ERROR("SSL certificate file '", *conf.ssl.server_cert_path, "' not found");
        }

        if (!file_exists(*conf.ssl.server_private_key_path)) {
            LOG_ERROR("SSL key file '", *conf.ssl.server_private_key_path, "' not found");
        }

        http_server_ = std::make_unique<httplib::SSLServer>(conf.ssl.server_cert_path->c_str(),
            conf.ssl.server_private_key_path->c_str());
    } else {
        http_server_ = std::make_unique<httplib::Server>();
    }
    #else
     http_server_ = std::make_unique<httplib::Server>();
    #endif

    // Override httplib's default task queue (max(8, hardware_concurrency()-1)).
    // Each active SSE chunked content provider parks one httplib worker for
    // the lifetime of the stream, which on small embedded hosts (4-core
    // NanoPi) means a handful of concurrent clients can starve the server of
    // capacity to handle anything else — including the POST traffic those
    // same SSE clients depend on. Setting our own pool size decouples the
    // ceiling from hardware_concurrency.
    unsigned int pool_size = http_thread_pool_size_;
    size_t max_queued_http_requests = max_queued_http_requests_;
    http_server_->new_task_queue = [this, pool_size,
                                    max_queued_http_requests]() -> httplib::TaskQueue* {
        return new server_task_queue(this, pool_size, max_queued_http_requests);
    };

    if (max_request_body_size_ > 0) {
        http_server_->set_payload_max_length(max_request_body_size_);
    }

    http_server_->set_exception_handler([this](const httplib::Request& req,
                                               httplib::Response& res,
                                               std::exception_ptr ep) {
        try {
            if (ep) {
                std::rethrow_exception(ep);
            }
        } catch (const std::exception& e) {
            LOG_ERROR("Unhandled HTTP handler exception: ", log_safe(e.what()));
        } catch (...) {
            LOG_ERROR("Unhandled unknown HTTP handler exception");
        }

        // set_cors_headers only emits headers for an allowed Origin, so
        // this is safe (and useful) for any request that got this far.
        set_cors_headers(req, res, "GET, POST, DELETE, OPTIONS");
        set_jsonrpc_error(res, 500, nullptr, error_code::internal_error, "Internal error");
    });

    // server/discover is the modern era's entry point, and servers MUST
    // implement it. Installed unconditionally: unlike the list handlers it
    // does not depend on anything having been registered. The finisher adds
    // resultType, the server info and the cache hints on the way out.
    if (method_handlers_.find("server/discover") == method_handlers_.end()) {
        method_handlers_["server/discover"] =
            [this](const json& params, const request_context& ctx) -> json {
                auto reg = snapshot();
                json result;
                result["supportedVersions"] = supported_mcp_versions(protocol_eras_);
                // The capability set is open and app-configured; report it
                // as configured. A null default becomes an empty object,
                // which is what the schema asks for.
                // A modern caller is also told which change notifications
                // subscriptions/listen will deliver.
                if (ctx.modern_request) {
                    result["capabilities"] = modern_capabilities(*reg);
                } else {
                    result["capabilities"] =
                        reg->capabilities.is_object() ? reg->capabilities : json::object();
                }
                if (!reg->instructions.empty()) {
                    result["instructions"] = reg->instructions;
                }
                return result;
            };
    }
}

server::~server() {
    if (current_server == this) {
        // Shutdown joins this thread and then frees state it is still using.
        LOG_ERROR("mcp::server destroyed from one of its own threads; "
                  "destroy it from a thread the server does not own");
        std::terminate();
    }
    stop();
}


bool server::start(bool blocking) {
    if (stop_in_progress_) {
        return false;
    }
    if (running_) {
        return true;  // Already running
    }
    
    LOG_INFO("Starting MCP server on ", host_, ":", port_);

    if (request_state_codec_ && request_state_ttl_sec_ == 0) {
        LOG_WARNING("request_state_ttl_sec is 0: every requestState has expired "
                    "by the time it comes back");
    }
#ifndef MCP_SSL
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (request_state_codec_ && (auth_handler_ || detailed_auth_handler_)) {
            LOG_WARNING("Built without MCP_SSL: no requestState is sent to or "
                        "accepted from an authenticated caller unless the auth "
                        "handler reports a principal");
        }
    }
#endif

    // Origin/Host gate: runs for every request -- including OPTIONS and the
    // static files of set_mount_point -- before any route, so no handler can
    // be reached through a rebinding Host or a cross-site Origin. httplib
    // replaces a previously installed handler, so restarting does not stack
    // gates.
    http_server_->set_pre_routing_handler(
        [this](const httplib::Request& req, httplib::Response& res) {
            return guard_request(req, res);
        });

    // Setup CORS handling
    http_server_->Options(".*", [this](const httplib::Request& req, httplib::Response& res) {
        // Under the modern era only POST exists; the preflight says so.
        const bool modern_only = protocol_eras_ == protocol_eras::modern;
        set_cors_headers(req, res,
                         modern_only ? "POST, OPTIONS" : "GET, POST, DELETE, OPTIONS",
                         modern_only);
        res.status = 204; // No Content
    });

    if (enable_legacy_sse_transport_) {
        // Setup JSON-RPC endpoint (legacy HTTP+SSE transport)
        http_server_->Post(msg_endpoint_.c_str(), [this](const httplib::Request& req, httplib::Response& res) {
            this->handle_jsonrpc(req, res);
            LOG_INFO(req.remote_addr, ":", req.remote_port, " - \"POST ", log_safe(req.path),
                     " HTTP/1.1\" ", res.status);
        });

        // Setup SSE endpoint (legacy 2024-11-05 transport)
        http_server_->Get(sse_endpoint_.c_str(), [this](const httplib::Request& req, httplib::Response& res) {
            this->handle_sse(req, res);
            LOG_INFO(req.remote_addr, ":", req.remote_port, " - \"GET ", log_safe(req.path),
                     " HTTP/1.1\" ", res.status);
        });
    }

    // Streamable HTTP transport (2025-03-26)
    http_server_->Post(mcp_endpoint_.c_str(), [this](const httplib::Request& req, httplib::Response& res) {
        this->handle_mcp_post(req, res);
        LOG_INFO(req.remote_addr, ":", req.remote_port, " - \"POST ", log_safe(req.path),
                 " HTTP/1.1\" ", res.status);
    });

    http_server_->Get(mcp_endpoint_.c_str(), [this](const httplib::Request& req, httplib::Response& res) {
        this->handle_mcp_get(req, res);
        LOG_INFO(req.remote_addr, ":", req.remote_port, " - \"GET ", log_safe(req.path),
                 " HTTP/1.1\" ", res.status);
    });

    http_server_->Delete(mcp_endpoint_.c_str(), [this](const httplib::Request& req, httplib::Response& res) {
        this->handle_mcp_delete(req, res);
        LOG_INFO(req.remote_addr, ":", req.remote_port, " - \"DELETE ", log_safe(req.path),
                 " HTTP/1.1\" ", res.status);
    });
    
    start_maintenance_thread();

    // SO_REUSEADDR only -- explicitly NOT httplib's default, which sets
    // SO_REUSEPORT wherever the platform defines it (Linux, macOS). Under
    // SO_REUSEPORT a second process binds the same port happily and the
    // kernel load-balances connections between them, so two servers both
    // report success and each sees an arbitrary half of the traffic. For a
    // control interface that is worse than failing: the operator gets a
    // server that works when tested and drops requests in production.
    //
    // SO_REUSEADDR keeps the property actually wanted -- rebinding a port
    // left in TIME_WAIT by a previous run, so a restart does not have to
    // wait -- while still refusing a port another live listener holds.
    http_server_->set_socket_options([](socket_t sock) {
        int yes = 1;
#ifdef _WIN32
        setsockopt(sock,
                   SOL_SOCKET,
                   SO_REUSEADDR,
                   reinterpret_cast<const char*>(&yes),
                   sizeof(yes));
#else
        setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
#endif
    });

    // Socket timeouts: httplib applies these per connection in its accept
    // loop (SO_RCVTIMEO/SO_SNDTIMEO and select-based probes), so they must
    // be in place before the listener starts. They bound slow-request holds
    // and stalled-peer writes; healthy SSE streams are unaffected (see the
    // configuration fields for the exact semantics).
    http_server_->set_read_timeout(read_timeout_sec_);
    http_server_->set_write_timeout(write_timeout_sec_);
    http_server_->set_keep_alive_timeout(keep_alive_timeout_sec_);

    // A cap at or above the worker count (or unlimited) lets admitted calls
    // occupy every worker, which is exactly the starvation the cap exists to
    // prevent. Warn once; do not refuse -- the host may have a reason.
    if (max_concurrent_calls_ == 0 || max_concurrent_calls_ >= http_thread_pool_size_) {
        LOG_WARNING("max_concurrent_calls (", max_concurrent_calls_,
                    ") is not below http_thread_pool_size (", http_thread_pool_size_,
                    "): slow calls can occupy every worker and starve other methods");
    }

    // Every open listen stream parks a worker for as long as it lives.
    if (max_subscriptions_ == 0 || max_concurrent_calls_ == 0 ||
        std::uint64_t{max_subscriptions_} + max_concurrent_calls_ >=
            http_thread_pool_size_) {
        LOG_WARNING("max_subscriptions (", max_subscriptions_,
                    ") plus max_concurrent_calls (", max_concurrent_calls_,
                    ") is not below http_thread_pool_size (", http_thread_pool_size_,
                    "): listen streams and slow calls can occupy every worker");
    }

    // Bind on THIS thread, so start() returns the bind outcome as a fact.
    //
    // listen() bundles bind and accept-loop, so running it on the worker
    // made failure observable only asynchronously: start() returned true
    // for a server that never bound, and a host could do no better than
    // poll is_running() or probe the port with a TCP connect. Neither is
    // sound -- the listener may not have reached its failure yet, and on
    // platforms that set SO_REUSEPORT a successful connect does not even
    // prove who owns the port. bind_to_port() answers definitively before
    // any of that guesswork starts.
    if (!http_server_->bind_to_port(host_.c_str(), port_)) {
        stop_maintenance_thread();
        LOG_ERROR("Failed to bind ", host_, ":", port_);
        return false;
    }

    // Set before spawning, not after. The old order let a listener that
    // failed instantly clear running_ and then have it overwritten with
    // true by this thread, latching "running" onto a dead server.
    running_ = true;
    started_ = true;

    auto listener = std::make_shared<std::promise<bool>>();
    auto listened = listener->get_future();
    server_thread_ = std::make_unique<std::thread>([this, listener]() {
        LOG_INFO("Serving on ", host_, ":", port_);
        const bool clean = http_server_->listen_after_bind();
        if (!clean) {
            LOG_ERROR("Accept loop ended unexpectedly on ", host_, ":", port_);
            http_server_->decommission();
            running_ = false;
            stop_maintenance_thread();
        }
        listener->set_value(clean);
    });
    // httplib::stop() only closes a running accept loop. A successful bind
    // alone is insufficient: an immediate stop could otherwise happen
    // before listen_after_bind sets its running flag, and then join forever.
    http_server_->wait_until_ready();
    if (!blocking) {
        return running_;
    }
    // Blocking mode waits for the same listener thread instead of serving
    // on this one, so stop() can join the request workers in both modes.
    LOG_INFO("Starting server in blocking mode");
    return listened.get();
}

void server::stop() {
    // Clears stop_in_progress_ however the shutdown ends, so a throw cannot
    // leave start() refusing and every later stop() waiting forever.
    struct stop_guard {
        server& self;
        ~stop_guard() {
            {
                std::lock_guard<std::mutex> lock(self.stop_mutex_);
                self.stop_in_progress_ = false;
            }
            self.stop_cv_.notify_all();
        }
    };

    std::unique_lock<std::mutex> lock(stop_mutex_);
    if (current_server == this) {
        // Shutdown joins this thread, so it cannot wait for shutdown. Hand it
        // to a thread of its own; a shutdown already running covers this call.
        if (stop_in_progress_) {
            return;
        }
        if (deferred_stop_thread_.joinable()) {
            deferred_stop_thread_.join(); // Finished: it cleared stop_in_progress_.
        }
        // Report stopped at once, as a stop() that waits would. stop_impl()
        // repeats this under mutex_, which orders it with session admission.
        running_ = false;
        stop_in_progress_ = true;
        try {
            deferred_stop_thread_ = std::thread([this] {
                stop_guard guard{*this};
                try {
                    stop_impl();
                } catch (const std::exception& e) {
                    LOG_ERROR("Exception while stopping MCP server: ", log_safe(e.what()));
                } catch (...) {
                    LOG_ERROR("Unknown exception while stopping MCP server");
                }
            });
        } catch (...) {
            stop_in_progress_ = false;
            throw;
        }
        return;
    }

    // Wait out any shutdown already running, re-checking after each join: a
    // callback can start another one while the lock is released.
    while (true) {
        stop_cv_.wait(lock, [this] { return !stop_in_progress_; });
        if (!deferred_stop_thread_.joinable()) {
            break;
        }
        std::thread finished = std::move(deferred_stop_thread_);
        lock.unlock();
        finished.join();
        lock.lock();
    }
    if (!started_) {
        return; // Never started, or a shutdown already completed since.
    }
    stop_in_progress_ = true;
    lock.unlock();
    stop_guard guard{*this};
    stop_impl();
}

void server::stop_impl() {
    // Cleanup hooks below may call stop() again. On a marked thread that sees
    // the shutdown in progress and returns, instead of waiting on itself.
    server_thread_scope scope(this);

    // Admission checks and publishing new sessions use this same mutex.
    // is_cancelled() reports true from here on.
    {
        std::lock_guard<std::mutex> lock(mutex_);
        running_ = false;
    }
    // Listen streams end with their final result. Queued now, so their
    // writers can finish before anything below joins them.
    end_all_subscriptions();
    // Close every streamed-reply route before anything joins: the sweep
    // moves the whole table out under the routing lock, then closes each
    // stream outside both locks, so providers wake at once and no route can
    // appear after it (registration reads running_ under the same lock, and
    // the store above precedes this one — both orders of the race are
    // closed: a registration that landed before the sweep gets its stream
    // closed here, one that comes after sees running_ false and is refused).
    {
        std::map<std::string, std::map<std::string, std::shared_ptr<event_dispatcher>>> routes;
        {
            std::lock_guard<std::mutex> lk(stream_routes_mutex_);
            routes.swap(stream_routes_);
        }
        for (auto& session_routes : routes) {
            for (auto& entry : session_routes.second) {
                // The same stream can sit under two keys (token and id);
                // close() is idempotent, so no dedup needed.
                entry.second->close();
            }
        }
    }
    // A stdio reader parked in poll would otherwise outlive this shutdown
    // and touch freed state. Signal it and wait for the transport to be
    // gone: running handlers finish against the still-live session and
    // their replies reach the wire, queued-but-unstarted ones drop, the
    // session closes exactly once, and nothing writes to the stdio fds
    // after this returns.
    if (stdio_active_.load()) {
        stdio_signal_stop();
        // Admission published the future in the same critical section that
        // made the transport observable as active, so the copy is always
        // valid: one wait covers the whole teardown, however it ends.
        std::shared_future<void> done;
        {
            std::lock_guard<std::mutex> lock(stdio_stop_pipe_mutex_);
            done = stdio_done_;
        }
        done.wait();
    }
    http_server_->stop();
    stop_maintenance_thread();

    std::vector<std::string> sessions;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& entry : session_dispatchers_) {
            sessions.push_back(entry.first);
        }
    }
    // close_session owns exactly-once state removal and invokes host hooks
    // outside mutex_. Hooks run before the waits below, so a hook can cancel
    // the callbacks those waits are for.
    for (const auto& session_id : sessions) {
        close_session(session_id);
    }

    // The HTTP listener joins its request workers. Admission is already shut
    // down, and closing dispatchers wakes workers serving SSE responses.
    if (server_thread_ && server_thread_->joinable()) {
        server_thread_->join();
    }

    std::map<std::string, sse_thread> threads;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        threads.swap(sse_threads_);
    }
    for (auto& entry : threads) {
        if (entry.second.worker && entry.second.worker->joinable()) {
            entry.second.worker->join();
        }
    }

    // Accepted legacy requests may still be running or queued. The host frees
    // what they use once stop() returns, so they must finish first. Nothing
    // can enqueue more: the HTTP workers that do are joined above.
    thread_pool_.wait_idle();
    started_ = false;
    LOG_INFO("MCP server stopped");
}

void server::reap_finished_sse_threads() {
    std::vector<std::unique_ptr<std::thread>> finished;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = sse_threads_.begin(); it != sse_threads_.end();) {
            if (it->second.finished.wait_for(std::chrono::seconds(0)) ==
                std::future_status::ready) {
                finished.push_back(std::move(it->second.worker));
                it = sse_threads_.erase(it);
            } else {
                ++it;
            }
        }
    }
    for (auto& thread : finished) {
        if (thread && thread->joinable()) {
            thread->join();
        }
    }
}

bool server::is_running() const {
    return running_;
}

void server::set_server_info(const std::string& name, const std::string& version) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->name = name;
    next->version = version;
    registry_ = std::move(next);
}

void server::set_capabilities(const json& capabilities) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->capabilities = capabilities;
    registry_ = std::move(next);
}

void server::set_instructions(const std::string& instructions) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->instructions = instructions;
    registry_ = std::move(next);
}

void server::register_method(const std::string& method, method_handler handler) {
    register_method(method, adapt_legacy(std::move(handler)));
}

void server::register_method(const std::string& method, context_method_handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    method_handlers_[method] = std::move(handler);
}

void server::register_notification(const std::string& method, notification_handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    notification_handlers_[method] = handler;
}

// Hex digit value for a percent escape; -1 when the character is not hex.
static int uri_hex_digit(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

// Percent-decode a URI capture into out. A '%' that does not start two hex
// digits is a malformed escape and returns false, so the caller can refuse
// the whole match rather than guess. '+' is left alone: this is a URI, not a
// form body, where '+' would mean a space.
static bool percent_decode_capture(const std::string& in, std::string& out) {
    out.clear();
    out.reserve(in.size());
    for (size_t i = 0; i < in.size(); ++i) {
        if (in[i] != '%') {
            out.push_back(in[i]);
            continue;
        }
        if (i + 2 >= in.size()) return false;  // truncated escape at the end
        const int hi = uri_hex_digit(in[i + 1]);
        const int lo = uri_hex_digit(in[i + 2]);
        if (hi < 0 || lo < 0) return false;    // not hex digits
        out.push_back(static_cast<char>((hi << 4) | lo));
        i += 2;
    }
    return true;
}

// True when a decoded capture is safe to hand to a handler. Control
// characters (NUL included) are refused outright, and so is any '..' path
// segment, which a handler mapping captures to files would otherwise turn
// into path traversal. Both '/' and '\' count as segment separators, so the
// backslash spellings are refused too.
static bool capture_is_safe(const std::string& decoded) {
    for (unsigned char c : decoded) {
        if (c < 0x20 || c == 0x7F) return false;
    }
    // The whole capture is a dot segment.
    if (decoded == "..") return false;
    // A leading dot segment.
    if (decoded.find("../") == 0 || decoded.find("..\\") == 0) return false;
    // A trailing dot segment.
    if (decoded.size() >= 3) {
        const std::string tail = decoded.substr(decoded.size() - 3);
        if (tail == "/.." || tail == "\\..") return false;
    }
    // A middle dot segment, in any of the four separator combinations.
    static const std::string middles[] = {"/../", "\\..\\", "/..\\", "\\../"};
    for (const std::string& needle : middles) {
        if (decoded.find(needle) != std::string::npos) return false;
    }
    return true;
}

// Returns "" when the URI template is acceptable, otherwise a message saying
// why it is not. Registration refuses the templates the matcher cannot parse
// unambiguously: two variables in a row, an unclosed '{', or an empty
// variable name.
static std::string uri_template_error(const std::string& tmpl) {
    bool in_var = false;
    bool just_closed_var = false;
    size_t var_start = 0;
    for (size_t i = 0; i < tmpl.size(); ++i) {
        if (tmpl[i] == '{') {
            if (in_var) {
                return "URI template has an unclosed '{': " + tmpl;
            }
            if (just_closed_var) {
                return "URI template has two variables in a row: " + tmpl;
            }
            in_var = true;
            var_start = i + 1;
            just_closed_var = false;
        } else if (tmpl[i] == '}') {
            if (!in_var) {
                // A '}' outside a variable is a literal the matcher accepts.
                just_closed_var = false;
                continue;
            }
            if (i == var_start) {
                return "URI template has an empty variable name: " + tmpl;
            }
            in_var = false;
            just_closed_var = true;
        } else {
            // A literal character between variables.
            just_closed_var = false;
        }
    }
    if (in_var) {
        return "URI template has an unclosed '{': " + tmpl;
    }
    return "";
}

// Simple URI template matching: extracts {param} segments from a template.
// e.g. "myapp://items/{id}" matches "myapp://items/abc" with params["id"]="abc"
// Captures are percent-decoded; a malformed escape or a capture that is not
// safe (control characters, '..' segments) makes the template not match.
static bool match_uri_template(const std::string& tmpl,
                               const std::string& uri,
                               std::map<std::string, std::string>& params)
{
    params.clear();
    size_t ti = 0, ui = 0;
    while (ti < tmpl.size() && ui < uri.size()) {
        if (tmpl[ti] == '{') {
            size_t end = tmpl.find('}', ti);
            if (end == std::string::npos) return false;
            std::string key = tmpl.substr(ti + 1, end - ti - 1);
            ti = end + 1;
            // Consume URI chars until we hit the next literal from the template (or end)
            size_t val_end;
            if (ti < tmpl.size()) {
                val_end = uri.find(tmpl[ti], ui);
                if (val_end == std::string::npos) return false;
            } else {
                val_end = uri.size();
            }
            // Decode the raw capture, then refuse the match if the escape is
            // malformed or the decoded value is not safe to hand on.
            std::string decoded;
            if (!percent_decode_capture(uri.substr(ui, val_end - ui), decoded) ||
                !capture_is_safe(decoded)) {
                return false;
            }
            params[key] = std::move(decoded);
            ui = val_end;
        } else {
            if (tmpl[ti] != uri[ui]) return false;
            ++ti;
            ++ui;
        }
    }
    return ti == tmpl.size() && ui == uri.size();
}

// One copy of the built-in resources/read handler. Both register_resource
// and register_resource_template install it lazily; keeping a single
// factory here means the two install sites cannot drift apart again.
context_method_handler server::make_resources_read_handler() {
    return [this](const json& params, const request_context& ctx) -> json {
        if (!params.contains("uri") || !params["uri"].is_string()) {
            throw mcp_exception(error_code::invalid_params, "Missing or invalid 'uri' parameter");
        }

        std::string uri = params["uri"];

        auto reg = snapshot();

        // Try static resources first
        auto it = reg->resources.find(uri);
        if (it != reg->resources.end()) {
            json contents = json::array();
            contents.push_back(it->second->read_for_request(ctx));
            return json{{"contents", contents}};
        }

        // Try resource templates
        for (const auto& tmpl : reg->resource_templates) {
            std::map<std::string, std::string> uri_params;
            if (match_uri_template(tmpl.uri_template, uri, uri_params)) {
                json result = tmpl.handler(uri, uri_params, ctx);
                json contents = json::array();
                contents.push_back(result);
                return json{{"contents", contents}};
            }
        }

        // Resource not found is -32602 in every era. The retired -32002 (a
        // 2025-11-25 and earlier code) is never emitted by this server.
        throw mcp_exception(error_code::invalid_params, "Resource not found: " + uri);
    };
}

// One copy of the built-in resources/templates/list handler, installed
// lazily by both register_resource and register_resource_template.
context_method_handler server::make_resources_templates_list_handler() {
    return [this](const json& params, const request_context& /*ctx*/) -> json {
        size_t start = 0;
        size_t page_size = 1000;
        if (params.contains("cursor") && params["cursor"].is_string()) {
            try { start = std::stoul(params["cursor"].get<std::string>()); } catch (...) {}
        }

        auto reg = snapshot();
        json templates_json = json::array();
        for (size_t i = start; i < reg->resource_templates.size() && templates_json.size() < page_size; i++) {
            const auto& tmpl = reg->resource_templates[i];
            templates_json.push_back({
                {"uriTemplate", tmpl.uri_template},
                {"name", tmpl.name},
                {"description", tmpl.description},
                {"mimeType", tmpl.mime_type}
            });
        }

        json result = {{"resourceTemplates", templates_json}};
        if (start + page_size < reg->resource_templates.size()) {
            result["nextCursor"] = std::to_string(start + page_size);
        }
        return result;
    };
}

void server::register_resource(const std::string& path, std::shared_ptr<resource> resource) {
    std::unique_lock<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->resources[path] = resource;
    registry_ = std::move(next);

    // Register methods for resource access
    if (method_handlers_.find("resources/read") == method_handlers_.end()) {
        method_handlers_["resources/read"] = make_resources_read_handler();
    }
    
    if (method_handlers_.find("resources/list") == method_handlers_.end()) {
        method_handlers_["resources/list"] = [this](const json& params, const request_context& ctx) -> json {
            // Cursor-based pagination: cursor is the index to start from
            size_t start = 0;
            size_t page_size = 1000;
            if (params.contains("cursor") && params["cursor"].is_string()) {
                try { start = std::stoul(params["cursor"].get<std::string>()); } catch (...) {}
            }

            auto reg = snapshot();
            json resources = json::array();
            size_t idx = 0;
            for (const auto& [uri, res] : reg->resources) {
                if (idx >= start && resources.size() < page_size) {
                    resources.push_back(res->get_metadata());
                }
                idx++;
            }

            json result = {{"resources", resources}};
            if (start + page_size < reg->resources.size()) {
                result["nextCursor"] = std::to_string(start + page_size);
            }
            return result;
        };
    }
    
    if (method_handlers_.find("resources/subscribe") == method_handlers_.end()) {
        method_handlers_["resources/subscribe"] = [this](const json& params, const request_context& ctx) -> json {
            if (!params.contains("uri") || !params["uri"].is_string()) {
                throw mcp_exception(error_code::invalid_params, "Missing or invalid 'uri' parameter");
            }
            
            std::string uri = params["uri"];
            auto reg = snapshot();
            auto it = reg->resources.find(uri);
            if (it == reg->resources.end()) {
                throw mcp_exception(error_code::invalid_params, "Resource not found: " + uri);
            }
            
            return json::object();
        };
    }

    if (method_handlers_.find("resources/unsubscribe") == method_handlers_.end()) {
        method_handlers_["resources/unsubscribe"] = [this](const json& params, const request_context& ctx) -> json {
            if (!params.contains("uri") || !params["uri"].is_string()) {
                throw mcp_exception(error_code::invalid_params, "Missing or invalid 'uri' parameter");
            }
            return json::object();
        };
    }

    if (method_handlers_.find("resources/templates/list") == method_handlers_.end()) {
        method_handlers_["resources/templates/list"] = make_resources_templates_list_handler();
    }

    lock.unlock();
    publish("notifications/resources/list_changed", nullptr,
            [](const subscription& sub) { return sub.resources_changed; });
}

void server::register_resource_template(
    const std::string& uri_template,
    const std::string& name,
    const std::string& mime_type,
    const std::string& description,
    resource_template_handler handler)
{
    // Adapted onto the context form, so one list holds both kinds.
    register_resource_template(
        uri_template, name, mime_type, description,
        context_resource_template_handler(
            [handler = std::move(handler)](
                const std::string& uri,
                const std::map<std::string, std::string>& uri_params,
                const request_context& ctx) -> json {
                return handler(uri, uri_params, ctx.session_id);
            }));
}

void server::register_resource_template(
    const std::string& uri_template,
    const std::string& name,
    const std::string& mime_type,
    const std::string& description,
    context_resource_template_handler handler)
{
    // Refuse a template the matcher cannot parse unambiguously before it is
    // stored: a template that can never match (or match oddly) is a mistake
    // worth reporting at registration, not a silent dead entry.
    const std::string template_error = uri_template_error(uri_template);
    if (!template_error.empty()) {
        throw std::invalid_argument(template_error);
    }

    std::unique_lock<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->resource_templates.push_back(
        {uri_template, name, mime_type, description, std::move(handler)});
    registry_ = std::move(next);

    // Ensure resource read/list/template handlers are registered
    // (they may already exist if register_resource was called first)
    if (method_handlers_.find("resources/read") == method_handlers_.end()) {
        method_handlers_["resources/read"] = make_resources_read_handler();
    }

    if (method_handlers_.find("resources/templates/list") == method_handlers_.end()) {
        method_handlers_["resources/templates/list"] = make_resources_templates_list_handler();
    }

    lock.unlock();
    publish("notifications/resources/list_changed", nullptr,
            [](const subscription& sub) { return sub.resources_changed; });
}

void server::register_tool(const tool& tool, tool_handler handler) {
    register_tool(tool, adapt_legacy(std::move(handler)));
}

void server::register_tool(const tool& tool, context_tool_handler handler) {
    // x-mcp-header annotations are checked before anything is stored, so a
    // bad one leaves the registry exactly as it was.
    std::vector<mirrored_param> mirrored;
    const std::string schema_error = scan_mirrored_params(tool.parameters_schema, mirrored);
    if (!schema_error.empty()) {
        throw std::invalid_argument("tool '" + tool.name + "': " + schema_error);
    }

    std::unique_lock<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->tools[tool.name] = std::make_pair(tool, std::move(handler));
    if (mirrored.empty()) {
        next->tool_headers.erase(tool.name);
    } else {
        next->tool_headers[tool.name] = std::move(mirrored);
    }
    registry_ = std::move(next);
    
    // Register methods for tool listing and calling
    if (method_handlers_.find("tools/list") == method_handlers_.end()) {
        method_handlers_["tools/list"] = [this](const json& params, const request_context& ctx) -> json {
            size_t start = 0;
            size_t page_size = 1000;
            if (params.contains("cursor") && params["cursor"].is_string()) {
                try { start = std::stoul(params["cursor"].get<std::string>()); } catch (...) {}
            }

            auto reg = snapshot();
            json tools_json = json::array();
            size_t idx = 0;
            for (const auto& [name, tool_pair] : reg->tools) {
                if (idx >= start && tools_json.size() < page_size) {
                    tools_json.push_back(tool_pair.first.to_json());
                }
                idx++;
            }

            json result = {{"tools", tools_json}};
            if (start + page_size < reg->tools.size()) {
                result["nextCursor"] = std::to_string(start + page_size);
            }
            return result;
        };
    }
    
    if (method_handlers_.find("tools/call") == method_handlers_.end()) {
        method_handlers_["tools/call"] = [this](const json& params, const request_context& ctx) -> json {
            // Spec 2025-11-25 (SEP-1303): tool input-validation failures are
            // returned as CallToolResult{ isError: true, ... }, not as
            // JSON-RPC -32602 protocol errors, so the model can self-correct.
            auto tool_error = [](const std::string& msg) {
                return json{
                    {"isError", true},
                    {"content", json::array({
                        {{"type", "text"}, {"text", msg}}
                    })}
                };
            };

            // A call without a usable name, or naming no registered tool,
            // is a protocol error (-32602), not a tool result: the tools
            // page lists both under protocol errors. Bad arguments for a
            // known tool stay tool execution errors, below.
            if (!params.contains("name") || !params["name"].is_string()) {
                throw mcp_exception(error_code::invalid_params,
                                    "Missing or invalid 'name' parameter");
            }

            std::string tool_name = params["name"];
            auto reg = snapshot();
            auto it = reg->tools.find(tool_name);
            if (it == reg->tools.end()) {
                throw mcp_exception(error_code::invalid_params,
                                    "Unknown tool: " + tool_name);
            }

            // A modern request belongs to no session: counting it against
            // the transport id (the stdio pseudo-session, or whatever the
            // caller passed) would misattribute the call.
            if (!ctx.modern_request) {
                std::lock_guard<std::mutex> lock(mutex_);
                auto it_session = session_clients_.find(ctx.session_id);
                if (it_session != session_clients_.end()) {
                    ++it_session->second.tool_call_count;
                }
            }

            json tool_args = params.contains("arguments") ? params["arguments"] : json::object();

            // "arguments" is optional in the spec, so an explicit null means the
            // same thing as omitting the key. Clients routinely send it that way
            // for no-argument tools - our own sse_client does, since a default
            // constructed json is null - and schema validation would otherwise
            // reject every such call with "arguments must be of type 'object'".
            if (tool_args.is_null()) {
                tool_args = json::object();
            }

            if (tool_args.is_string()) {
                const auto too_deep = nesting_error(tool_args.get_ref<const std::string&>());
                if (!too_deep.empty()) {
                    return tool_error("Invalid JSON arguments: " + too_deep);
                }
                try {
                    tool_args = json::parse(tool_args.get<std::string>());
                } catch (const json::exception& e) {
                    return tool_error("Invalid JSON arguments: " + std::string(e.what()));
                }
            }

            std::string validation_error;
            if (!validate_tool_arguments(it->second.first.parameters_schema, tool_args, validation_error)) {
                return tool_error("Invalid tool arguments: " + validation_error);
            }

            json tool_result = {{"isError", false}};
            try {
                tool_result["content"] = it->second.second(tool_args, ctx);
            } catch (const input_required&) {
                // Only the modern dispatch can answer this.
                if (ctx.modern_request) {
                    throw;
                }
                LOG_ERROR("Tool ", log_safe(tool_name),
                          " asked for input on a legacy request");
                return tool_error(detail::kInputUnsupportedMessage);
            } catch (const mcp_exception& e) {
                tool_result["isError"] = true;
                tool_result["content"] = json::array({
                    {{"type", "text"},
                     {"text", mcp_exception_message(e, expose_error_details_,
                                                    "Tool execution failed")}}
                });
            } catch (const std::exception& e) {
                LOG_ERROR("Tool handler exception for ", log_safe(tool_name), ": ",
                          log_safe(e.what()));
                tool_result["isError"] = true;
                tool_result["content"] = json::array({
                    {{"type", "text"},
                     {"text", expose_error_details_ ? e.what() : "Tool execution failed"}}
                });
            }
            return tool_result;
        };
    }

    lock.unlock();
    publish("notifications/tools/list_changed", nullptr,
            [](const subscription& sub) { return sub.tools_changed; });
}

void server::register_prompt(const prompt& prompt, prompt_handler handler) {
    register_prompt(prompt, adapt_legacy(std::move(handler)));
}

void server::register_prompt(const prompt& prompt, context_prompt_handler handler) {
    std::unique_lock<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->prompts[prompt.name] = std::make_pair(prompt, std::move(handler));
    registry_ = std::move(next);

    if (method_handlers_.find("prompts/list") == method_handlers_.end()) {
        method_handlers_["prompts/list"] = [this](const json& params, const request_context& ctx) -> json {
            size_t start = 0;
            size_t page_size = 1000;
            if (params.contains("cursor") && params["cursor"].is_string()) {
                try { start = std::stoul(params["cursor"].get<std::string>()); } catch (...) {}
            }

            auto reg = snapshot();
            json prompts_json = json::array();
            size_t idx = 0;
            for (const auto& [name, prompt_pair] : reg->prompts) {
                if (idx >= start && prompts_json.size() < page_size) {
                    prompts_json.push_back(prompt_pair.first.to_json());
                }
                idx++;
            }

            json result = {{"prompts", prompts_json}};
            if (start + page_size < reg->prompts.size()) {
                result["nextCursor"] = std::to_string(start + page_size);
            }
            return result;
        };
    }

    if (method_handlers_.find("prompts/get") == method_handlers_.end()) {
        method_handlers_["prompts/get"] = [this](const json& params, const request_context& ctx) -> json {
            if (!params.contains("name") || !params["name"].is_string()) {
                throw mcp_exception(error_code::invalid_params, "Missing or invalid 'name' parameter");
            }

            std::string prompt_name = params["name"];
            auto reg = snapshot();
            auto it = reg->prompts.find(prompt_name);
            if (it == reg->prompts.end()) {
                throw mcp_exception(error_code::invalid_params, "Prompt not found: " + prompt_name);
            }

            json arguments = params.contains("arguments") ? params["arguments"] : json::object();
            json result = it->second.second(arguments, ctx);

            // Ensure the result contains description
            if (!result.contains("description")) {
                result["description"] = it->second.first.description;
            }
            return result;
        };
    }

    lock.unlock();
    publish("notifications/prompts/list_changed", nullptr,
            [](const subscription& sub) { return sub.prompts_changed; });
}

void server::register_session_cleanup(const std::string& key, session_cleanup_handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    session_cleanup_handler_[key] = handler;
}

void server::register_session_open(const std::string& key, session_open_handler handler) {
    // Adapt to the principal-aware form so one map can hold both kinds; the
    // one-argument form simply ignores the principal.
    session_open_principal_handler adapted =
        [handler](const std::string& session_id, const std::string& /*principal*/) {
            if (handler) handler(session_id);
        };
    std::lock_guard<std::mutex> lock(mutex_);
    session_open_handler_[key] = std::move(adapted);
}

void server::register_session_open(const std::string& key,
                                   session_open_principal_handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    session_open_handler_[key] = std::move(handler);
}

std::vector<tool> server::get_tools() const {
    auto reg = snapshot();
    std::vector<tool> tools;

    for (const auto& [name, tool_pair] : reg->tools) {
        tools.push_back(tool_pair.first);
    }

    return tools;
}

std::shared_ptr<const server::registry> server::snapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return registry_;
}

std::string server::nesting_error(const std::string& text) const {
    if (max_json_depth_ == 0 || !json_nesting_exceeds(text, max_json_depth_)) return {};
    return "JSON nested deeper than " + std::to_string(max_json_depth_) + " levels";
}

void server::set_auth_handler(auth_handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    auth_handler_ = std::move(handler);
    detailed_auth_handler_ = {};
}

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

void server::set_detailed_auth_handler(detailed_auth_handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    detailed_auth_handler_ = std::move(handler);
    auth_handler_ = {};
}

void server::handle_sse(const httplib::Request& req, httplib::Response& res) {
    set_cors_headers(req, res, "GET, OPTIONS");

    const auto authorization = authorize_request(req, "");
    if (authorization.result.status != auth_status::authorized) {
        reject_authorization(res, authorization.result);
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
    });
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
            thread_pool_.enqueue([this, mcp_req, session_id, remote_addr]() {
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
        thread_pool_.enqueue([this, mcp_req, session_id, remote_addr, dispatcher, caller]() {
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

    // Validate session for non-initialize requests
    if (!is_initialize) {
        if (session_id.empty()) {
            set_jsonrpc_error(res, 400, request_id_or_null(body),
                              error_code::invalid_request, "Missing Mcp-Session-Id header");
            return;
        }
        std::shared_ptr<event_dispatcher> dispatcher;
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
            dispatcher = dispatcher_it->second;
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
        dispatcher->update_activity();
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
                               caller_of(authorization));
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

namespace {

// Walks a schema for x-mcp-header annotations. Only a chain of "properties"
// keys from the root keeps a property statically reachable; every other
// subschema position (items, composition, conditionals, definitions, ...)
// is scanned with reachable = false, where an annotation is invalid. Data
// keywords (enum, const, default, examples) are never scanned.
bool scan_schema_node(const mcp::json& node, bool reachable,
                      std::vector<std::string>& path, int depth,
                      std::vector<std::string>& names,
                      std::vector<std::tuple<std::string, std::vector<std::string>, std::string>>& found,
                      std::string& error) {
    if (!node.is_object()) {
        return true;
    }
    if (depth > 64) {
        error = "x-mcp-header: schema is nested too deeply";
        return false;
    }
    for (auto it = node.begin(); it != node.end(); ++it) {
        const std::string& key = it.key();
        const mcp::json& value = it.value();
        if (key == "x-mcp-header") {
            if (!reachable || path.empty()) {
                error = "x-mcp-header is only allowed on properties reachable through "
                        "'properties' chains from the schema root";
                return false;
            }
            if (!value.is_string() || value.get<std::string>().empty()) {
                error = "x-mcp-header must be a non-empty string";
                return false;
            }
            const std::string name = value.get<std::string>();
            for (const char c : name) {
                if (!is_tchar(c)) {
                    error = "x-mcp-header name '" + log_safe(name) +
                            "' is not a valid header token";
                    return false;
                }
            }
            std::string lower = name;
            std::transform(lower.begin(), lower.end(), lower.begin(), [](unsigned char c) {
                return static_cast<char>(std::tolower(c));
            });
            if (std::find(names.begin(), names.end(), lower) != names.end()) {
                error = "x-mcp-header name '" + log_safe(name) +
                        "' is used more than once (names compare case-insensitively)";
                return false;
            }
            const std::string type = mirrored_type_of(node);
            if (type.empty()) {
                error = "x-mcp-header '" + log_safe(name) +
                        "' needs a property of type string, integer or boolean";
                return false;
            }
            names.push_back(lower);
            found.emplace_back("Mcp-Param-" + name, path, type);
        } else if (key == "properties") {
            if (value.is_object()) {
                for (auto p = value.begin(); p != value.end(); ++p) {
                    if (reachable) path.push_back(p.key());
                    const bool ok = scan_schema_node(p.value(), reachable, path, depth + 1,
                                                     names, found, error);
                    if (reachable) path.pop_back();
                    if (!ok) return false;
                }
            }
        } else if (key == "patternProperties" || key == "$defs" || key == "definitions" ||
                   key == "dependentSchemas") {
            if (value.is_object()) {
                for (auto p = value.begin(); p != value.end(); ++p) {
                    if (!scan_schema_node(p.value(), false, path, depth + 1, names, found, error))
                        return false;
                }
            }
        } else if (key == "items" || key == "additionalProperties" || key == "not" ||
                   key == "if" || key == "then" || key == "else" || key == "contains" ||
                   key == "propertyNames" || key == "unevaluatedItems" ||
                   key == "unevaluatedProperties" || key == "allOf" || key == "anyOf" ||
                   key == "oneOf" || key == "prefixItems") {
            if (value.is_array()) {
                for (const auto& sub : value) {
                    if (!scan_schema_node(sub, false, path, depth + 1, names, found, error))
                        return false;
                }
            } else if (!scan_schema_node(value, false, path, depth + 1, names, found, error)) {
                return false;
            }
        }
    }
    return true;
}

}  // namespace

std::string server::scan_mirrored_params(const json& schema,
                                         std::vector<mirrored_param>& out) {
    out.clear();
    std::vector<std::string> path;
    std::vector<std::string> names;
    std::vector<std::tuple<std::string, std::vector<std::string>, std::string>> found;
    std::string error;
    if (!scan_schema_node(schema, true, path, 0, names, found, error)) {
        return error;
    }
    for (auto& f : found) {
        out.push_back({std::get<0>(f), std::get<1>(f), std::get<2>(f)});
    }
    return "";
}

std::string server::check_mirrored_param(const httplib::Request& req,
                                         const mirrored_param& param,
                                         const json& arguments) {
    // The argument at the exact chain of properties keys; null counts as absent.
    const json* node = &arguments;
    for (const auto& key : param.path) {
        if (!node->is_object() || !node->contains(key)) {
            node = nullptr;
            break;
        }
        node = &(*node)[key];
    }
    if (node != nullptr && node->is_null()) {
        node = nullptr;
    }

    if (req.get_header_value_count(param.header) > 1) {
        return param.header + " appears more than once";
    }
    const bool has_header = req.has_header(param.header);
    if (node == nullptr) {
        if (has_header) {
            return param.header + " is present but the argument has no value";
        }
        return "";
    }
    if (!has_header) {
        return param.header + " header is required";
    }

    std::string candidate, reason;
    if (!decode_mirrored_header(req.get_header_value(param.header), candidate, reason)) {
        return param.header + " has " + reason;
    }
    const std::string mismatch = param.header + " does not match the argument";

    if (node->is_string()) {
        return candidate == node->get<std::string>() ? "" : mismatch;
    }
    if (node->is_boolean()) {
        return candidate == (node->get<bool>() ? "true" : "false") ? "" : mismatch;
    }
    if (node->is_number()) {
        double body_value = node->get<double>();
        if (!node->is_number_integer() && !node->is_number_unsigned() &&
            std::floor(body_value) != body_value) {
            return param.header + ": a non-integral number cannot be mirrored";
        }
        double header_value = 0;
        if (std::fabs(body_value) > kMaxSafeInteger) {
            return param.header + ": the integer is outside the safe range";
        }
        if (!parse_header_number(candidate, header_value)) {
            return param.header + " is not a number";
        }
        if (std::fabs(header_value) > kMaxSafeInteger) {
            return param.header + ": the integer is outside the safe range";
        }
        return header_value == body_value ? "" : mismatch;
    }
    return param.header + ": a value of this type cannot be mirrored";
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

json server::modern_capabilities(const registry& reg) {
    json caps = reg.capabilities.is_object() ? reg.capabilities : json::object();
    // A kind is served when the application configured it or registered
    // something of it. Only absent flags are filled: an explicit false is
    // the application's answer.
    const auto advertise = [&caps](const char* kind, bool registered,
                                   std::initializer_list<const char*> flags) {
        if (!caps.contains(kind) && !registered) {
            return;
        }
        json& entry = caps[kind];
        if (entry.is_null()) {
            entry = json::object();
        }
        if (!entry.is_object()) {
            return;
        }
        for (const char* flag : flags) {
            if (!entry.contains(flag)) {
                entry[flag] = true;
            }
        }
    };
    advertise("tools", !reg.tools.empty(), {"listChanged"});
    advertise("prompts", !reg.prompts.empty(), {"listChanged"});
    advertise("resources",
              !reg.resources.empty() || !reg.resource_templates.empty(),
              {"listChanged", "subscribe"});
    return caps;
}

server::listen_outcome server::open_subscription(const request& req,
                                                 const std::string& principal,
                                                 bool stdio) {
    listen_outcome out;
    const auto invalid = [&](const std::string& message) {
        out.error = response::create_error(req.id, error_code::invalid_params, message)
                        .to_json();
        return out;
    };

    if (!req.params.is_object() || !req.params.contains("notifications") ||
        !req.params["notifications"].is_object()) {
        return invalid("Missing or invalid 'notifications' parameter");
    }
    const json& filter = req.params["notifications"];
    for (const char* name : {"toolsListChanged", "promptsListChanged",
                             "resourcesListChanged"}) {
        if (filter.contains(name) && !filter[name].is_boolean()) {
            return invalid(std::string("notifications.") + name + " must be a boolean");
        }
    }
    if (filter.contains("resourceSubscriptions")) {
        const json& uris = filter["resourceSubscriptions"];
        if (!uris.is_array() ||
            !std::all_of(uris.begin(), uris.end(),
                         [](const json& uri) { return uri.is_string(); })) {
            return invalid("notifications.resourceSubscriptions must be an array of strings");
        }
        if (max_resource_subscriptions_ > 0 &&
            uris.size() > max_resource_subscriptions_) {
            return invalid("Too many resource subscriptions");
        }
    }

    // The agreed subset: what the client asked for and this server declares.
    const auto reg = snapshot();
    const json caps = modern_capabilities(*reg);
    const auto declares = [&caps](const char* kind, const char* flag) {
        return caps.contains(kind) && caps[kind].is_object() &&
               caps[kind].contains(flag) && caps[kind][flag] == true;
    };
    auto sub = std::make_shared<subscription>();
    sub->id = req.id;
    sub->principal = principal;
    sub->stdio = stdio;
    json agreed = json::object();
    const auto agree = [&](const char* name, const char* kind, bool& wanted) {
        wanted = filter.contains(name) && filter[name].get<bool>() &&
                 declares(kind, "listChanged");
        if (wanted) {
            agreed[name] = true;
        }
    };
    agree("toolsListChanged", "tools", sub->tools_changed);
    agree("promptsListChanged", "prompts", sub->prompts_changed);
    agree("resourcesListChanged", "resources", sub->resources_changed);
    if (filter.contains("resourceSubscriptions") && declares("resources", "subscribe")) {
        json uris = json::array();
        for (const auto& entry : filter["resourceSubscriptions"]) {
            const std::string uri = entry.get<std::string>();
            bool known = reg->resources.count(uri) != 0;
            for (const auto& tmpl : reg->resource_templates) {
                if (known) {
                    break;
                }
                std::map<std::string, std::string> captures;
                known = match_uri_template(tmpl.uri_template, uri, captures);
            }
            if (known && sub->resource_uris.insert(uri).second) {
                uris.push_back(uri);
            }
        }
        if (!uris.empty()) {
            agreed["resourceSubscriptions"] = std::move(uris);
        }
    }

    const json subscription_meta = {{kMetaSubscriptionId, req.id}};
    const json ack = {{"jsonrpc", "2.0"},
                      {"method", "notifications/subscriptions/acknowledged"},
                      {"params", {{"_meta", subscription_meta},
                                  {"notifications", agreed}}}};
    sub->queue.push_back(wire(ack));
    const json result = finish_modern_result(
        req.method, json{{"_meta", subscription_meta}});
    std::string closing = wire(response::create_success(req.id, result).to_json());
    if (stdio) {
        // Over stdio the server also says which request it tore down. One
        // message, two lines: the id is free only once both are on the way.
        closing += "\n" + wire({{"jsonrpc", "2.0"},
                                {"method", "notifications/cancelled"},
                                {"params", {{"requestId", req.id},
                                            {"_meta", subscription_meta}}}});
    }
    sub->final_messages.push_back(std::move(closing));

    {
        std::lock_guard<std::mutex> lock(subscriptions_mutex_);
        // running_ is read under this lock: stop_impl() clears it before it
        // ends the subscriptions, so none can be added behind that sweep.
        bool full = !running_ || (max_subscriptions_ > 0 &&
                                  subscriptions_.size() >= max_subscriptions_);
        if (!full && !principal.empty() && max_subscriptions_per_principal_ > 0) {
            const auto held = std::count_if(
                subscriptions_.begin(), subscriptions_.end(),
                [&](const auto& other) { return other->principal == principal; });
            full = static_cast<size_t>(held) >= max_subscriptions_per_principal_;
        }
        if (!full) {
            subscriptions_.push_back(sub);
            out.opened = std::move(sub);
            return out;
        }
    }
    out.busy = true;
    out.error = response::create_error(req.id, error_code::internal_error, "Server busy")
                    .to_json();
    return out;
}

void server::close_subscription(const std::shared_ptr<subscription>& sub) {
    std::lock_guard<std::mutex> lock(subscriptions_mutex_);
    subscriptions_.erase(
        std::remove(subscriptions_.begin(), subscriptions_.end(), sub),
        subscriptions_.end());
}

void server::end_all_subscriptions() {
    std::lock_guard<std::mutex> lock(subscriptions_mutex_);
    for (const auto& sub : subscriptions_) {
        // Events not yet written are dropped, so a slow reader cannot
        // stretch the shutdown, also on a stream a full queue already ended.
        // The acknowledgment stays: nothing may precede it, the result
        // included.
        const size_t kept = sub->ack_unsent ? 1 : 0;
        if (!sub->ending) {
            sub->queue.erase(sub->queue.begin() + kept, sub->queue.end());
            end_subscription(*sub);
        } else if (sub->queue.size() > kept + sub->final_messages.size()) {
            sub->queue.erase(sub->queue.begin() + kept,
                             sub->queue.end() - sub->final_messages.size());
        }
        sub->cv.notify_all();
    }
    stdio_listen_cv_.notify_all();
}

void server::end_subscription(subscription& sub) {
    sub.queue.insert(sub.queue.end(), sub.final_messages.begin(),
                     sub.final_messages.end());
    sub.ending = true;
}

void server::publish(const char* method, const std::string* uri,
                     const std::function<bool(const subscription&)>& wanted) {
    size_t overflowed = 0;
    {
        std::lock_guard<std::mutex> lock(subscriptions_mutex_);
        for (const auto& sub : subscriptions_) {
            if (sub->ending || !wanted(*sub)) {
                continue;
            }
            if (max_subscription_queue_ > 0 &&
                sub->queue.size() >= max_subscription_queue_) {
                // What is queued still goes out, then the final result: the
                // client learns it has to listen again and re-read.
                end_subscription(*sub);
                ++overflowed;
            } else {
                json params = {{"_meta", {{kMetaSubscriptionId, sub->id}}}};
                if (uri != nullptr) {
                    params["uri"] = *uri;
                }
                sub->queue.push_back(wire(
                    {{"jsonrpc", "2.0"}, {"method", method}, {"params", params}}));
            }
            sub->cv.notify_all();
        }
        stdio_listen_cv_.notify_all();
    }
    if (overflowed > 0) {
        LOG_WARNING("Ending ", overflowed, " subscription(s): more than ",
                    max_subscription_queue_, " messages waiting");
    }
}

void server::notify_resource_updated(const std::string& uri) {
    publish("notifications/resources/updated", &uri,
            [&uri](const subscription& sub) {
                return sub.resource_uris.count(uri) != 0;
            });
}

void server::dispatch_listen(const request& req, const std::string& principal,
                             httplib::Response& res) {
    listen_outcome outcome = open_subscription(req, principal, false);
    if (!outcome.opened) {
        if (outcome.busy) {
            res.set_header("Retry-After", "1");
            res.status = 503;
        } else {
            res.status = modern_status_for(outcome.error);
        }
        res.set_content(wire(outcome.error), "application/json");
        return;
    }

    const auto sub = std::move(outcome.opened);
    res.set_header("Cache-Control", "no-cache");
    res.set_header("X-Accel-Buffering", "no");
    res.set_chunked_content_provider(
        "text/event-stream",
        [this, sub](size_t, httplib::DataSink& sink) {
            return write_listen_stream(sub, sink);
        },
        // Runs however the response ends, also when the provider was never
        // called, so the subscription cannot outlive its stream.
        [this, sub](bool) { close_subscription(sub); });
}

bool server::cancel_stdio_subscription(const json& id) {
    const std::string key = id.dump();
    std::lock_guard<std::mutex> lock(subscriptions_mutex_);
    const auto it = std::find_if(
        subscriptions_.begin(), subscriptions_.end(),
        [&](const auto& sub) { return sub->stdio && sub->id.dump() == key; });
    if (it == subscriptions_.end()) {
        return false;
    }
    subscriptions_.erase(it);
    return true;
}

void server::drop_stdio_subscriptions() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::lock_guard<std::mutex> subscriptions_lock(subscriptions_mutex_);
    for (const auto& sub : subscriptions_) {
        if (sub->stdio) {
            stdio_pending_.erase(sub->id.dump());
        }
    }
    subscriptions_.erase(
        std::remove_if(subscriptions_.begin(), subscriptions_.end(),
                       [](const auto& sub) { return sub->stdio; }),
        subscriptions_.end());
}

// Writes one message per subscription in turn. It waits for work and on its
// own writes, never on anything else.
void server::stdio_listen_writer() {
    server_thread_scope scope(this);
    size_t turn = 0;
    while (true) {
        std::shared_ptr<subscription> sub;
        std::string message;
        bool closing = false;
        {
            std::unique_lock<std::mutex> lock(subscriptions_mutex_);
            const auto next = [&] {
                const size_t count = subscriptions_.size();
                for (size_t i = 0; i < count; ++i) {
                    const size_t at = (turn + i) % count;
                    if (subscriptions_[at]->stdio && !subscriptions_[at]->queue.empty()) {
                        sub = subscriptions_[at];
                        turn = at + 1;
                        return true;
                    }
                }
                return false;
            };
            bool found = false;
            stdio_listen_cv_.wait(lock, [&] {
                found = next();
                return found || stdio_listen_stop_;
            });
            if (!found) {
                return;  // stopping, and everything queued is written
            }
            message = std::move(sub->queue.front());
            sub->queue.pop_front();
            sub->ack_unsent = false;
            closing = sub->ending && sub->queue.empty();
        }
        if (closing) {
            // Free the id and the slot before the client can read the result.
            // A cancel that got here first wins: nothing is written then.
            std::lock_guard<std::mutex> lock(mutex_);
            std::lock_guard<std::mutex> subscriptions_lock(subscriptions_mutex_);
            const auto it = std::find(subscriptions_.begin(), subscriptions_.end(), sub);
            if (it == subscriptions_.end()) {
                continue;
            }
            subscriptions_.erase(it);
            stdio_pending_.erase(sub->id.dump());
        }
        stdio_write_line(message);
    }
}

void server::join_stdio_listen_writer() {
    if (!stdio_listen_thread_.joinable()) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(subscriptions_mutex_);
        stdio_listen_stop_ = true;
    }
    stdio_listen_cv_.notify_all();
    stdio_listen_thread_.join();
}

// Parks the HTTP worker for the life of the stream. It writes everything in
// one provider call: httplib looks for a server shutdown only between calls,
// so the final result still goes out during stop().
bool server::write_listen_stream(const std::shared_ptr<subscription>& sub,
                                 httplib::DataSink& sink) {
    using clock = std::chrono::steady_clock;
    const std::chrono::milliseconds interval(listen_keepalive_ms_.load());
    auto keepalive_at = clock::now() + interval;
    while (true) {
        std::string message;
        {
            std::unique_lock<std::mutex> lock(subscriptions_mutex_);
            if (sub->queue.empty() && !sub->ending) {
                const auto until_keepalive =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        keepalive_at - clock::now());
                sub->cv.wait_for(
                    lock,
                    std::max(std::chrono::milliseconds(0),
                             std::min(until_keepalive,
                                      std::chrono::milliseconds(MCP_SSE_PEER_CHECK_MS))),
                    [&] { return !sub->queue.empty() || sub->ending; });
            }
            if (!sub->queue.empty()) {
                message = std::move(sub->queue.front());
                sub->queue.pop_front();
                sub->ack_unsent = false;
            } else if (sub->ending) {
                break;
            }
        }
        if (!message.empty()) {
            const std::string frame = "event: message\r\ndata: " + message + "\r\n\r\n";
            if (!sink.write(frame.data(), frame.size())) {
                return false;
            }
        } else {
            // Idle: look for a client that closed the stream.
            if (!sink.is_writable()) {
                return false;
            }
            if (clock::now() < keepalive_at) {
                continue;
            }
            if (!sink.write(":\n\n", 3)) {
                return false;
            }
        }
        keepalive_at = clock::now() + interval;
    }
    sink.done();
    return true;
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
                                    const detail::state_caller& caller) {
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
                              stream, token_key, id_key, slot_held, caller] {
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

bool server::is_session_alive(const std::string& session_id) const {
    if (session_id.empty()) {
        return false;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    return session_clients_.count(session_id) > 0;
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

    const auto now = std::chrono::steady_clock::now();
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
            if (now - dispatcher->last_activity() > timeout) {
                // Exceeded idle time limit
                sessions_to_close.push_back(session_id);
            }
        }
    }
    
    // Close inactive sessions
    for (const auto& session_id : sessions_to_close) {
        LOG_INFO("Closing inactive session: ", log_session(session_id));
        
        close_session(session_id);
    }
}

// ---------------------------------------------------------------------------
// Stdio transport
// ---------------------------------------------------------------------------

void server::start_stdio() {
    start_stdio_impl(0, 1);
}

void server::start_stdio(int in_fd, int out_fd) {
    start_stdio_impl(in_fd, out_fd);
}

void server::start_stdio_impl(int in_fd, int out_fd) {
    // The whole transport runs on this thread: the reader, the inline
    // notification handlers, and the teardown cleanup hooks. Marking the
    // thread means a stop() raised from any of those takes the deferred
    // path instead of waiting for a shutdown that joins this very thread.
    server_thread_scope scope(this);
    // One server, one transport: refuse while the HTTP side runs or a
    // shutdown is underway. start() refuses while this runs (running_).
    // Plain reads, matching start()'s contract for concurrent callers.
    if (stop_in_progress_) {
        LOG_WARNING("start_stdio refused: shutdown in progress");
        return;
    }
    if (running_) {
        LOG_WARNING("start_stdio refused: server already running");
        return;
    }
    // The done-promise is single-use, so a server object serves the stdio
    // transport at most once; after a clean EOF return, start() remains the
    // way to bring the HTTP transport up. Fast path only: admission
    // re-checks stdio_used_ under the lock, which is the authoritative
    // gate for the single future retrieval.
    if (stdio_used_) {
        LOG_WARNING("start_stdio refused: this server already served stdio");
        return;
    }
    // Clear a stale stop request before admission: from here on a stop from
    // another thread must be seen by the reader (flag or self-pipe byte),
    // and nothing may clear the flag again.
    stdio_stop_requested_ = false;
    if (request_state_codec_ && request_state_ttl_sec_ == 0) {
        LOG_WARNING("request_state_ttl_sec is 0: every requestState has expired "
                    "by the time it comes back");
    }
    // Admit under the pipe mutex, publishing the done-future in the same
    // critical section that flips stdio_active_: a stop() that observes the
    // transport as active can then always copy a valid future afterwards,
    // so its wait needs no retry loop. stdio_used_ moves here with it: the
    // done-promise is single-use, so an admitted run must be the only one
    // that ever retrieves a future from it, however the run exits.
    {
        std::lock_guard<std::mutex> lock(stdio_stop_pipe_mutex_);
        // Re-check under the lock: a caller that passed the early check
        // while a first run was still alive must not be admitted after that
        // run ended, or it would retrieve a second future from the
        // single-use promise and throw out of start_stdio. The exchange
        // stays as the running-transport guard; with the used gate above,
        // it is the defensive one.
        if (stdio_used_) {
            LOG_WARNING("start_stdio refused: this server already served stdio");
            return;
        }
        if (stdio_active_.exchange(true)) {
            LOG_WARNING("start_stdio refused: stdio transport already running");
            return;
        }
        stdio_used_ = true;
        stdio_done_ = stdio_done_promise_.get_future().share();
    }
    // Every exit after admission marks the transport down and releases a
    // waiting stop(); the guard makes that unconditional, the pipe failure
    // below included.
    struct completion_guard {
        server& self;
        ~completion_guard() {
            self.stdio_done_promise_.set_value();
            self.stdio_active_.store(false);
        }
    } completion{*this};
    // The self-pipe is how stop() wakes the reader out of its poll. The
    // mutex is the one stdio_signal_stop reads the fds under; creating the
    // pipe under it keeps that read race-free.
    {
        std::lock_guard<std::mutex> lock(stdio_stop_pipe_mutex_);
        if (pipe(stdio_stop_pipe_) != 0) {
            LOG_ERROR("start_stdio: stop pipe failed: ", std::strerror(errno));
            return;
        }
    }
    // Where the loop ended decides the teardown: EOF drains the pool so
    // every frame read gets its reply; a stop drops queued work and leaves
    // now. Starts true: the Windows path exits only at EOF/error, and an
    // exception before the loop also drains.
    bool eof = true;

    try {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto dispatcher = std::make_shared<event_dispatcher>();
            dispatcher->update_activity();
            session_dispatchers_[stdio_session_id_] = dispatcher;
            // The stdio peer is the process itself: no auth binding.
            session_bindings_[stdio_session_id_] = session_binding{{}, {}};
            running_ = true;
        }
        started_ = true;
        stdio_out_fd_ = out_fd;
        // The maintenance thread runs here too, so the stdio session's
        // exemption from expiry is exercised by the same loop that enforces
        // it for every other session.
        start_maintenance_thread();

        LOG_INFO("Starting MCP server on stdio");

        stdio_frame_splitter splitter(
            max_request_body_size_,
            [this](const std::string& line) { stdio_handle_frame(line); },
            [this]() {
                // Refuse the oversized frame once its newline arrives (or
                // EOF does), then stay aligned with the next frame.
                stdio_write_error(nullptr, error_code::invalid_request,
                                  "Payload too large");
            });

#ifndef _WIN32
        char chunk[4096];
        eof = false;
        while (!eof && !stdio_stop_requested_.load()) {
            struct pollfd pfds[2];
            pfds[0].fd = in_fd;
            pfds[0].events = POLLIN;
            pfds[0].revents = 0;
            pfds[1].fd = stdio_stop_pipe_[0];
            pfds[1].events = POLLIN;
            pfds[1].revents = 0;
            // Bounded rounds: the self-pipe byte is the fast path, the flag
            // check catches a stop() that landed before the pipe existed.
            const int rc = ::poll(pfds, 2, 100);
            if (rc < 0) {
                if (errno == EINTR) {
                    continue;
                }
                LOG_ERROR("start_stdio: poll failed: ", std::strerror(errno));
                break;
            }
            if (pfds[1].revents != 0) {
                break;  // stop() rang the bell
            }
            if (pfds[0].revents == 0) {
                continue;  // nothing to read: a read() here would block
            }
            // POLLIN, POLLHUP or POLLERR all resolve to a read: bytes extend
            // the buffer, 0 bytes is the EOF that ends the loop.
            const ssize_t n = ::read(in_fd, chunk, sizeof(chunk));
            if (n > 0) {
                splitter.feed(chunk, static_cast<size_t>(n));
            } else if (n == 0) {
                eof = true;
            } else if (errno != EINTR) {
                LOG_ERROR("start_stdio: read failed: ", std::strerror(errno));
                eof = true;
            }
        }
#else
        // Windows: a blocking read; stop() takes effect when stdin closes.
        char chunk[4096];
        int n;
        while ((n = _read(in_fd, chunk, sizeof(chunk))) > 0) {
            splitter.feed(chunk, static_cast<size_t>(n));
        }
        if (n < 0) {
            LOG_ERROR("start_stdio: read failed");
        }
#endif
        // A trailing partial line still counts as a frame at EOF. On a stop
        // request pending input is dropped instead: stop means leave now.
        if (eof) {
            splitter.finish();
        }
    } catch (const std::exception& e) {
        LOG_ERROR("start_stdio: reader failed: ", log_safe(e.what()));
    } catch (...) {
        LOG_ERROR("start_stdio: reader failed with an unknown exception");
    }

    // Teardown, branched on how the loop ended. EOF drains first: every frame
    // read from stdin gets its reply before the transport goes down, which
    // the half-close pattern depends on (write, close stdin, read the
    // answers). Tasks still see running_ == true then, and the reader is the
    // only dispatcher and it is parked in wait_idle, so the drain is finite.
    // A stop takes the other branch: close admission so queued-but-unstarted
    // tasks drop without answering, then let running handlers finish against
    // the still-live session and their replies reach the wire. Either way the
    // writer is silenced next, the self-pipe goes away, the session closes so
    // its cleanup hooks run exactly once, and stop() learns start_stdio has
    // returned. The descriptors belong to the caller and stay open.
    if (eof) {
        // A listen never finishes by itself. Dropped first, so handlers that
        // still run publish into nothing.
        drop_stdio_subscriptions();
        thread_pool_.wait_idle();
        std::lock_guard<std::mutex> lock(mutex_);
        running_ = false;
    } else {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            running_ = false;
        }
        // wait_idle outside mutex_: running handlers need it for their
        // in-flight bookkeeping, and holding it here would deadlock them.
        thread_pool_.wait_idle();
        // stop() has done this already; a failed poll has not.
        end_all_subscriptions();
    }
    // Writes the closing messages, if any, before the writer goes dead.
    join_stdio_listen_writer();
    {
        std::lock_guard<std::mutex> lock(stdio_writer_mutex_);
        stdio_writer_dead_ = true;  // nothing writes to the fd afterwards
    }
    {
        std::lock_guard<std::mutex> lock(stdio_stop_pipe_mutex_);
        for (int& fd : stdio_stop_pipe_) {
            if (fd >= 0) {
#ifndef _WIN32
                ::close(fd);
#else
                _close(fd);
#endif
                fd = -1;
            }
        }
    }
    close_session(stdio_session_id_);
    LOG_INFO("stdio transport stopped");
    // The completion guard above fires here: the done-promise is set and
    // the transport marked down on every exit path, including the pipe
    // failure and any exception on the way.
}

void server::stdio_signal_stop() {
    // The flag first: a stop() that lands before the reader is polling must
    // still be seen on the reader's next bounded round.
    stdio_stop_requested_ = true;
    std::lock_guard<std::mutex> lock(stdio_stop_pipe_mutex_);
    if (stdio_stop_pipe_[1] < 0) {
        return;  // torn down already; the flag above carries the request
    }
    // One byte is enough; a full pipe would mean a stop without a reader.
#ifndef _WIN32
    const ssize_t rc = ::write(stdio_stop_pipe_[1], "s", 1);
    (void)rc;
#else
    const int rc = _write(stdio_stop_pipe_[1], "s", 1);
    (void)rc;
#endif
}

void server::stdio_handle_frame(const std::string& line) {
    // The same gates as handle_mcp_post, in the same order, so stdio and
    // both HTTP transports validate identically.
    const auto too_deep = nesting_error(line);
    if (!too_deep.empty()) {
        stdio_write_error(nullptr, error_code::parse_error, too_deep);
        return;
    }
    json body;
    try {
        body = json::parse(line);
    } catch (const json::exception& e) {
        LOG_ERROR("Failed to parse JSON: ", log_safe(e.what()));
        stdio_write_error(nullptr, error_code::parse_error, "Invalid JSON");
        return;
    }
    if (!body.is_object()) {
        stdio_write_error(nullptr, error_code::invalid_request,
                          "JSON-RPC message must be an object");
        return;
    }
    // JSON-RPC responses sent by clients are accepted and ignored, exactly
    // as on the HTTP transports.
    if (!body.contains("method") && body.contains("id") &&
        (body.contains("result") || body.contains("error"))) {
        // A legacy client legitimately answers the requests a legacy
        // session sends it (sampling, roots), so that path stays as it was.
        // A modern client must not send responses at all, and the server
        // sends it no requests: say so on stderr, answer nothing.
        if (!stdio_legacy_active()) {
            LOG_WARNING("stdio: ignoring a JSON-RPC response from the client; "
                        "the server has sent no request to answer");
        }
        return;
    }

    request req;
    try {
        req = parse_jsonrpc_message(body);
    } catch (const mcp_exception& e) {
        stdio_write_error(request_id_or_null(body), e.code(), e.what());
        return;
    } catch (const std::exception& e) {
        LOG_WARNING("Invalid JSON-RPC request: ", log_safe(e.what()));
        stdio_write_error(request_id_or_null(body), error_code::invalid_request,
                          "Invalid JSON-RPC request");
        return;
    }

    if (req.is_notification()) {
        // Notifications are processed inline on the reader thread, like the
        // /mcp handler does: a slow notification handler delays reading the
        // next frame, exactly as a slow handler delays the next HTTP request
        // on that connection. Inline also guarantees that
        // notifications/initialized takes effect before any later request
        // is dispatched, and keeps notifications/cancelled off the pool
        // queue, where a full queue would drop it with no way to report it
        // (a notification has no response path).
        process_request(req, stdio_session_id_, stdio_session_id_);
        return;
    }

    // One id namespace per process, legacy and modern alike: an id is in
    // flight from the moment it is read until its reply is about to be
    // written. The pending record also lets a cancel reach a request that is
    // still queued, where no in-flight entry exists yet.
    const std::string pending_id = req.id.dump();
    bool accepted;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        accepted = stdio_pending_.emplace(pending_id, false).second;
    }
    if (!accepted) {
        stdio_write_error(req.id, error_code::invalid_request,
                          "Duplicate request id");
        return;
    }
    // A modern listen never finishes on its own, so it takes no pool task.
    // It goes through the same checks as any modern request, inline, which
    // also puts it in place before a following cancel is read.
    if (req.method == "subscriptions/listen" && protocol_eras_ != protocol_eras::legacy &&
        !stdio_legacy_active() && req.params.is_object() &&
        req.params.contains("_meta") && req.params["_meta"].is_object() &&
        req.params["_meta"].contains(kMetaProtocolVersion)) {
        if (!stdio_listen_thread_.joinable()) {
            stdio_listen_thread_ = std::thread([this] { stdio_listen_writer(); });
        }
        bool opened = false;
        const json result = process_request(req, stdio_session_id_, stdio_session_id_,
                                            "", &opened);
        if (!opened) {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                stdio_pending_.erase(pending_id);
            }
            stdio_write_line(wire(result));
        }
        return;
    }
    // Requests are dispatched to the thread pool: replies go out as they
    // become ready, not in request order, like the HTTP transport.
    try {
        thread_pool_.enqueue([this, req, pending_id]() {
            // Like the HTTP pool tasks: this runs server code, so stop()
            // raised from inside it must defer instead of waiting for a
            // shutdown that joins this worker.
            server_thread_scope scope(this);
            auto forget_pending = [this, &pending_id]() {
                std::lock_guard<std::mutex> lock(mutex_);
                stdio_pending_.erase(pending_id);
            };
            // Drop work that never started, like the legacy transport does.
            if (!running_) {
                forget_pending();
                return;
            }
            // A modern request the client cancelled gets no reply at all
            // (the stdio page: no further messages for it).
            bool suppressed = false;
            const json result = process_request(
                req, stdio_session_id_, stdio_session_id_, "", &suppressed);
            // The id is free again before the reply is visible, so a client
            // that reuses it the moment it reads the reply is accepted.
            forget_pending();
            if (!suppressed) {
                stdio_write_line(wire(result));
            }
        });
    } catch (const std::exception&) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stdio_pending_.erase(pending_id);
        }
        // Queue full or pool stopped. HTTP answers 503 {"error":"Server
        // busy"} — a status stdio cannot express — so the same condition
        // becomes a JSON-RPC internal error here, keeping the id so the
        // client can correlate it.
        stdio_write_error(req.id, error_code::internal_error, "Server busy");
    }
}

void server::stdio_write_line(const std::string& payload) {
    std::lock_guard<std::mutex> lock(stdio_writer_mutex_);
    if (stdio_writer_dead_ || stdio_out_fd_ < 0) {
        return;
    }
    std::string out = payload;
    out.push_back('\n');
    size_t total = 0;
#ifndef _WIN32
    // Set while a stop() is waiting and the client takes nothing.
    std::optional<std::chrono::steady_clock::time_point> stalled_since;
#endif
    while (total < out.size()) {
#ifdef _WIN32
        const int n = _write(stdio_out_fd_, out.data() + total,
                             static_cast<unsigned int>(out.size() - total));
#else
        // Wait for room in short rounds instead of inside write(), which a
        // client that stopped reading would block forever, and stop() with
        // it. Without a stop() the wait is as long as the client needs.
        struct pollfd pfd;
        pfd.fd = stdio_out_fd_;
        pfd.events = POLLOUT;
        pfd.revents = 0;
        if (::poll(&pfd, 1, 100) == 0) {
            if (stdio_stop_requested_.load()) {
                const auto now = std::chrono::steady_clock::now();
                if (!stalled_since) {
                    stalled_since = now;
                } else if (now - *stalled_since >= kStdioStopStall) {
                    // The rest of this line is lost. Nothing may follow a
                    // partial line, so the writer is dead from here on.
                    stdio_writer_dead_ = true;
                    LOG_WARNING("start_stdio: the client is not reading; "
                                "dropping unwritten output to stop");
                    return;
                }
            }
            continue;
        }
        // Ready, or an error that write() will report. A pipe that polls
        // writable has room for PIPE_BUF bytes, so this much cannot block.
        const ssize_t n =
            ::write(stdio_out_fd_, out.data() + total,
                    std::min<size_t>(out.size() - total, PIPE_BUF));
#endif
        if (n > 0) {
            total += static_cast<size_t>(n);
#ifndef _WIN32
            stalled_since.reset();
#endif
            continue;
        }
        // EAGAIN: the host gave us a non-blocking descriptor.
        if (n < 0 && (errno == EINTR || errno == EAGAIN)) {
            continue;
        }
        // EPIPE and friends: the client is gone. Latch dead so nothing
        // writes again; the complaint goes to stderr (the logger never
        // writes to stdout), so the JSON-RPC stream stays clean either way.
        // Hosts are responsible for SIGPIPE: ignore it or handle EPIPE.
        stdio_writer_dead_ = true;
        LOG_ERROR("start_stdio: write failed: ", std::strerror(errno));
        return;
    }
}

bool server::stdio_legacy_active() const {
    return is_session_initialized(stdio_session_id_);
}

bool server::stdio_pre_cancelled(const std::string& session_id,
                                 const std::string& rid) const {
    // Caller holds mutex_.
    if (session_id != stdio_session_id_) {
        return false;
    }
    auto pending = stdio_pending_.find(rid);
    return pending != stdio_pending_.end() && pending->second;
}

void server::stdio_write_request_scoped(const json& request_id, const json& message) {
    // Only while the request is in flight and not cancelled. The check and
    // the write are not one atomic step: a cancel processed by the reader
    // between them lets this one line out after the cancel was seen. The
    // client cannot tell that line from one written just before it sent the
    // cancel on this single ordered stream, and closing the window would
    // make the reader wait on the writer mutex behind a client that is not
    // draining stdout (a pipe deadlock), so the window is accepted.
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto session = in_flight_requests_.find(stdio_session_id_);
        if (session == in_flight_requests_.end()) {
            return;
        }
        auto running = session->second.find(request_id.dump());
        if (running == session->second.end() || running->second) {
            return;
        }
    }
    stdio_write_line(wire(message));
}

void server::stdio_write_error(const json& id, error_code code,
                               const std::string& message) {
    stdio_write_line(wire(response::create_error(id, code, message).to_json()));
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

bool server::set_mount_point(const std::string& mount_point, const std::string& dir, httplib::Headers headers) {
    return http_server_->set_mount_point(mount_point, dir, headers);
}

void server::close_session(const std::string& session_id) {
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

} // namespace mcp
