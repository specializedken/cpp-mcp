# MCP Protocol Framework

[Model Context Protocol (MCP)](https://modelcontextprotocol.io/specification/2025-11-25) is an open protocol that provides a standardized way for AI models and agents to interact with various resources, tools, and services. This framework implements the core functionality of the MCP protocol in C++17.

The server implements the [**2026-07-28**](https://modelcontextprotocol.io/specification/2026-07-28/) revision and, side by side in the same process, **2025-11-25**, 2025-06-18 and 2025-03-26 for clients that start with `initialize` (see [Protocol Eras](#protocol-eras-and-serverdiscover)). The two client classes speak the older revisions only (see [Client Usage](#client-usage)).

## Core Features

- **JSON-RPC 2.0 Communication**: Request/response communication based on JSON-RPC 2.0 standard
- **Two Protocol Eras**: Stateless 2026-07-28 requests and `initialize`-based sessions, on the same endpoint or pipe
- **Transports**: Streamable HTTP (`/mcp`), stdio (`start_stdio()`), and the deprecated HTTP+SSE on request (`enable_legacy_sse_transport`)
- **Tools**: Register and call tools with fail-closed validation for common JSON Schema constraints
- **Resources**: Static resources, file resources, and URI template-based dynamic resources
- **Prompts**: Server-defined prompt templates with typed arguments
- **Logging**: Structured log delivery to clients with per-session severity filtering
- **Progress & Cancellation**: Progress notifications for long-running operations and request cancellation
- **Streamed Replies**: Progress and log messages on the reply of the request they belong to
- **Change Notifications**: `subscriptions/listen` for tool, prompt and resource changes (2026-07-28)
- **Asking the Client for Input**: Elicitation, sampling and roots from inside a handler (2026-07-28)
- **Session Management**: Configurable session limits, inactive session timeout, and SSE keepalive
- **Public HTTP Hardening**: Bearer-token authorization hook, Origin and Host allowlisting, bounded request bodies, bounded queues, and sanitized error responses
- **Pagination**: Cursor-based pagination for `tools/list`, `resources/list`, `resources/templates/list`, and `prompts/list`
- **SSL/TLS**: Optional OpenSSL support for HTTPS servers and clients

## How to Build

```bash
cmake -B build
cmake --build build
```

Build with tests:
```bash
cmake -B build -DMCP_BUILD_TESTS=ON
cmake --build build
ctest --test-dir build --verbose
```

Build with SSL support:
```bash
cmake -B build -DMCP_SSL=ON
cmake --build build
```

### CMake Options

| Option | Default | Description |
|--------|---------|-------------|
| `MCP_BUILD_TESTS` | `OFF` | Build the test suite (uses Google Test via FetchContent) |
| `MCP_SSL` | `OFF` | Enable OpenSSL support for HTTPS |
| `MCP_MAX_SESSIONS` | `64` | Maximum concurrent sessions (0 = unlimited) |
| `MCP_SESSION_TIMEOUT` | `300` | Inactive session timeout in seconds (0 = disabled) |
| `MCP_SSE_KEEPALIVE_MS` | `30000` | SSE keepalive probe interval in milliseconds |
| `MCP_MAX_PATTERN_LENGTH` | `1024` | Longest string, in bytes, matched against a tool schema's `pattern` |

These can be overridden at build time (e.g. `-DMCP_MAX_SESSIONS=50`). The session settings can also be set at runtime via the `server::configuration` struct.

### Using as a Subdirectory

When including cpp-mcp in a parent project via `add_subdirectory()`, examples and tests are automatically excluded. The CMake options above are available as cache variables:

```cmake
set(MCP_MAX_SESSIONS 20 CACHE STRING "" FORCE)
add_subdirectory(external/cpp-mcp)
target_link_libraries(my_app PRIVATE mcp)
```

If you compile the sources with your own build system instead, add every `src/*.cpp` file and put `include/` and `common/` on the include path. The tuning macros have defaults in the headers, but a value you set must be the same for the library and the code that uses it.

## Components

### Server (`mcp_server.h`)

A server runs over HTTP (`start()`) or over stdio (`start_stdio()`), not both at once:

- **Streamable HTTP, 2026-07-28**: `POST /mcp` only. Every request stands on its own: no `initialize`, no session. See [Modern Streamable HTTP](#modern-streamable-http-2026-07-28).
- **Streamable HTTP, 2025-03-26 to 2025-11-25**: `POST /mcp` for requests, `GET /mcp` for SSE server-push, `DELETE /mcp` for session termination. Sessions are identified by the `Mcp-Session-Id` header. After `initialize`, clients send `MCP-Protocol-Version` on every request (per 2025-06-18); JSON-RPC batching is **not** supported.
- **Stdio**: newline-delimited JSON-RPC over stdin and stdout, for hosts that launch the server. Both eras. See [Stdio transport](#stdio-transport).
- **Legacy HTTP+SSE** (2024-11-05): `GET /sse` opens an SSE stream that delivers an endpoint URL, then `POST /message?session_id=...` for JSON-RPC messages. Off by default; set `enable_legacy_sse_transport = true` to serve it.

### Client (`mcp_sse_client.h`, `mcp_stdio_client.h`)

Two client implementations:
- **SSE Client**: Connects to servers over the deprecated HTTP+SSE transport (2024-11-05)
- **Stdio Client**: Launches a subprocess and communicates over stdin/stdout

Both use the `initialize` handshake. There is no Streamable HTTP client and no 2026-07-28 client yet.

### Message Processing (`mcp_message.h`)

JSON-RPC 2.0 `request` and `response` structs with safe `from_json()` that handles absent fields per spec (e.g., notifications without `id`).

### Tools (`mcp_tool.h`)

`tool_builder` fluent API for defining tools with JSON Schema parameters:

```cpp
auto tool = mcp::tool_builder("search")
    .with_description("Search documents")
    .with_string_param("query", "Search query", true)
    .with_number_param("limit", "Max results", false)
    .build();
```

### Resources (`mcp_resource.h`)

Static resources, file resources (with auto MIME detection), and URI template-based dynamic resources:

```cpp
// Static resource
auto res = std::make_shared<mcp::text_resource>("app://status", "status", "text/plain");
res->set_text("OK");
server.register_resource("app://status", res);

// Dynamic resource template
server.register_resource_template(
    "app://items/{id}", "item", "application/json", "Item by ID",
    [](const std::string& uri, const std::map<std::string, std::string>& params,
       const std::string& session_id) -> mcp::json {
        return {{"uri", uri}, {"mimeType", "application/json"},
                {"text", get_item_json(params.at("id"))}};
    });
```

Captures are percent-decoded before the handler sees them (`items/a%2Fb`
arrives as `a/b`). A URI does not match when a capture is a malformed escape
(`%` without two hex digits) or decodes to control characters or `..` path
segments, so captures never carry path traversal or unprintable bytes into a
handler. Registration throws `std::invalid_argument` for templates with two
variables in a row (`{a}{b}`), an unclosed `{`, or an empty name (`{}`).

## Server Setup

```cpp
mcp::server::configuration conf;
conf.host = "0.0.0.0";
conf.port = 8080;
conf.max_sessions = 20;        // Override default
conf.session_timeout = 60;     // 60s idle timeout (see below)
conf.allowed_origins = {"http://localhost:3000"};  // exact Origin allowlist
conf.allowed_hosts = {"api.example.com"};          // exact Host allowlist
conf.max_request_body_size = 1024 * 1024;
conf.max_json_depth = 64;      // refuse deeper nesting before parsing (0 = no limit)
conf.max_queued_tasks = 1024;
conf.max_queued_http_requests = 128;
conf.max_concurrent_calls = 32;  // cap on concurrent tools/call etc.; 0 = unlimited
conf.read_timeout_sec = 5;       // socket timeouts; these are httplib's effective defaults
conf.write_timeout_sec = 5;
conf.keep_alive_timeout_sec = 5;

mcp::server srv(conf);
srv.set_server_info("My Server", "1.0.0");
srv.set_capabilities({
    {"tools", {{"listChanged", true}}},
    {"resources", {{"subscribe", true}}},
    {"prompts", {{"listChanged", true}}},
    {"logging", mcp::json::object()}
});
```

`session_timeout` counts idle time only. A session with a request in flight,
including one still waiting for a pool thread, never expires, and its idle time
restarts when the last request ends. A handler that never returns therefore
keeps its session, and its `max_sessions` slot, until the client sends `DELETE`
or the server stops; long handlers should poll `is_cancelled()`.

### Origin and Host rules

Every request passes a security gate before any route runs, including `OPTIONS` preflight requests and static files served by `set_mount_point`. A request that fails the gate gets HTTP 403 with a JSON-RPC error body and no CORS headers.

**Origin rules** (`allowed_origins`):

- A request without an `Origin` header is always allowed; this keeps non-browser clients (curl, native apps) working.
- If the list contains `"*"`, any Origin is allowed (explicit opt-in to the old permissive behaviour).
- Otherwise, if the list is non-empty, the Origin must match an entry exactly.
- If the list is empty (the default), a browser Origin is allowed only when the server is bound to a loopback address (`localhost`, `127.0.0.1` or `::1`) and the Origin's host is also a loopback name, with `http` or `https` and any port. A server bound to anything else (e.g. `0.0.0.0`) with an empty list refuses every Origin.
- The Origin value `null` (sent by sandboxed pages and `file://` documents) is refused unless the list explicitly contains `"null"` or `"*"`.

**Host rules** (`allowed_hosts`, DNS-rebinding protection):

- If the list contains `"*"`, the Host check is off.
- Otherwise, if the list is non-empty, the `Host` header must match an entry case-insensitively; an entry without a port matches that host with any port, an entry with a port matches only that port.
- If the list is empty (the default) and the server is bound to a loopback address, only `localhost`, `127.0.0.1` and `[::1]` are accepted, with or without the server's own port. A server bound to anything else does not check Host, because it cannot know its public names; set `allowed_hosts` in that case.
- A missing `Host` header is refused whenever the check is active.

**CORS headers** are sent only for requests with an Origin the rules allow: `Access-Control-Allow-Origin: *` when the list contains `"*"`, otherwise the request's own Origin plus `Vary: Origin`, along with the methods, headers and expose-header lists. Requests without an Origin get no CORS headers.

Static files served by `set_mount_point` pass through this gate, but they do not go through bearer-token authorization; put them behind your own auth or a reverse proxy if they are sensitive.

### Public HTTP Deployment

For browser or internet-reachable deployments, put the server behind HTTPS and configure a bearer-token validator. The library enforces `Authorization: Bearer <token>` on all HTTP transport requests when an auth handler is present, and binds each session to the credentials that created it (see [Behaviour changes](#behaviour-changes)); token issuance, refresh, scopes, and revocation remain application responsibilities.

```cpp
mcp::server::configuration conf;
conf.host = "0.0.0.0";
conf.port = 8080;
conf.allowed_origins = {"https://app.example.com"};
conf.allowed_hosts = {"mcp.example.com"};
conf.enable_legacy_sse_transport = false;
conf.expose_error_details = false;
conf.auth_resource_metadata_url =
    "https://mcp.example.com/.well-known/oauth-protected-resource";
conf.max_request_body_size = 1024 * 1024;
conf.max_queued_tasks = 1024;
conf.max_queued_http_requests = 128;

mcp::server srv(conf);
srv.set_auth_handler([](const std::string& token, const std::string& session_id) {
    return validate_access_token(token, "example-mcp", session_id);
});
```

The application or reverse proxy must serve the RFC 9728 protected-resource metadata URL. Use `set_detailed_auth_handler()` when authorization needs to distinguish an invalid token from insufficient scopes:

```cpp
srv.set_detailed_auth_handler(
    [](const std::string& token, const std::string& session_id) {
        auto principal = validate_access_token(token, "example-mcp");
        if (!principal) return mcp::auth_result::reject();
        if (!principal->has_scope("files:read")) {
            return mcp::auth_result::insufficient_scope("files:read");
        }
        return mcp::auth_result::allow(principal->subject);
    });
```

The server binds each session to the credentials that created it: later requests for that session must present matching credentials, and requests with other credentials are answered exactly like requests for unknown sessions. Returning `auth_result::allow(principal)` binds the session to a stable principal, so short-lived access tokens can rotate without forcing a new MCP session. Allowing without a principal (or using the simple boolean handler from `set_auth_handler()`) binds the session to the literal token string instead, so a refreshed token no longer matches the session it replaced.

`allowed_origins` and `allowed_hosts` are DNS-rebinding protection: they keep a malicious web page from driving your server through the victim's browser. On a public bind, set both to the exact origins and hostnames your deployment serves (see [Origin and Host rules](#origin-and-host-rules)); an empty `allowed_hosts` on a non-loopback bind means no Host check at all.

`max_queued_http_requests` bounds memory during overload. cpp-httplib closes newly accepted sockets once this queue is full, so clients may observe a connection reset rather than an HTTP 503 response. Set it to `0` only when an upstream proxy provides a suitable connection/backpressure limit.

Tool argument validation covers types (including unions and `null`), `required`, `properties`, `additionalProperties`, `enum`, `const`, numeric and length bounds, `minProperties`/`maxProperties`, `dependentRequired`, patterns, array constraints, and `allOf`/`anyOf`/`oneOf`/`not`.

Two dialects are supported, chosen by `$schema`: 2020-12 (`https://json-schema.org/draft/2020-12/schema`, also assumed when `$schema` is absent) and draft-07 (`http://json-schema.org/draft-07/schema`), each with `http` or `https` and with or without a trailing `#`. Any other dialect is a tool error that names it. Neither is implemented in full. These keywords are not supported: `$ref`, `$dynamicRef`, `$recursiveRef`, `if`/`then`/`else`, `contains`/`minContains`/`maxContains`, `prefixItems`, `patternProperties`, `propertyNames`, `dependentSchemas`, draft-07 `dependencies`, `unevaluatedItems`, `unevaluatedProperties`, and the array form of `items`. Annotations (`title`, `default`, `examples`, `format` and the like) and `x-` extensions are ignored.

A schema that uses an unsupported keyword, or is invalid (an unknown `type` name, a non-numeric `minimum`, a `pattern` that does not compile, and so on), fails closed with a tool error when the call reaches it. This holds inside `not`, `anyOf` and `oneOf` too: an `anyOf` with a branch that cannot be evaluated is refused even if another branch matches. Applications needing full JSON Schema support should validate with a dedicated schema library in the tool handler.

A string checked against `pattern` may be at most `MCP_MAX_PATTERN_LENGTH` bytes (1024 by default); a longer one is a validation error, even inside `not` or `oneOf`. The limit exists because `std::regex` can recurse for every byte it matches, and overflowing the stack kills the server. Strings without a `pattern` are not affected. Before raising the limit, check your patterns against your threads' stack size: each level of grouping costs more stack per byte, and sanitizer builds cost several times more. The limit does not protect against patterns that backtrack exponentially, so avoid those.

### Concurrency cap and socket timeouts

`max_concurrent_calls` caps how many `tools/call`, `resources/read` and `prompts/get` requests may run at the same time (default 32; `0` means unlimited). A call that arrives over the cap is refused immediately with HTTP 503, a `Retry-After: 1` header and a JSON-RPC error body (`-32603 "Server busy"`) that keeps the request's id, so the client can retry. Other methods — `tools/list`, `ping`, notifications and the rest — are never capped. Keep the cap below `http_thread_pool_size`: each admitted call parks one HTTP worker for its whole run, so a cap at or above the worker count (or unlimited) lets slow calls occupy every worker and starve the uncapped methods; `start()` logs a warning when that happens. The cap bounds concurrency but does not move work off the worker threads — replies are synchronous JSON — so a busy server still needs enough workers for its cap plus its streams.

`read_timeout_sec`, `write_timeout_sec` and `keep_alive_timeout_sec` (all default 5, the values cpp-httplib effectively runs with) bound socket lifetimes. The read timeout limits how long a request body may take to arrive (slow-request protection). The write timeout applies per write: it only bites a peer that has stopped reading with a full send buffer, so a healthy SSE stream — whose client reads — is not cut by it. The keep-alive timeout is how long an idle keep-alive connection waits for the next request. `0` is not "unlimited" for any of the three: cpp-httplib passes it to `select` as an immediate timeout.

### Stdio transport

For hosts that launch the server as a subprocess — the common MCP pattern — the server can speak newline-delimited JSON-RPC over stdin/stdout instead of HTTP:

```cpp
mcp::server srv(conf);  // host and port are ignored in this mode
// ... register tools and prompts ...
srv.start_stdio();  // blocks until stdin closes or stop() is called
```

`start_stdio()` reads newline-delimited JSON-RPC from stdin and writes replies to stdout. It returns when the input closes (EOF): every frame read so far is then processed and its reply written, so the half-close pattern (write, close stdin, read the answers) works. When `stop()` is called from another thread it returns promptly instead: queued-but-unstarted requests are dropped without answering, while running handlers finish and their replies still reach the wire. If the client has stopped reading stdout, `stop()` gives up on it after one second without progress and drops what is unwritten, so the last line may be cut short. A `start_stdio(in_fd, out_fd)` overload runs the same transport over explicit descriptors; the caller keeps ownership of both. See `examples/stdio_server_example.cpp`.

- **stdout is the protocol pipe.** Only MCP messages are ever written there. The logger writes to stderr; keep all logging there, because anything else on stdout corrupts the pipe and crashes the client.
- **SIGPIPE must be ignored or handled by the host.** The library's own code installs no signal handler, but on POSIX systems the bundled cpp-httplib sets SIGPIPE to ignored for the whole process when an `mcp::server` is created. If you change that afterwards, handle `EPIPE` yourself. A write to a closed pipe is logged to stderr and the writer goes quiet for good.
- **Validation matches the HTTP transports exactly** (the same `parse_jsonrpc_message` path): a malformed envelope gets the same JSON-RPC error HTTP would give — typically `-32600`, with its safe id preserved (null when the id itself is invalid; invalid `params` gives `-32602`) — broken JSON gets `-32700` with a null id, and the reader recovers and keeps serving. Notifications draw no response; client responses (a `result`/`error` without a `method`) are accepted and ignored.
- **Requests are dispatched to the thread pool**, and replies go out as they become ready, not necessarily in request order. When the queue is full, the request is answered immediately with `-32603 "Server busy"` (the HTTP path answers `503 {"error":"Server busy"}` — a status stdio cannot express). Notifications are processed inline on the reading thread, so a slow notification handler delays reading, exactly as it delays the next request on an HTTP connection.
- **Frame limits apply:** a line longer than `max_request_body_size` is discarded whole and answered with `-32600 "Payload too large"` (null id), keeping the next frame aligned; a frame nested deeper than `max_json_depth` is refused before parsing.
- **The stdio session has the fixed id `"stdio"`** (also its remote address in `get_sessions()`). It never expires with `session_timeout` and does not count against `max_sessions`, because it lives as long as the transport and cannot be replaced.
- **One transport per server.** `start()` refuses while stdio runs and `start_stdio()` refuses while HTTP runs, while a shutdown is in progress, or after a completed stdio run.
- **Server-to-client requests are not supported** on stdio (there is no way to await an answer over the same pipe) and are never written to a client that has not completed the legacy handshake; progress and log notifications work and reach the client before the tool result that sent them.
- **Windows:** the read is blocking, so `stop()` takes effect when stdin closes. The write is blocking too, so a client that stopped reading stdout can still block `stop()`.

#### Modern (2026-07-28) clients over stdio

With the default `protocol_eras::both` the same process serves both eras; the first thing the client sends decides which.

- **Discover probe.** A dual-era client sends `server/discover` first, with the modern `_meta` fields. A `DiscoverResult` means the server is modern; an unsupported version gets `-32022` with `data.supported` (a recognised modern error, so the client must not fall back); any other error (a legacy-only server answers `-32600` before `initialize`) means the client falls back to `initialize`. A modern client needs no `initialize` at all: every request stands on its own `_meta`.
- **Era of the process.** A request with modern `_meta` is served statelessly until the client completes the legacy handshake (`initialize`, then `notifications/initialized`). From then on the process is legacy: modern `_meta` is ignored and the legacy rules apply to every later request. A `notifications/initialized` with no answered `initialize` before it is ignored (a warning goes to stderr), and always under `protocol_eras::modern`, which also refuses `initialize` with the supported versions in `error.data.supported`.
- **No server-to-client requests, no unsolicited notifications.** While the process is not legacy-initialized, `send_request`, `broadcast_notification`, `broadcast_log` and the session-id forms of `send_log` and `send_progress` write nothing (a warning goes to stderr). What a modern client receives is its replies, the messages of its `subscriptions/listen` streams and, for an in-flight request, `send_progress(ctx, ...)` and `send_log(ctx, ...)` output (logs only when the request carried `logLevel`). Under a legacy-initialized process all of these work as before.
- **Cancellation.** `notifications/cancelled` reaches a modern request whether it is running or still queued. After it, the server writes nothing more for that request: no progress, no log and no reply. A cancel that arrives after the handler has returned is ignored and the reply goes out. A cancel can let at most one line through that was already being written when it was read. Legacy requests keep their replies after a cancel, but a legacy request cancelled while queued now sees the cancel from the start. Handlers should poll `is_cancelled(ctx)`.
- **One id namespace.** Modern and legacy requests share one id space per process: an id is refused with `-32600` "Duplicate request id" from the moment it is read until its reply is written, and is accepted again after that.
- **Shutdown.** Closing stdin cancels no request (it does drop every `subscriptions/listen`): queued and running requests finish, their replies are written, then `start_stdio()` returns. A handler that ignores `is_cancelled` therefore keeps `start_stdio()` from returning after EOF; there is no timeout.
- **Client responses.** A modern client must not send JSON-RPC responses. One that does is ignored, never answered, with a stderr warning. A legacy session answers server requests legitimately, so no warning there.

### Behaviour changes

The secure defaults described below differ from earlier versions. If you upgrade an existing deployment, check these:

- **The legacy HTTP+SSE transport is off by default.** A default-constructed server now serves only the Streamable HTTP endpoints (`/mcp`). Restore with `enable_legacy_sse_transport = true`. Note that `mcp_sse_client` speaks the legacy transport, so a server used with that client needs the flag.
- **An empty `allowed_origins` is no longer permissive.** Browsers talking to a loopback-bound server may still use loopback page Origins; every other Origin is refused unless listed. Restore the old behaviour with `allowed_origins = {"*"}`.
- **`allowed_hosts` is new.** On a loopback bind it accepts only loopback Host names by default; on any other bind it is not checked. Set it explicitly for public deployments, or restore the old behaviour with `allowed_hosts = {"*"}`.
- **`POST /mcp` now requires `Content-Type: application/json`** (415 otherwise) **and a spec-compliant `Accept` header** (406 if it does not offer both `application/json` and `text/event-stream`). Set `require_accept_header = false` for clients that omit `Accept`. The legacy `/message` endpoint checks the content type only.
- **Long strings are refused where a `pattern` applies.** A tool argument longer than `MCP_MAX_PATTERN_LENGTH` (1024 bytes) that the input schema checks with `pattern` is now a validation error. Raise the limit at build time only as far as your thread stacks allow.
- **Schemas that cannot be evaluated always refuse the call.** An unsupported keyword or an invalid schema used to count as a mismatch, so `not` accepted the value and `anyOf`/`oneOf` could pass on another branch. The call is now a tool error, even for an `anyOf` whose other branch matches. Unknown `type` names count as invalid.
- **`HEAD` on `/mcp` and `/sse` gets 405.** It used to be handled as a `GET`: on `/sse` it held a session slot, and on `/mcp` it cut off the session's live stream.
- **Tool schemas are read more strictly.** These used to be ignored and are now tool errors at call time: a `$schema` naming a dialect other than 2020-12 or draft-07; a non-numeric `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum` or `multipleOf` (draft-4's `"exclusiveMinimum": true` included); and `dependencies`, `unevaluatedItems` and `$recursiveRef`. `dependentRequired`, also ignored before, is now enforced. A bad keyword value is refused even when the argument's type means the keyword does not apply.
- **Session limits moved:** `MCP_MAX_SESSIONS` defaults to 64 (was 10) and `MCP_SESSION_TIMEOUT` to 300 seconds (was 30).
- **Sessions are bound to the credentials that created them.** With an auth handler configured, a request that names a session must present matching credentials; requests with other credentials are answered exactly like requests for unknown sessions (404, or an accepted 202 for legacy pings). The simple boolean handler from `set_auth_handler()` binds the literal token string, so a refreshed token no longer authorizes the session it replaced; use `set_detailed_auth_handler()` and return `auth_result::allow(principal)` to bind sessions to a stable principal instead.
- **A handler can no longer set `resultType: "input_required"` itself.** A 2026-07-28 request whose handler returns it is answered `-32603`; throw `mcp::input_required` instead (see [Asking the client for input](#asking-the-client-for-input-2026-07-28)).

### Registering Tools

```cpp
auto echo = mcp::tool_builder("echo")
    .with_description("Echo input back")
    .with_string_param("text", "Text to echo")
    .build();

srv.register_tool(echo, [](const mcp::json& args, const std::string& session_id) -> mcp::json {
    return mcp::json::array({{{"type", "text"}, {"text", args["text"]}}});
});
```

#### Request context

Handlers can take a `mcp::request_context` instead of a bare session id. It
carries what the server knows about the request — protocol version, client
name/version/capabilities, effective log level, remote address, JSON-RPC id and
`params._meta` — and has matching `send_log` / `send_progress` / `is_cancelled`
overloads:

```cpp
srv.register_tool(echo, [&srv](const mcp::json& args, const mcp::request_context& ctx) -> mcp::json {
    srv.send_progress(ctx, ctx.meta.value("progressToken", mcp::json()), 0.5, 1.0);
    return mcp::json::array({{{"type", "text"}, {"text", args["text"]}}});
});
```

Prefer this form for new code. MCP 2026-07-28 drops protocol-level sessions and
moves the same facts into per-request `_meta`, so a handler written against
`request_context` serves both eras unchanged. `(params, session_id)` handlers
stay supported as adapters.

When a detailed auth handler is configured, the context also carries the
session's `principal` — the identity reported at bind time — and it stays
empty for token-bound or unauthenticated sessions.

### Registering Prompts

```cpp
mcp::prompt summarize;
summarize.name = "summarize";
summarize.description = "Summarize a document";
summarize.arguments = {{"uri", "Document URI", true}, {"style", "Summary style", false}};

srv.register_prompt(summarize, [](const mcp::json& args, const std::string& session_id) -> mcp::json {
    return {
        {"description", "Summarize " + args.value("uri", "")},
        {"messages", mcp::json::array({
            {{"role", "user"}, {"content", {{"type", "text"},
             {"text", "Please summarize: " + args.value("uri", "")}}}}
        })}
    };
});
```

### Logging

Clients set their desired log level via `logging/setLevel`. The server filters messages per session:

```cpp
// Send a log message to a specific session
srv.send_log(session_id, "info", "my_component", "Processing started");

// Broadcast to all sessions that accept this level
srv.broadcast_log("warning", "my_component", "Rate limit approaching");
```

Log levels follow syslog severity: `debug`, `info`, `notice`, `warning`, `error`, `critical`, `alert`, `emergency`.

### Progress Notifications

For long-running tool handlers, report progress back to the client:

```cpp
srv.register_tool(long_tool, [&srv](const mcp::json& args, const mcp::request_context& ctx) -> mcp::json {
    const auto token = ctx.meta.value("progressToken", mcp::json());

    for (int i = 0; i < 100; i++) {
        if (srv.is_cancelled(ctx)) {
            return mcp::json::array({{{"type", "text"}, {"text", "Cancelled"}}});
        }
        if (!token.is_null()) {
            srv.send_progress(ctx, token, i, 100, "Step " + std::to_string(i));
        }
        // ... do work ...
    }
    return mcp::json::array({{{"type", "text"}, {"text", "Done"}}});
});
```

### Streamed POST Replies

A POST to `/mcp` whose `params._meta` carries a `progressToken` gets a
`text/event-stream` reply instead of inline JSON — as long as the request's
`Accept` header accepts `text/event-stream`. Everything for that request
rides the stream:

- `send_progress` notifications carrying the request's token,
- `send_log(request_context, ...)` log messages,
- the final JSON-RPC response as the last event, which ends the stream.

Session logs, broadcasts and server-to-client requests keep using the
session's GET stream. A POST without a progress token is unchanged: inline
`application/json`, with progress going to the GET stream.

The streamed reply carries `Content-Type: text/event-stream`,
`Cache-Control: no-cache` and `X-Accel-Buffering: no`. Streamed calls run on
the server thread pool, so the concurrency cap still applies: a call over the
cap is refused with the plain `503` body before any stream byte starts, and a
second streamed request reusing a token that is already in flight is refused
with `400` / `-32602`.

If the client closes the stream, the request is cancelled: `is_cancelled()`
turns true in the handler, the stream ends, and the handler's result is
dropped when it arrives.

### Protocol Eras and server/discover

The server speaks both protocol eras at once. `protocol_eras` controls how:

```cpp
srv_conf.protocol_eras = mcp::protocol_eras::both;  // default
```

- `both` (default): a request carrying the modern per-request `_meta`
  (`io.modelcontextprotocol/protocolVersion` and
  `io.modelcontextprotocol/clientCapabilities`) is served statelessly — no
  `initialize`, no session. Everything else keeps the legacy session rules.
  Legacy clients never send modern `_meta`, so they are unaffected.
- `modern`: only the modern path exists; `initialize` is refused with
  `-32601`, naming the supported versions in `error.data.supported`.
- `legacy`: the modern path is off; requests carrying modern `_meta` fall
  back to the legacy rules.

How the modern path works over HTTP is described in the next section.

Every modern result carries `resultType` (default `"complete"`) and
`_meta["io.modelcontextprotocol/serverInfo"]`. The six cacheable methods —
`server/discover`, `tools/list`, `prompts/list`, `resources/list`,
`resources/templates/list` and `resources/read` — additionally carry `ttlMs`
and `cacheScope`, configured by:

```cpp
srv_conf.cache_ttl_ms = 0;              // 0 means immediately stale
srv_conf.cache_scope = "private";       // or "public"
srv_conf.cache_overrides["tools/list"] = {99, "public"};  // per method
```

`server/discover` is served statelessly too: it answers with the
`supportedVersions` built from the configured eras, the capabilities,
`instructions` when set, and the cache fields. A modern caller gets the
configured capabilities plus the change-notification flags described under
`subscriptions/listen`; `initialize` and a legacy caller get the configured
ones unchanged. A dual-era
client can probe it before `initialize` to find out which eras the server
speaks.

Under modern requests, logs ride only when the request's `_meta` carries a
`logLevel`: that level filters them, and its absence means the server sends
no `notifications/message` for that request.

### Modern Streamable HTTP (2026-07-28)

With `protocol_eras` set to `both` (default) or `modern`, a POST to `/mcp`
is served statelessly when it is a modern request: no `initialize`, no
`Mcp-Session-Id`. Nothing is minted, echoed or kept between requests; a
session id sent on a modern request is ignored, and a legacy session it
names is never read or touched.

A POST is modern when its `MCP-Protocol-Version` header or its
`_meta["io.modelcontextprotocol/protocolVersion"]` names a 2026-07-28
version. Other POSTs keep the legacy rules (under `both`), and `initialize`
always stays legacy under `both`. Under `modern` every POST must be modern:
a missing version header is `-32020`, and `initialize` gets `404` / `-32601`
with `error.data.supported`.

A modern request must carry:

| Header | Must equal |
|--------|------------|
| `MCP-Protocol-Version` | the `_meta` protocol version |
| `Mcp-Method` | `method` |
| `Mcp-Name` | `params.name` (`tools/call`, `prompts/get`) or `params.uri` (`resources/read`) |
| `Accept` | lists `application/json` and `text/event-stream` (unless `require_accept_header` is off) |

Header names are case-insensitive, values are not. A value that is not plain
ASCII (or has leading or trailing whitespace, or looks like the sentinel) is
sent as `=?base64?<Base64 of the UTF-8 value>?=`. Header values are compared
exactly as sent: the vendored httplib no longer percent-decodes `mcp-*`
headers. A repeated mirrored header is refused. A notification needs only
the version header and gets `202` with no body.

Status mapping:

| Situation | Status | Code |
|-----------|--------|------|
| header or version mismatch, missing header, bad characters | 400 | `-32020` |
| missing client capability | 400 | `-32021` |
| unsupported protocol version | 400 | `-32022` |
| malformed `_meta` (checked before dispatch) | 400 | `-32602` |
| unknown or removed method (a notification too, without an id) | 404 | `-32601` |
| concurrency cap | 503 + `Retry-After` | `-32603` |
| everything a handler produces, errors included | 200 | as produced |

Streamed replies (a progress token, or a `logLevel` with an `Accept` that
allows `text/event-stream`) work as described above, and closing the stream
cancels the request. Every modern POST has its own transport key, so two
clients may use the same JSON-RPC `id`. `request_context::principal` is the
principal of that request's own authentication, `has_session()` is false,
and `session_id` holds the transport key.

`GET /mcp` and `DELETE /mcp` answer `405` with `Allow: POST, OPTIONS` under
`modern`; under `both` they serve legacy sessions only.

#### Mirroring arguments into headers

Mark a tool's input property with `x-mcp-header` to have clients copy its
value into an `Mcp-Param-<Name>` header, so gateways can route on it:

```cpp
mcp::tool t;
t.name = "execute_sql";
t.parameters_schema = {
    {"type", "object"},
    {"properties", {{"region", {{"type", "string"}, {"x-mcp-header", "Region"}}},
                    {"query", {{"type", "string"}}}}}};
srv.register_tool(t, handler);
```

When the argument has a value the header is required and must match it;
integers compare numerically; with a `null` or absent value the header must
not be sent. `register_tool` throws `std::invalid_argument` for an
annotation that is not a valid header token, a name used twice
(case-insensitively), a type other than string, integer or boolean (a type
array with exactly one of them plus `null` is fine) or a property not
reachable through a chain of `properties` keys.

Browser clients: the preflight echoes the requested headers that are in the
allowed set, which includes `Mcp-Method`, `Mcp-Name` and the `Mcp-Param-*`
names of the registered tools. Modern responses expose only `Retry-After`.

### `subscriptions/listen` (2026-07-28)

A modern client asks for change notifications with one long-lived request, on
`/mcp` or over stdio. Legacy sessions get `-32601` for it and keep their own
`resources/subscribe`, which is accepted as before and delivers nothing;
`broadcast_notification` remains the way to reach them.

```json
{"jsonrpc": "2.0", "id": 1, "method": "subscriptions/listen",
 "params": {
   "_meta": {"io.modelcontextprotocol/protocolVersion": "2026-07-28",
             "io.modelcontextprotocol/clientCapabilities": {}},
   "notifications": {"toolsListChanged": true,
                     "resourceSubscriptions": ["file:///config.json"]}}}
```

**Filter.** `notifications` is required and must be an object.
`toolsListChanged`, `promptsListChanged` and `resourcesListChanged` must be
booleans, `resourceSubscriptions` an array of strings, or the reply is
`-32602`. Other fields are ignored.

**Acknowledgment.** The first message of a subscription is
`notifications/subscriptions/acknowledged`, holding the part of the filter the
server will honour:

- a flag, when the client sent `true` and the server declares `listChanged`
  for that kind;
- the URIs that name a registered resource or match a registered template at
  that moment, when the server declares `resources.subscribe`. The others are
  left out.

An empty result is still a valid subscription. Every message of a
subscription carries `_meta["io.modelcontextprotocol/subscriptionId"]`, the
`id` of the listen request as sent.

**Declared capabilities.** A kind is served when `set_capabilities` has its key
(`tools`, `prompts`, `resources`) or something of that kind is registered. For
a served kind, modern clients are told `listChanged: true` (and
`subscribe: true` for resources), unless the configured value says `false`.
**If you register the first tool, prompt or resource of a kind after clients
may already be listening, configure the key up front**, for example
`srv.set_capabilities({{"tools", mcp::json::object()}})`; otherwise those
listeners were not granted that kind and hear nothing about it.

**Events.** `register_tool`, `register_prompt`, `register_resource` and
`register_resource_template` send the matching `list_changed`. Changes to a
resource's content are yours to report:

```cpp
srv.notify_resource_updated("file:///config.json");  // any thread
```

It reaches the subscriptions that hold exactly that URI. Publishing only
queues, so it never waits for a client. Progress and log notifications belong
to their request and never appear on a subscription.

**Bounds.**

| Field | Default | Meaning (`0` = unlimited) |
|-------|---------|---------------------------|
| `max_subscriptions` | 16 | open subscriptions, all clients together |
| `max_subscriptions_per_principal` | 4 | per principal reported by the detailed auth handler; without one only the total applies |
| `max_subscription_queue` | 256 | messages waiting on one subscription; `0` lets a client that does not read grow the server's memory |
| `max_resource_subscriptions` | 256 | URIs in one listen; more is `-32602` |

A listen over either of the first two is refused with `-32603 "Server busy"`
(HTTP 503 and `Retry-After: 1`). Listens do not count against
`max_concurrent_calls`, but over HTTP each one parks an HTTP worker while it is
open: keep `max_subscriptions + max_concurrent_calls` below
`http_thread_pool_size` (`start()` warns otherwise), and count legacy SSE
streams too. A subscription whose queue is full is ended by the server, which
is the client's cue to listen again and re-read the lists.

**Over HTTP** the reply is always an SSE stream (status 200), with a keepalive
comment while idle (`MCP_SSE_KEEPALIVE_MS`). The client ends the subscription
by closing the stream. With `require_accept_header` on, the usual `Accept`
rule applies; with it off, the stream is sent whatever `Accept` says.

**Over stdio** all subscriptions share stdout; tell them apart by the
subscription id. The client ends one with `notifications/cancelled` naming the
listen id, after which nothing more is written for it (a message already being
written may still arrive). The id stays in use while the subscription is open.
Closing stdin drops every subscription without a word.

**When the server ends one** (`stop()`, or a full queue) it sends the final
response to the listen request, `{"resultType": "complete", ...}`, then closes
the stream over HTTP, or sends `notifications/cancelled` for the listen id over
stdio. `stop()` discards notifications not yet written. Over HTTP a client that
stopped reading delays it by a few write timeouts at most, over stdio by about
a second (not on Windows, where the write to the pipe has no timeout).

### Asking the client for input (2026-07-28)

2026-07-28 has no server-initiated requests. A handler that needs something
from the client ends the request with `input_required`; the client gathers the
answers and sends the request again, with a new id, the answers in
`inputResponses` and the state echoed in `requestState`. Nothing is kept on the
server in between. `tools/call`, `prompts/get` and `resources/read` can do this.

A handler asks by throwing `mcp::input_required`, with the input requests
(`elicitation/create`, `sampling/createMessage` or `roots/list`, under keys you
choose) and, optionally, a state to get back:

```cpp
mcp::server::configuration conf;
// With MCP_SSL. Without it, implement mcp::request_state_codec.
conf.request_state_codec =
    std::make_shared<mcp::hmac_request_state_codec>(load_key());  // >= 32 bytes
mcp::server srv(conf);

srv.register_tool(refund_tool,
    [&ledger](const mcp::json& args, const mcp::request_context& ctx) -> mcp::json {
        auto text = [](const std::string& message) {
            return mcp::json::array({{{"type", "text"}, {"text", message}}});
        };
        const std::string order = args.at("order").get<std::string>();

        const auto answer = ctx.input_responses.find("confirm");
        if (ctx.request_state.is_null() || answer == ctx.input_responses.end()) {
            mcp::json form = {
                {"mode", "form"},
                {"message", "Refund order " + order + "?"},
                {"requestedSchema",
                 {{"type", "object"},
                  {"properties", {{"reason", {{"type", "string"}}}}}}}};
            throw mcp::input_required(
                {{"confirm", {{"method", "elicitation/create"}, {"params", form}}}},
                {{"refund", ledger.new_id()}});
        }
        if (answer->value("action", "") != "accept") {
            return text("Refund cancelled");
        }
        // The state opened, so this caller was asked about these arguments.
        // It can still be sent again until it expires: claim the id once.
        if (!ledger.claim(ctx.request_state.at("refund").get<std::string>())) {
            return text("Already refunded");
        }
        ledger.refund(order);
        return text("Refunded");
    });
```

**What the answers prove.** Nothing. `ctx.input_responses` and `ctx.is_retry`
are client input: any request can carry any answers. What a handler can rely on
is `ctx.request_state`, which is null or the value an earlier attempt passed to
`input_required`. If the handler needs to know what it asked, put that in the
state. When an answer is missing, ask again.

**What the server checks.** It sends a request only if the client declared the
capability for it (`elicitation` with `form` or `url`, where an empty object
means form; `sampling`, with `tools` or `context` when the request uses them;
`roots`). Otherwise the request fails with `-32021` naming what is missing: HTTP
400 on a JSON reply, while a streamed reply has already sent its 200 and
carries the error in the stream. A malformed input request is `-32603` with a
log line.

**State.** The client holds it, so it is treated as attacker controlled:

- Without `request_state_codec` no state is sent (`-32603`) or accepted.
  Input requests without a state need no codec.
- The library seals, with the application's value, the caller, an expiry
  (`request_state_ttl_sec`, default 600; 0 means already expired), the method
  and the parameters without `_meta`, `inputResponses` and `requestState`.
  Anything that does not match gives `-32602` "Invalid or expired
  requestState", and the handler does not run.
- The caller is the principal reported by the detailed auth handler. A token
  without a principal is bound by its SHA-256, so a refreshed token invalidates
  the states sent to the old one: use `set_detailed_auth_handler` and report a
  principal. Without `MCP_SSL` there is no SHA-256, and such a caller gets and
  gives no state at all. With no authentication, and on stdio, states are bound
  to no one.
- `max_request_state_bytes` (default 64 KiB) limits the state both ways; 0
  means none, not unlimited. With `MCP_SSL` the parameters are bound by their
  digest. Without it the state carries them whole, so large arguments do not
  fit, and the two kinds of build do not accept each other's states.
- `hmac_request_state_codec` authenticates but does not hide: the client can
  read the value and the principal. Its second argument takes older keys, for
  rotation. Use one key per service; services sharing a key can accept each
  other's states.
- **A state is not single use.** It can be replayed, on the same request by the
  same caller, until it expires. An action that must happen once has to be
  recorded by the server, as `ledger.claim` does above.

**Resources.** To read the answers, register the template with a handler taking
a `request_context`, or override `resource::read_for_request`. Because
`register_resource_template` now has two overloads, a generic lambda passed to
it is ambiguous, and so is a `std::bind` expression that ignores the third
argument: use a lambda that spells the parameter types.

**Older clients.** A legacy request cannot be asked: a tool returns an
`isError` result and the other methods a `-32603` error, both saying that the
client's protocol version does not support input requests.

A `resources/read` completed on a retry carries `ttlMs: 0` and
`cacheScope: "private"` whatever is configured, because its result depends on
answers that are not part of a cache key.

### Server-to-Client Notifications

These calls reach sessions, that is, clients that started with `initialize`. For 2026-07-28 clients see [`subscriptions/listen`](#subscriptionslisten-2026-07-28).

```cpp
// Send to a specific session ("notifications/" is added to the name)
auto notif = mcp::request::create_notification("resources/updated", {{"uri", "app://status"}});
srv.send_request(session_id, notif);

// Broadcast to all initialized sessions
srv.broadcast_notification(notif);

// Get connected sessions
auto sessions = srv.get_active_sessions();
```

## Client Usage

Both clients speak the revisions up to 2025-11-25, not 2026-07-28.

### SSE Client

This client uses the deprecated HTTP+SSE transport. A cpp-mcp server serves it only with `conf.enable_legacy_sse_transport = true`.

```cpp
mcp::sse_client client("http://localhost:8080");
client.initialize("My Client", "1.0.0");

// Call a tool
mcp::json result = client.call_tool("echo", {{"text", "hello"}});

// List and read resources
mcp::json resources = client.list_resources();
mcp::json content = client.read_resource("app://status");

// Ping
bool alive = client.ping();
```

`initialize()` may be called again, after a success or a failure: it closes the current connection, which makes calls still waiting on it throw, and opens a new one. `set_auth_token()` and `set_header()` apply to the event stream and to every POST. A change, like one made with `set_timeout()`, takes effect from the next request or connection. Requests and notifications from the server are ignored.

### Stdio Client

```cpp
mcp::stdio_client client("npx -y @modelcontextprotocol/server-filesystem /path/to/dir");
client.initialize("My Client", "1.0.0");

mcp::json resources = client.list_resources();
mcp::json result = client.call_tool("read_file", {{"path", "README.md"}});
```

When the server process exits, waiting calls and later ones throw `mcp::mcp_exception` at once, and `is_running()` returns false; `initialize()` starts it again. Several threads may send requests at the same time. The client never changes the host's SIGPIPE handling. Destroying it makes the calls in flight throw, then stops the process. Requests from the server are ignored.

## TLS / HTTPS

### Creating test certificates

```bash
openssl genrsa -out ca.key.pem 2048
openssl req -x509 -new -nodes -key ca.key.pem -sha256 -days 365 -out ca.cert.pem -subj "/CN=Test CA"
openssl genrsa -out server.key.pem 2048
openssl req -new -key server.key.pem -out server.csr.pem -subj "/CN=localhost"
openssl x509 -req -in server.csr.pem -CA ca.cert.pem -CAkey ca.key.pem -CAcreateserial -out server.cert.pem -days 365 -sha256
```

TLS needs a build with `-DMCP_SSL=ON`.

### HTTPS server

```cpp
mcp::server::configuration conf;
conf.host = "localhost";
conf.port = 8443;
conf.ssl.server_cert_path = "./server.cert.pem";
conf.ssl.server_private_key_path = "./server.key.pem";
```

### HTTPS client

```cpp
mcp::sse_client client("https://localhost:8443", "/sse", true, "./ca.cert.pem");
```

## Testing

The test suite covers JSON-RPC message format, Streamable HTTP transport, tools, resources, resource templates, prompts, logging, session management, CORS, and more:

```bash
cmake -B build -DMCP_BUILD_TESTS=ON
cmake --build build
cd build && ctest --verbose
```

CI (GitHub Actions, Ubuntu and macOS) runs the tests on pushes and pull requests to `main` and `dev`.

## Adopters

- [humanus.cpp](https://github.com/WHU-MYTH-Lab/humanus.cpp): Lightweight C++ LLM agent framework

## License

MIT License. See the LICENSE file for details.
