/**
 * @file mcp_test.cpp
 * @brief Tests for MCP 2025-03-26 spec compliance
 *
 * Tests cover: JSON-RPC message format, server lifecycle, Streamable HTTP
 * transport, legacy SSE transport, tools, resources, resource templates,
 * session management, and CORS headers.
 */

#include <gtest/gtest.h>
#include <filesystem>
#include <random>
#include <fstream>
#include <functional>
#include <future>
#include <stdexcept>
#include <vector>
#ifndef _WIN32
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#endif
#include "mcp_message.h"
#include "mcp_server.h"
#include "mcp_tool.h"
#include "mcp_sse_client.h"
#include "httplib.h"

using namespace mcp;
using json = nlohmann::ordered_json;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

static int next_port() {
    static int port = 9100;
    return port++;
}

// POST a JSON-RPC request to the Streamable HTTP endpoint and return the
// parsed JSON response body.
static json mcp_post_text(httplib::Client& cli, const std::string& path,
                          const std::string& body, const std::string& session_id = "",
                          const httplib::Headers& extra_headers = {}) {
    httplib::Headers headers;
    headers.emplace("Content-Type", "application/json");
    headers.emplace("Accept", "application/json, text/event-stream");
    if (!session_id.empty()) {
        headers.emplace("Mcp-Session-Id", session_id);
    }
    for (const auto& header : extra_headers) {
        headers.emplace(header.first, header.second);
    }
    auto res = cli.Post(path, headers, body, "application/json");
    if (!res) return json{{"_http_error", true}};
    json out;
    out["_status"] = res->status;
    out["_content_type"] = res->get_header_value("Content-Type");
    if (!res->body.empty()) {
        try {
            out["_body"] = json::parse(res->body);
        } catch (...) {
            out["_body_raw"] = res->body;
        }
    }
    // Capture Mcp-Session-Id header if present
    if (res->has_header("Mcp-Session-Id")) {
        out["_session_id"] = res->get_header_value("Mcp-Session-Id");
    }
    return out;
}

static json mcp_post(httplib::Client& cli, const std::string& path,
                     const json& body, const std::string& session_id = "",
                     const httplib::Headers& extra_headers = {}) {
    return mcp_post_text(cli, path, body.dump(), session_id, extra_headers);
}

// The final JSON-RPC response of a streamed POST reply: the last "data:"
// frame of the finished SSE body (the stream ends with the response). Works
// on the mcp_post result, whose _body_raw holds the unparseable SSE bytes.
// Returns a null json when the body carries no parseable frame.
static json sse_final_frame(const json& post_result) {
    const auto raw = post_result.value("_body_raw", std::string());
    json last;
    size_t pos = 0;
    while (pos < raw.size()) {
        const size_t nl = raw.find('\n', pos);
        const std::string line =
            raw.substr(pos, nl == std::string::npos ? std::string::npos : nl - pos);
        if (line.rfind("data: ", 0) == 0) {
            try {
                last = json::parse(line.substr(6));
            } catch (const json::exception&) {
                // A chunk-framing artifact or partial line: not a payload.
            }
        }
        if (nl == std::string::npos) break;
        pos = nl + 1;
    }
    return last;
}

// An array nested `depth` levels deep, as JSON text.
static std::string nested_array(size_t depth) {
    return std::string(depth, '[') + std::string(depth, ']');
}

// Initialize via Streamable HTTP and return {session_id, response_json}
static std::pair<std::string, json> mcp_initialize(httplib::Client& cli,
                                                    const std::string& path = "/mcp",
                                                    const httplib::Headers& extra_headers = {}) {
    json init_req = {
        {"jsonrpc", "2.0"},
        {"id", 1},
        {"method", "initialize"},
        {"params", {
            {"protocolVersion", MCP_VERSION},
            {"clientInfo", {{"name", "TestClient"}, {"version", "1.0.0"}}},
            {"capabilities", json::object()}
        }}
    };
    auto res = mcp_post(cli, path, init_req, "", extra_headers);
    std::string sid = res.value("_session_id", "");
    json body = res.value("_body", json::object());

    // Send initialized notification
    if (!sid.empty()) {
        json notif = {
            {"jsonrpc", "2.0"},
            {"method", "notifications/initialized"}
        };
        mcp_post(cli, path, notif, sid, extra_headers);
    }
    return {sid, body};
}

// ===========================================================================
// Message Format Tests (pure unit tests, no server needed)
// ===========================================================================

TEST(MessageFormat, RequestRoundTrip) {
    auto req = request::create("test/method", {{"key", "value"}});
    json j = req.to_json();

    EXPECT_EQ(j["jsonrpc"], "2.0");
    EXPECT_TRUE(j.contains("id"));
    EXPECT_EQ(j["method"], "test/method");
    EXPECT_EQ(j["params"]["key"], "value");
}

TEST(MessageFormat, NotificationOmitsId) {
    auto notif = request::create_notification("initialized");
    json j = notif.to_json();

    EXPECT_FALSE(j.contains("id"));
    EXPECT_TRUE(notif.is_notification());
    EXPECT_EQ(j["method"], "notifications/initialized");
}

TEST(MessageFormat, SuccessResponse) {
    auto res = response::create_success(42, {{"ok", true}});
    json j = res.to_json();

    EXPECT_EQ(j["id"], 42);
    EXPECT_TRUE(j.contains("result"));
    EXPECT_FALSE(j.contains("error"));
}

TEST(MessageFormat, ErrorResponse) {
    auto res = response::create_error(1, error_code::invalid_params,
                                       "bad params", {{"field", "x"}});
    json j = res.to_json();

    EXPECT_EQ(j["error"]["code"], static_cast<int>(error_code::invalid_params));
    EXPECT_EQ(j["error"]["message"], "bad params");
    EXPECT_EQ(j["error"]["data"]["field"], "x");
    EXPECT_FALSE(j.contains("result"));
}

// Spec: notifications MUST NOT include id — from_json must handle absent id
TEST(MessageFormat, FromJsonNotificationWithoutId) {
    json j = {{"jsonrpc", "2.0"}, {"method", "notifications/progress"},
              {"params", {{"token", "abc"}}}};
    auto req = request::from_json(j);
    EXPECT_TRUE(req.is_notification());
    EXPECT_EQ(req.method, "notifications/progress");
}

// from_json with null id should also produce a notification
TEST(MessageFormat, FromJsonNotificationWithNullId) {
    json j = {{"jsonrpc", "2.0"}, {"id", nullptr}, {"method", "notifications/test"}};
    auto req = request::from_json(j);
    EXPECT_TRUE(req.is_notification());
}

// from_json with minimal JSON (missing optional fields)
TEST(MessageFormat, FromJsonMinimal) {
    json j = {{"method", "ping"}};
    auto req = request::from_json(j);
    EXPECT_EQ(req.method, "ping");
    EXPECT_EQ(req.jsonrpc, "2.0");
    EXPECT_TRUE(req.params.empty());
}

// response::from_json with only result (no error key)
TEST(MessageFormat, ResponseFromJsonNoError) {
    json j = {{"jsonrpc", "2.0"}, {"id", 1}, {"result", {{"ok", true}}}};
    auto res = response::from_json(j);
    EXPECT_FALSE(res.is_error());
    EXPECT_EQ(res.result["ok"], true);
}

// response::from_json with only error (no result key)
TEST(MessageFormat, ResponseFromJsonNoResult) {
    json j = {{"jsonrpc", "2.0"}, {"id", 1},
              {"error", {{"code", -32600}, {"message", "Invalid Request"}}}};
    auto res = response::from_json(j);
    EXPECT_TRUE(res.is_error());
    EXPECT_TRUE(res.result.empty());
}

// ===========================================================================
// Tool Builder Tests
// ===========================================================================

TEST(ProtocolVersion, ConstantsExposed) {
    EXPECT_STREQ(mcp::LATEST_MCP_VERSION, "2025-11-25");
    EXPECT_TRUE(mcp::is_supported_version("2025-11-25"));
    EXPECT_TRUE(mcp::is_supported_version("2025-06-18"));
    EXPECT_TRUE(mcp::is_supported_version("2025-03-26"));
    EXPECT_FALSE(mcp::is_supported_version("2024-11-05"));
    EXPECT_FALSE(mcp::is_supported_version(""));
}

TEST(ToolBuilder, BasicTool) {
    auto t = tool_builder("echo")
        .with_description("Echoes input back")
        .with_string_param("text", "Text to echo")
        .build();

    EXPECT_EQ(t.name, "echo");
    EXPECT_EQ(t.description, "Echoes input back");
    json schema = t.parameters_schema;
    EXPECT_EQ(schema["type"], "object");
    EXPECT_TRUE(schema["properties"].contains("text"));
    EXPECT_EQ(schema["required"][0], "text");
}

TEST(ToolBuilder, OptionalParam) {
    auto t = tool_builder("search")
        .with_description("Search")
        .with_string_param("query", "Search query", true)
        .with_number_param("limit", "Max results", false)
        .build();

    json required = t.parameters_schema["required"];
    EXPECT_EQ(required.size(), 1);
    EXPECT_EQ(required[0], "query");
}

TEST(ThreadPool, ZeroThreadsFallsBackToOneWorker) {
    thread_pool pool(0);
    auto result = pool.enqueue([] { return 42; });
    ASSERT_EQ(result.wait_for(std::chrono::seconds(1)), std::future_status::ready);
    EXPECT_EQ(result.get(), 42);
}

// server::stop() frees session state once wait_idle() returns, so a task's
// captures must already be destroyed by then.
TEST(ThreadPool, WaitIdleWaitsForTaskCapturesToBeDestroyed) {
    thread_pool pool(1);
    std::atomic<bool> destroyed{false};
    std::promise<void> release;
    auto released = release.get_future().share();
    std::shared_ptr<int> capture(new int(0), [&destroyed](int* p) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        delete p;
        destroyed = true;
    });
    pool.enqueue([capture, released] { released.wait(); });
    capture.reset(); // The worker now owns the last reference.
    release.set_value();
    pool.wait_idle();
    EXPECT_TRUE(destroyed);
}

// ===========================================================================
// Server fixture — starts a server with Streamable HTTP on a unique port
// ===========================================================================

class ServerTest : public ::testing::Test {
protected:
    void SetUp() override {
        port_ = next_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port_;
        conf.name = "TestServer";
        conf.version = "1.0.0";
        // The legacy transport is off by default; this fixture's tests
        // (SseEndpointReturnsEventStream, RejectLegacyUnknownSession, ...)
        // exercise it, and SessionLimitEnforced needs a known small limit.
        conf.enable_legacy_sse_transport = true;
        conf.max_sessions = 10;

        srv_ = std::make_unique<server>(conf);

        json caps = {
            {"tools", {{"listChanged", true}}},
            {"resources", {{"subscribe", true}}}
        };
        srv_->set_capabilities(caps);

        // Register a simple echo tool
        auto echo = tool_builder("echo")
            .with_description("Echo")
            .with_string_param("text", "text")
            .build();
        srv_->register_tool(echo, [](const json& args, const std::string&) -> json {
            return json::array({{{"type", "text"}, {"text", args.value("text", "")}}});
        });

        // Register a resource
        auto res = std::make_shared<text_resource>("test://hello", "hello",
                                                    "text/plain", "A test resource");
        res->set_text("Hello, world!");
        srv_->register_resource("test://hello", res);

        // Register a resource template
        srv_->register_resource_template(
            "test://items/{id}", "item", "application/json", "Item by ID",
            [](const std::string& uri, const std::map<std::string, std::string>& params,
               const std::string&) -> json {
                return {{"uri", uri}, {"mimeType", "application/json"},
                        {"text", "{\"id\":\"" + params.at("id") + "\"}"}};
            });

        // Register a prompt
        prompt greet_prompt;
        greet_prompt.name = "greet";
        greet_prompt.description = "Generate a greeting";
        greet_prompt.arguments = {{"name", "Name to greet", true}};
        srv_->register_prompt(greet_prompt, [](const json& args, const std::string&) -> json {
            std::string name = args.value("name", "world");
            return {
                {"description", "A greeting"},
                {"messages", json::array({
                    {{"role", "user"}, {"content", {{"type", "text"}, {"text", "Say hello to " + name}}}}
                })}
            };
        });

        srv_->start(false);
        // Give the server a moment to bind
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        cli_ = std::make_unique<httplib::Client>("127.0.0.1", port_);
        cli_->set_connection_timeout(2);
        cli_->set_read_timeout(5);
    }

    void TearDown() override {
        cli_.reset();
        if (srv_) srv_->stop();
        srv_.reset();
    }

    int port_;
    std::unique_ptr<server> srv_;
    std::unique_ptr<httplib::Client> cli_;
};

// ===========================================================================
// Streamable HTTP Transport Tests
// ===========================================================================

TEST_F(ServerTest, InitializeReturnsSessionId) {
    auto [sid, body] = mcp_initialize(*cli_);
    EXPECT_FALSE(sid.empty());
    EXPECT_EQ(body["result"]["protocolVersion"], MCP_VERSION);
    EXPECT_EQ(body["result"]["serverInfo"]["name"], "TestServer");
}

TEST_F(ServerTest, InitializeUnsupportedVersionFallsBackToLatest) {
    json req = {
        {"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
        {"params", {
            {"protocolVersion", "1999-01-01"},
            {"clientInfo", {{"name", "OldClient"}, {"version", "0.1"}}},
            {"capabilities", json::object()}
        }}
    };
    auto res = mcp_post(*cli_, "/mcp", req);
    // Unknown version → server falls back to its latest supported.
    EXPECT_EQ(res["_body"]["result"]["protocolVersion"], LATEST_MCP_VERSION);
}

TEST_F(ServerTest, InitializeNegotiatesClientRequestedVersion) {
    // 2025-06-18 is in our supported set; server should echo it back.
    json req = {
        {"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
        {"params", {
            {"protocolVersion", "2025-06-18"},
            {"clientInfo", {{"name", "Mid"}, {"version", "1.0"}}},
            {"capabilities", json::object()}
        }}
    };
    auto res = mcp_post(*cli_, "/mcp", req);
    EXPECT_EQ(res["_body"]["result"]["protocolVersion"], "2025-06-18");
}

TEST_F(ServerTest, InitializeStoresNegotiatedVersionPerSession) {
    json req = {
        {"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
        {"params", {
            {"protocolVersion", "2025-03-26"},
            {"clientInfo", {{"name", "Old"}, {"version", "1.0"}}},
            {"capabilities", json::object()}
        }}
    };
    auto res = mcp_post(*cli_, "/mcp", req);
    std::string sid = res.value("_session_id", "");
    ASSERT_FALSE(sid.empty());
    EXPECT_EQ(srv_->session_protocol_version(sid), "2025-03-26");
}

TEST_F(ServerTest, PingAfterInitialize) {
    auto [sid, _] = mcp_initialize(*cli_);
    json ping = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "ping"}};
    auto res = mcp_post(*cli_, "/mcp", ping, sid);
    EXPECT_EQ(res["_status"], 200);
    EXPECT_EQ(res["_body"]["result"], json::object());
}

TEST_F(ServerTest, RejectMissingSessionId) {
    // Non-initialize request without Mcp-Session-Id should get 400
    json req = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "ping"}};
    auto res = mcp_post(*cli_, "/mcp", req);
    EXPECT_EQ(res["_status"], 400);
    // Session errors come back as JSON-RPC error bodies.
    EXPECT_EQ(res["_body"]["jsonrpc"], "2.0");
    EXPECT_EQ(res["_body"]["error"]["code"], static_cast<int>(error_code::invalid_request));
    EXPECT_EQ(res["_body"]["id"], 1);
}

TEST_F(ServerTest, RejectInvalidSessionId) {
    json req = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "ping"}};
    auto res = mcp_post(*cli_, "/mcp", req, "nonexistent-session");
    EXPECT_EQ(res["_status"], 404);
    EXPECT_EQ(res["_body"]["jsonrpc"], "2.0");
    EXPECT_EQ(res["_body"]["error"]["code"], static_cast<int>(error_code::invalid_request));
    EXPECT_EQ(res["_body"]["id"], 1);
}

TEST_F(ServerTest, RejectReInitialize) {
    auto [sid, _] = mcp_initialize(*cli_);
    // Try to initialize again on the same session
    json init_req = {
        {"jsonrpc", "2.0"}, {"id", 99}, {"method", "initialize"},
        {"params", {
            {"protocolVersion", MCP_VERSION},
            {"clientInfo", {{"name", "Dup"}, {"version", "1.0"}}},
            {"capabilities", json::object()}
        }}
    };
    auto res = mcp_post(*cli_, "/mcp", init_req, sid);
    EXPECT_EQ(res["_status"], 400);
    EXPECT_EQ(res["_body"]["jsonrpc"], "2.0");
    EXPECT_EQ(res["_body"]["error"]["code"], static_cast<int>(error_code::invalid_request));
    EXPECT_EQ(res["_body"]["id"], 99);
}

// MCP requires request ids to be strings or integers, and a notification has
// no id member at all; an explicit null id is an invalid request.
TEST_F(ServerTest, RejectNullRequestId) {
    auto [sid, _] = mcp_initialize(*cli_);
    ASSERT_FALSE(sid.empty());
    std::atomic<int> calls{0};
    srv_->register_method("review/probe", [&calls](const json &, const std::string &) -> json {
        ++calls;
        return json::object();
    });
    json req = {{"jsonrpc", "2.0"}, {"id", nullptr}, {"method", "review/probe"}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    EXPECT_EQ(res["_status"], 400);
    EXPECT_EQ(res["_body"]["jsonrpc"], "2.0");
    EXPECT_EQ(res["_body"]["error"]["code"], static_cast<int>(error_code::invalid_request));
    EXPECT_TRUE(res["_body"].contains("id"));
    EXPECT_TRUE(res["_body"]["id"].is_null());
    EXPECT_EQ(0, calls.load());

    // A message without an id member is still a notification.
    json notif = {{"jsonrpc", "2.0"}, {"method", "review/probe"}};
    auto res2 = mcp_post(*cli_, "/mcp", notif, sid);
    EXPECT_EQ(res2["_status"], 202);
    EXPECT_EQ(0, calls.load());
}

TEST_F(ServerTest, RejectGetMissingSessionId) {
    auto res = cli_->Get("/mcp", httplib::Headers{{"Accept", "text/event-stream"}});
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 400);
    auto body = json::parse(res->body);
    EXPECT_EQ(body["jsonrpc"], "2.0");
    EXPECT_EQ(body["error"]["code"], static_cast<int>(error_code::invalid_request));
    EXPECT_TRUE(body["id"].is_null());
}

TEST_F(ServerTest, RejectGetInvalidSessionId) {
    auto res = cli_->Get("/mcp", httplib::Headers{{"Mcp-Session-Id", "nonexistent-session"},
                                  {"Accept", "text/event-stream"}});
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 404);
    auto body = json::parse(res->body);
    EXPECT_EQ(body["jsonrpc"], "2.0");
    EXPECT_EQ(body["error"]["code"], static_cast<int>(error_code::invalid_request));
    EXPECT_TRUE(body["id"].is_null());
}

TEST_F(ServerTest, RejectGetUninitializedSession) {
    json init_req = {
        {"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
        {"params", {
            {"protocolVersion", MCP_VERSION},
            {"clientInfo", {{"name", "TestClient"}, {"version", "1.0.0"}}},
            {"capabilities", json::object()}
        }}
    };
    auto init = cli_->Post("/mcp", init_req.dump(), "application/json");
    ASSERT_TRUE(init);
    auto sid = init->get_header_value("Mcp-Session-Id");
    ASSERT_FALSE(sid.empty());
    // No notifications/initialized: the session exists but is not initialized.
    auto res = cli_->Get("/mcp", httplib::Headers{{"Mcp-Session-Id", sid},
                                  {"Accept", "text/event-stream"}});
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 400);
    auto body = json::parse(res->body);
    EXPECT_EQ(body["jsonrpc"], "2.0");
    EXPECT_EQ(body["error"]["code"], static_cast<int>(error_code::invalid_request));
    EXPECT_TRUE(body["id"].is_null());
}

TEST_F(ServerTest, RejectDeleteMissingSessionId) {
    auto res = cli_->Delete("/mcp");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 400);
    ASSERT_FALSE(res->body.empty()) << "session errors need a JSON-RPC body";
    auto body = json::parse(res->body);
    EXPECT_EQ(body["jsonrpc"], "2.0");
    EXPECT_EQ(body["error"]["code"], static_cast<int>(error_code::invalid_request));
    EXPECT_TRUE(body["id"].is_null());
}

TEST_F(ServerTest, RejectDeleteInvalidSessionId) {
    auto res = cli_->Delete("/mcp", httplib::Headers{{"Mcp-Session-Id", "nonexistent-session"}});
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 404);
    ASSERT_FALSE(res->body.empty()) << "session errors need a JSON-RPC body";
    auto body = json::parse(res->body);
    EXPECT_EQ(body["jsonrpc"], "2.0");
    EXPECT_EQ(body["error"]["code"], static_cast<int>(error_code::invalid_request));
    EXPECT_TRUE(body["id"].is_null());
}

TEST_F(ServerTest, RejectLegacyUnknownSession) {
    json req = {{"jsonrpc", "2.0"}, {"id", 5}, {"method", "tools/list"}};
    auto res = cli_->Post("/message?session_id=nonexistent", req.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 404);
    auto body = json::parse(res->body);
    EXPECT_EQ(body["jsonrpc"], "2.0");
    EXPECT_EQ(body["error"]["code"], static_cast<int>(error_code::invalid_request));
    EXPECT_EQ(body["id"], 5);
}

TEST_F(ServerTest, DeleteSession) {
    auto [sid, _] = mcp_initialize(*cli_);
    ASSERT_FALSE(sid.empty());

    httplib::Headers headers;
    headers.emplace("Mcp-Session-Id", sid);
    auto res = cli_->Delete("/mcp", headers);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);

    // Subsequent request should fail with 404
    json req = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "ping"}};
    auto res2 = mcp_post(*cli_, "/mcp", req, sid);
    EXPECT_EQ(res2["_status"], 404);
}

TEST_F(ServerTest, NotificationReturns202) {
    auto [sid, _] = mcp_initialize(*cli_);
    json notif = {{"jsonrpc", "2.0"}, {"method", "notifications/test"}};
    auto res = mcp_post(*cli_, "/mcp", notif, sid);
    EXPECT_EQ(res["_status"], 202);
}

// MCP-Protocol-Version header (spec 2025-06-18). Server must emit it on
// every response and validate it on post-init Streamable HTTP requests.
TEST_F(ServerTest, InitializeResponseSendsProtocolVersionHeader) {
    json init_req = {
        {"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
        {"params", {
            {"protocolVersion", "2025-03-26"},
            {"clientInfo", {{"name", "T"}, {"version", "1"}}},
            {"capabilities", json::object()}
        }}
    };
    httplib::Headers h = {
        {"Content-Type", "application/json"},
        {"Accept", "application/json, text/event-stream"}
    };
    auto res = cli_->Post("/mcp", h, init_req.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
    EXPECT_EQ(res->get_header_value_count("MCP-Protocol-Version"), 1u);
    EXPECT_EQ(res->get_header_value("MCP-Protocol-Version"), "2025-03-26");
}

TEST_F(ServerTest, RejectsMismatchedProtocolVersionHeader) {
    auto [sid, _] = mcp_initialize(*cli_);  // negotiates LATEST_MCP_VERSION
    httplib::Headers h = {
        {"Content-Type", "application/json"},
        {"Accept", "application/json, text/event-stream"},
        {"Mcp-Session-Id", sid},
        {"MCP-Protocol-Version", "2025-03-26"}  // mismatch
    };
    json ping = {{"jsonrpc", "2.0"}, {"id", 99}, {"method", "ping"}};
    auto res = cli_->Post("/mcp", h, ping.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 400);
}

TEST_F(ServerTest, RejectsUnknownProtocolVersionHeader) {
    auto [sid, _] = mcp_initialize(*cli_);
    httplib::Headers h = {
        {"Content-Type", "application/json"},
        {"Accept", "application/json, text/event-stream"},
        {"Mcp-Session-Id", sid},
        {"MCP-Protocol-Version", "1999-01-01"}
    };
    json ping = {{"jsonrpc", "2.0"}, {"id", 99}, {"method", "ping"}};
    auto res = cli_->Post("/mcp", h, ping.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 400);
}

TEST_F(ServerTest, AcceptsMissingProtocolVersionHeader) {
    // Spec compat: missing header implies 2025-03-26. We allow it through.
    auto [sid, _] = mcp_initialize(*cli_);
    json ping = {{"jsonrpc", "2.0"}, {"id", 99}, {"method", "ping"}};
    auto res = mcp_post(*cli_, "/mcp", ping, sid);  // helper omits the header
    EXPECT_EQ(res["_status"], 200);
}

// Opens an SSE stream and returns its status and every Content-Type value, then cancels:
// the stream never ends on its own.
static std::pair<int, std::vector<std::string>> sse_content_types(
    httplib::Client& cli, const std::string& path, const httplib::Headers& headers = {}) {
    int status = 0;
    std::vector<std::string> types;
    cli.Get(path, headers,
            [&](const httplib::Response& r) {
                status = r.status;
                auto range = r.headers.equal_range("Content-Type");
                for (auto it = range.first; it != range.second; ++it) {
                    types.push_back(it->second);
                }
                return false;
            },
            [](const char*, size_t) { return false; });
    return {status, types};
}

// A repeated Content-Type reads as "text/event-stream, text/event-stream", which strict
// clients (the MCP Python SDK 2.x) refuse.
TEST_F(ServerTest, LegacySseStreamSendsOneContentType) {
    auto [status, types] = sse_content_types(*cli_, "/sse");
    EXPECT_EQ(status, 200);
    EXPECT_EQ(types, std::vector<std::string>{"text/event-stream"});
}

TEST_F(ServerTest, StreamableHttpGetStreamSendsOneContentType) {
    auto [sid, _] = mcp_initialize(*cli_);
    ASSERT_FALSE(sid.empty());
    auto [status, types] = sse_content_types(
        *cli_, "/mcp", {{"Mcp-Session-Id", sid}, {"Accept", "text/event-stream"}});
    EXPECT_EQ(status, 200);
    EXPECT_EQ(types, std::vector<std::string>{"text/event-stream"});
}

// Origin allowlist with HTTP 403 (spec 2025-11-25).
namespace {
struct OriginServer {
    std::unique_ptr<server> srv;
    std::unique_ptr<httplib::Client> cli;
    int port;

    explicit OriginServer(std::vector<std::string> allowlist) {
        port = next_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port;
        conf.allowed_origins = std::move(allowlist);
        srv = std::make_unique<server>(conf);
        srv->start(false);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        cli = std::make_unique<httplib::Client>("127.0.0.1", port);
        cli->set_connection_timeout(2);
        cli->set_read_timeout(5);
    }
    ~OriginServer() {
        cli.reset();
        if (srv) srv->stop();
    }
};

httplib::Result post_init_with_origin(httplib::Client& c, const std::string& origin) {
    json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                 {"params", {{"protocolVersion", LATEST_MCP_VERSION},
                             {"clientInfo", {{"name", "t"}, {"version", "0"}}},
                             {"capabilities", json::object()}}}};
    httplib::Headers h = {
        {"Content-Type", "application/json"},
        {"Accept", "application/json, text/event-stream"},
        {"Origin", origin}
    };
    return c.Post("/mcp", h, init.dump(), "application/json");
}
}  // namespace

TEST(OriginAllowlist, RejectsDisallowedOrigin) {
    OriginServer s({"http://localhost:3000"});
    auto resp = post_init_with_origin(*s.cli, "http://evil.example.com");
    ASSERT_TRUE(resp);
    EXPECT_EQ(resp->status, 403);
}

TEST(OriginAllowlist, AllowsListedOrigin) {
    OriginServer s({"http://localhost:3000"});
    auto resp = post_init_with_origin(*s.cli, "http://localhost:3000");
    ASSERT_TRUE(resp);
    EXPECT_EQ(resp->status, 200);
    EXPECT_EQ(resp->get_header_value("Access-Control-Allow-Origin"),
              "http://localhost:3000");
    EXPECT_EQ(resp->get_header_value("Vary"), "Origin");
}

TEST(OriginAllowlist, MissingOriginIsAllowed) {
    OriginServer s({"http://localhost:3000"});
    json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                 {"params", {{"protocolVersion", LATEST_MCP_VERSION},
                             {"clientInfo", {{"name", "t"}, {"version", "0"}}},
                             {"capabilities", json::object()}}}};
    httplib::Headers h = {
        {"Content-Type", "application/json"},
        {"Accept", "application/json, text/event-stream"}
    };
    auto resp = s.cli->Post("/mcp", h, init.dump(), "application/json");
    ASSERT_TRUE(resp);
    EXPECT_EQ(resp->status, 200);
}

TEST(OriginAllowlist, RejectsDisallowedPreflightOrigin) {
    OriginServer s({"http://localhost:3000"});
    httplib::Headers h = {
        {"Origin", "http://evil.example.com"},
        {"Access-Control-Request-Method", "POST"},
        {"Access-Control-Request-Headers", "Authorization, Content-Type"}
    };
    auto resp = s.cli->Options("/mcp", h);
    ASSERT_TRUE(resp);
    EXPECT_EQ(resp->status, 403);
    EXPECT_FALSE(resp->has_header("Access-Control-Allow-Origin"));
}

TEST(OriginAllowlist, AllowsListedPreflightOrigin) {
    OriginServer s({"http://localhost:3000"});
    httplib::Headers h = {
        {"Origin", "http://localhost:3000"},
        {"Access-Control-Request-Method", "POST"},
        {"Access-Control-Request-Headers", "Authorization, Content-Type"}
    };
    auto resp = s.cli->Options("/mcp", h);
    ASSERT_TRUE(resp);
    EXPECT_EQ(resp->status, 204);
    EXPECT_EQ(resp->get_header_value("Access-Control-Allow-Origin"),
              "http://localhost:3000");
    EXPECT_NE(resp->get_header_value("Access-Control-Allow-Headers").find("Authorization"),
              std::string::npos);
}

// ===========================================================================
// Secure HTTP Defaults (Origin/Host gate)
// ===========================================================================

namespace {

// A server for the gate tests on a fresh loopback port. `tweak` adjusts the
// default configuration (host "127.0.0.1") before the server starts; tests
// that need different settings change the fields they care about.
struct GateServer {
    std::unique_ptr<server> srv;
    std::unique_ptr<httplib::Client> cli;
    int port;

    explicit GateServer(const std::function<void(server::configuration&)>& tweak = {}) {
        port = next_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port;
        if (tweak) {
            tweak(conf);
        }
        srv = std::make_unique<server>(conf);
        srv->start(false);
        // Give the server a moment to bind
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        cli = std::make_unique<httplib::Client>("127.0.0.1", port);
        cli->set_connection_timeout(2);
        cli->set_read_timeout(5);
    }
    ~GateServer() {
        cli.reset();
        if (srv) srv->stop();
    }
};

// An initialize request body for POST /mcp.
std::string gate_init_body() {
    json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                 {"params", {{"protocolVersion", LATEST_MCP_VERSION},
                             {"clientInfo", {{"name", "t"}, {"version", "0"}}},
                             {"capabilities", json::object()}}}};
    return init.dump();
}

// POST an initialize request with the headers every well-behaved client
// sends, plus `extra` (Origin, Host, ...).
httplib::Result gate_post_init(httplib::Client& c, const httplib::Headers& extra = {}) {
    httplib::Headers h = {
        {"Content-Type", "application/json"},
        {"Accept", "application/json, text/event-stream"}
    };
    for (const auto& header : extra) {
        h.emplace(header.first, header.second);
    }
    return c.Post("/mcp", h, gate_init_body(), "application/json");
}

}  // namespace

TEST(SecureDefaults, RejectsForeignOriginOnLoopbackByDefault) {
    GateServer s;  // default configuration: empty allowlist, loopback bind

    // A cross-site page must not be able to drive the server, even on
    // loopback: this is the DNS-rebinding / drive-by POST case.
    auto bad = gate_post_init(*s.cli, {{"Origin", "https://evil.example"}});
    ASSERT_TRUE(bad);
    EXPECT_EQ(bad->status, 403);
    EXPECT_FALSE(bad->has_header("Access-Control-Allow-Origin"));
    json body;
    ASSERT_NO_THROW(body = json::parse(bad->body));
    EXPECT_EQ(body["jsonrpc"], "2.0");
    EXPECT_TRUE(body["id"].is_null());
    EXPECT_EQ(body["error"]["code"], -32600);
    EXPECT_EQ(body["error"]["message"], "Forbidden origin");

    // A loopback Origin is a local development page, not an attacker.
    auto good = gate_post_init(*s.cli, {{"Origin", "http://localhost:5173"}});
    ASSERT_TRUE(good);
    EXPECT_EQ(good->status, 200);
    EXPECT_TRUE(good->has_header("Mcp-Session-Id"));
}

TEST(SecureDefaults, RejectsAllOriginsWhenNotBoundToLoopback) {
    // Bound to 0.0.0.0 with an empty allowlist: the server cannot know its
    // public names, so it refuses every Origin instead of guessing.
    GateServer s([](server::configuration& conf) { conf.host = "0.0.0.0"; });
    ASSERT_TRUE(s.srv->is_running()) << "0.0.0.0 bind failed in this environment";

    auto foreign = gate_post_init(*s.cli, {{"Origin", "http://localhost:5173"}});
    ASSERT_TRUE(foreign);
    EXPECT_EQ(foreign->status, 403);

    // Non-browser clients send no Origin and keep working.
    auto no_origin = gate_post_init(*s.cli);
    ASSERT_TRUE(no_origin);
    EXPECT_EQ(no_origin->status, 200);
}

TEST(SecureDefaults, WildcardAllowsAnyOriginAndSendsStarCors) {
    // "*" is the explicit opt-in to the old permissive behaviour.
    GateServer s([](server::configuration& conf) { conf.allowed_origins = {"*"}; });

    auto resp = gate_post_init(*s.cli, {{"Origin", "http://anywhere.example.com"}});
    ASSERT_TRUE(resp);
    EXPECT_EQ(resp->status, 200);
    EXPECT_EQ(resp->get_header_value("Access-Control-Allow-Origin"), "*");
}

TEST(SecureDefaults, CorsHeadersOnlyWithAllowedOrigin) {
    GateServer s;

    // An allowed Origin is reflected, with Vary so caches keep them apart.
    auto with_origin = gate_post_init(*s.cli, {{"Origin", "http://localhost:5173"}});
    ASSERT_TRUE(with_origin);
    EXPECT_EQ(with_origin->status, 200);
    EXPECT_EQ(with_origin->get_header_value("Access-Control-Allow-Origin"),
              "http://localhost:5173");
    EXPECT_EQ(with_origin->get_header_value("Vary"), "Origin");
    EXPECT_NE(with_origin->get_header_value("Access-Control-Allow-Methods").find("POST"),
              std::string::npos);

    // No Origin header means no browser involved: no CORS headers at all.
    auto no_origin = gate_post_init(*s.cli);
    ASSERT_TRUE(no_origin);
    EXPECT_EQ(no_origin->status, 200);
    EXPECT_FALSE(no_origin->has_header("Access-Control-Allow-Origin"));
    EXPECT_FALSE(no_origin->has_header("Access-Control-Allow-Methods"));
    EXPECT_FALSE(no_origin->has_header("Access-Control-Allow-Headers"));
    EXPECT_FALSE(no_origin->has_header("Access-Control-Expose-Headers"));
    EXPECT_FALSE(no_origin->has_header("Vary"));
}

TEST(SecureDefaults, RefusesNullOriginUnlessListed) {
    // The literal "null" Origin (sandboxed pages, file:// documents) is not
    // a loopback Origin and is refused by default.
    GateServer s;
    auto refused = gate_post_init(*s.cli, {{"Origin", "null"}});
    ASSERT_TRUE(refused);
    EXPECT_EQ(refused->status, 403);

    // Listing it explicitly allows it, like any other exact entry.
    GateServer listed([](server::configuration& conf) { conf.allowed_origins = {"null"}; });
    auto ok = gate_post_init(*listed.cli, {{"Origin", "null"}});
    ASSERT_TRUE(ok);
    EXPECT_EQ(ok->status, 200);
}

TEST(SecureDefaults, RejectsBadHostOnEveryMethod) {
    GateServer s;
    const std::string bad_host = "evil.example:" + std::to_string(s.port);
    httplib::Headers h = {
        {"Host", bad_host},
        {"Content-Type", "application/json"},
        {"Accept", "application/json, text/event-stream"}
    };

    // httplib only adds a Host header when the request has none, so these
    // requests really carry the evil Host.
    auto post = s.cli->Post("/mcp", h, gate_init_body(), "application/json");
    ASSERT_TRUE(post);
    EXPECT_EQ(post->status, 403);
    json body;
    ASSERT_NO_THROW(body = json::parse(post->body));
    EXPECT_EQ(body["error"]["message"], "Forbidden host");
    EXPECT_TRUE(body["id"].is_null());

    auto get = s.cli->Get("/mcp", h);
    ASSERT_TRUE(get);
    EXPECT_EQ(get->status, 403);

    auto del = s.cli->Delete("/mcp", h);
    ASSERT_TRUE(del);
    EXPECT_EQ(del->status, 403);

    auto options = s.cli->Options("/mcp", h);
    ASSERT_TRUE(options);
    EXPECT_EQ(options->status, 403);

    // The Host is checked before the Origin: a request that fails both is
    // refused as a bad Host.
    httplib::Headers both = h;
    both.emplace("Origin", "https://evil.example");
    auto both_resp = s.cli->Post("/mcp", both, gate_init_body(), "application/json");
    ASSERT_TRUE(both_resp);
    EXPECT_EQ(both_resp->status, 403);
    json both_body;
    ASSERT_NO_THROW(both_body = json::parse(both_resp->body));
    EXPECT_EQ(both_body["error"]["message"], "Forbidden host");
}

TEST(SecureDefaults, AllowedHostsEntries) {
    // "*" turns the Host check off entirely.
    GateServer star([](server::configuration& conf) { conf.allowed_hosts = {"*"}; });
    auto star_resp = gate_post_init(*star.cli,
                                    {{"Host", "evil.example:" + std::to_string(star.port)}});
    ASSERT_TRUE(star_resp);
    EXPECT_EQ(star_resp->status, 200);

    // An entry without a port matches that host on any port, ignoring case.
    GateServer loopback([](server::configuration& conf) { conf.allowed_hosts = {"localhost"}; });
    auto any_port = gate_post_init(*loopback.cli, {{"Host", "localhost:12345"}});
    ASSERT_TRUE(any_port);
    EXPECT_EQ(any_port->status, 200);

    auto upper_case = gate_post_init(*loopback.cli, {{"Host", "LOCALHOST:54321"}});
    ASSERT_TRUE(upper_case);
    EXPECT_EQ(upper_case->status, 200);

    // A Host outside the list is refused.
    auto outside = gate_post_init(*loopback.cli, {{"Host", "evil.example:12345"}});
    ASSERT_TRUE(outside);
    EXPECT_EQ(outside->status, 403);

    // An entry with a port matches only that port.
    GateServer exact([](server::configuration& conf) { conf.allowed_hosts = {"localhost:12345"}; });
    auto right_port = gate_post_init(*exact.cli, {{"Host", "localhost:12345"}});
    ASSERT_TRUE(right_port);
    EXPECT_EQ(right_port->status, 200);

    auto wrong_port = gate_post_init(*exact.cli, {{"Host", "localhost:54321"}});
    ASSERT_TRUE(wrong_port);
    EXPECT_EQ(wrong_port->status, 403);
}

#ifndef _WIN32
// While the check is active a request without a Host header must not reach any
// handler. Sent over a raw socket because the httplib client always adds one.
static void expect_missing_host_refused(const std::string& version, const std::string& refusal) {
    SCOPED_TRACE(version);
    GateServer s;

    int sock = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(sock, 0) << "socket() failed";
    // Closed on every exit path, including the ASSERTs above and below.
    struct sock_guard {
        int* fd;
        ~sock_guard() {
            if (*fd >= 0) ::close(*fd);
        }
    } guard{&sock};

    // A receive timeout so a missing refusal fails the test instead of
    // hanging it.
    struct timeval tv {};
    tv.tv_sec = 2;
    ASSERT_EQ(::setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)), 0);

    sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(s.port));
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    ASSERT_EQ(::connect(sock, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)), 0);

    const std::string request =
        "GET /mcp " + version + "\r\n"
        "Accept: application/json, text/event-stream\r\n"
        "\r\n";
    ASSERT_EQ(::send(sock, request.data(), request.size(), 0),
              static_cast<ssize_t>(request.size()));

    std::string response;
    char buf[4096];
    ssize_t n;
    while ((n = ::recv(sock, buf, sizeof(buf), 0)) > 0) {
        response.append(buf, static_cast<size_t>(n));
    }
    ASSERT_FALSE(response.empty()) << "no response (did recv time out?)";

    EXPECT_NE(response.find(refusal), std::string::npos) << response;
    // The refusal ends the connection: httplib does not drain unread bodies,
    // so a keep-alive continuation could desynchronize the stream.
    EXPECT_NE(response.find("Connection: close"), std::string::npos);
}

TEST(SecureDefaults, MissingHostHeaderRefusedWhenCheckActive) {
    // HTTP/1.1 requires the header, so httplib refuses such a request itself.
    expect_missing_host_refused("HTTP/1.1", " 400 ");
    // In HTTP/1.0 it is optional: this one is the gate's to refuse.
    expect_missing_host_refused("HTTP/1.0", "Forbidden host");
}
#endif

TEST(SecureDefaults, StaticFilesGoThroughGate) {
    // Files under set_mount_point are served by httplib's file handler,
    // which runs after the pre-routing gate: a bad Origin or Host never
    // reaches the disk.
    const auto dir = std::filesystem::temp_directory_path() /
                     ("mcp_gate_static_" + std::to_string(next_port()) + "_" +
                      std::to_string(std::random_device{}()));
    std::filesystem::create_directories(dir);
    struct dir_guard {
        std::filesystem::path path;
        ~dir_guard() {
            std::error_code ec;
            std::filesystem::remove_all(path, ec);
        }
    } guard{dir};
    {
        std::ofstream file(dir / "hello.txt");
        file << "static file content";
    }

    GateServer s;
    ASSERT_TRUE(s.srv->set_mount_point("/static", dir.string()));

    // A clean request is served.
    auto ok = s.cli->Get("/static/hello.txt");
    ASSERT_TRUE(ok);
    EXPECT_EQ(ok->status, 200);
    EXPECT_EQ(ok->body, "static file content");

    // A bad Origin is refused by the gate, not served.
    auto bad_origin = s.cli->Get("/static/hello.txt", httplib::Headers{{"Origin", "https://evil.example"}});
    ASSERT_TRUE(bad_origin);
    EXPECT_EQ(bad_origin->status, 403);

    // So is a bad Host.
    auto bad_host = s.cli->Get("/static/hello.txt",
                               httplib::Headers{{"Host", "evil.example:" + std::to_string(s.port)}});
    ASSERT_TRUE(bad_host);
    EXPECT_EQ(bad_host->status, 403);
}

TEST(SecureDefaults, RejectsNonJsonContentType) {
    GateServer s;

    std::atomic<int> calls{0};
    auto probe = tool_builder("probe")
        .with_description("Probe")
        .build();
    s.srv->register_tool(probe, [&calls](const json&, const std::string&) -> json {
        ++calls;
        return json::array();
    });

    auto [sid, _] = mcp_initialize(*s.cli);
    ASSERT_FALSE(sid.empty());

    // A "simple" cross-site POST needs no preflight, so a text/plain body
    // must not reach the JSON-RPC layer at all.
    json call = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "tools/call"},
                 {"params", {{"name", "probe"}, {"arguments", json::object()}}}};
    auto refused = s.cli->Post("/mcp",
                               {{"Mcp-Session-Id", sid}, {"Content-Type", "text/plain"}},
                               call.dump(), "text/plain");
    ASSERT_TRUE(refused);
    EXPECT_EQ(refused->status, 415);
    json body;
    ASSERT_NO_THROW(body = json::parse(refused->body));
    EXPECT_EQ(body["error"]["code"], -32600);
    EXPECT_EQ(body["error"]["message"], "Content-Type must be application/json");
    EXPECT_EQ(calls.load(), 0);

    // Parameters on the media type are fine, and the case does not matter.
    auto accepted = s.cli->Post("/mcp",
                                {{"Mcp-Session-Id", sid},
                                 {"Content-Type", "Application/JSON; charset=utf-8"}},
                                call.dump(), "Application/JSON");
    ASSERT_TRUE(accepted);
    EXPECT_EQ(accepted->status, 200);
    EXPECT_EQ(calls.load(), 1);
}

TEST(SecureDefaults, LegacyMessageRejectsNonJsonContentType) {
    // The legacy transport is opt-in now; enable it explicitly so this test
    // does not depend on the default.
    GateServer s([](server::configuration& conf) { conf.enable_legacy_sse_transport = true; });

    auto refused = s.cli->Post("/message?session_id=missing",
                               {{"Content-Type", "text/plain"}}, "{}", "text/plain");
    ASSERT_TRUE(refused);
    EXPECT_EQ(refused->status, 415);
    json body;
    ASSERT_NO_THROW(body = json::parse(refused->body));
    EXPECT_EQ(body["error"]["code"], -32600);
    EXPECT_EQ(body["error"]["message"], "Content-Type must be application/json");
}

TEST(SecureDefaults, RejectsBadAccept) {
    GateServer s;

    // The Streamable HTTP spec requires clients to accept both response
    // media types. httplib clients default to Accept: */*, which counts;
    // an empty value goes through the same server-side path as a missing
    // header (get_header_value returns "" for both).
    const struct {
        const char* name;
        const char* accept;
        int expected;
    } cases[] = {
        {"missing", "", 406},
        {"json only", "application/json", 406},
        {"sse only", "text/event-stream", 406},
        {"sse explicitly refused", "application/json, text/event-stream;q=0", 406},
        {"wildcard", "*/*", 200},
        {"type wildcards", "application/*, text/*", 200},
        {"both types", "application/json, text/event-stream", 200},
    };
    for (const auto& c : cases) {
        auto res = s.cli->Post("/mcp",
                               {{"Content-Type", "application/json"}, {"Accept", c.accept}},
                               gate_init_body(), "application/json");
        ASSERT_TRUE(res) << c.name;
        EXPECT_EQ(res->status, c.expected) << c.name;
    }
}

TEST(SecureDefaults, RequireAcceptHeaderFalseSkipsCheck) {
    // Old clients that omit Accept (or offer only one media type) can be
    // served by turning the check off.
    GateServer s([](server::configuration& conf) { conf.require_accept_header = false; });

    auto res = s.cli->Post("/mcp", {{"Content-Type", "application/json"}},
                           gate_init_body(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
}

namespace {
struct AuthServer {
    std::unique_ptr<server> srv;
    std::unique_ptr<httplib::Client> cli;
    int port;

    explicit AuthServer(auth_handler handler,
                        std::vector<std::string> allowed_origins = {},
                        std::string resource_metadata_url = {}) {
        port = next_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port;
        conf.name = "AuthServer";
        // LegacyFailureIncludesCorsHeaders exercises the legacy /message
        // endpoint, which is off by default.
        conf.enable_legacy_sse_transport = true;
        conf.allowed_origins = std::move(allowed_origins);
        conf.auth_resource_metadata_url = std::move(resource_metadata_url);
        srv = std::make_unique<server>(conf);
        srv->set_auth_handler(std::move(handler));
        srv->start(false);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        cli = std::make_unique<httplib::Client>("127.0.0.1", port);
        cli->set_connection_timeout(2);
        cli->set_read_timeout(5);
    }

    ~AuthServer() {
        cli.reset();
        if (srv) srv->stop();
    }
};
}  // namespace

TEST(Authentication, InitializeRequiresBearerToken) {
    AuthServer s([](const std::string& token, const std::string&) {
        return token == "good";
    });
    json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                 {"params", {{"protocolVersion", LATEST_MCP_VERSION},
                             {"clientInfo", {{"name", "t"}, {"version", "0"}}},
                             {"capabilities", json::object()}}}};
    httplib::Headers h = {
        {"Content-Type", "application/json"},
        {"Accept", "application/json, text/event-stream"}
    };
    auto resp = s.cli->Post("/mcp", h, init.dump(), "application/json");
    ASSERT_TRUE(resp);
    EXPECT_EQ(resp->status, 401);
    EXPECT_EQ(resp->get_header_value("WWW-Authenticate"), "Bearer");
}

TEST(Authentication, ValidBearerTokenAuthorizesSessionRequests) {
    AuthServer s([](const std::string& token, const std::string&) {
        return token == "good";
    });
    httplib::Headers auth = {{"Authorization", "Bearer good"}};
    auto [sid, body] = mcp_initialize(*s.cli, "/mcp", auth);
    ASSERT_FALSE(sid.empty());
    EXPECT_EQ(body["result"]["serverInfo"]["name"], "AuthServer");

    json ping = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "ping"}};
    auto no_auth = mcp_post(*s.cli, "/mcp", ping, sid);
    EXPECT_EQ(no_auth["_status"], 401);

    auto bad_auth = mcp_post(*s.cli, "/mcp", ping, sid,
                             {{"Authorization", "Bearer bad"}});
    EXPECT_EQ(bad_auth["_status"], 401);

    auto ok = mcp_post(*s.cli, "/mcp", ping, sid, auth);
    EXPECT_EQ(ok["_status"], 200);
    EXPECT_EQ(ok["_body"]["result"], json::object());
}

TEST(Authentication, RefreshedBearerTokenAuthorizesExistingSession) {
    // A refreshed access token is a different string but the same principal:
    // the detailed handler reports the principal, and the session stays
    // reachable across the refresh. (With the simple bool handler the binding
    // is the literal token and a refreshed token would lose the session.)
    int port = next_port();
    server::configuration conf;
    conf.host = "127.0.0.1";
    conf.port = port;
    conf.name = "AuthServer";
    server srv(conf);
    srv.set_detailed_auth_handler([](const std::string& token, const std::string&) {
        if (token == "good" || token == "other") {
            return auth_result::allow("user-1");
        }
        return auth_result::reject();
    });
    srv.start(false);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    httplib::Client cli("127.0.0.1", port);
    cli.set_connection_timeout(2);
    cli.set_read_timeout(5);

    auto [sid, _] = mcp_initialize(cli, "/mcp",
                                   {{"Authorization", "Bearer good"}});
    ASSERT_FALSE(sid.empty());

    json ping = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "ping"}};
    auto switched = mcp_post(cli, "/mcp", ping, sid,
                             {{"Authorization", "Bearer other"}});
    EXPECT_EQ(switched["_status"], 200);

    auto original = mcp_post(cli, "/mcp", ping, sid,
                             {{"Authorization", "Bearer good"}});
    EXPECT_EQ(original["_status"], 200);

    srv.stop();
}

TEST(Authentication, LegacyFailureIncludesCorsHeaders) {
    AuthServer s([](const std::string& token, const std::string&) {
        return token == "good";
    }, {"https://app.example.com"});

    httplib::Headers headers = {
        {"Origin", "https://app.example.com"},
        {"Content-Type", "application/json"}
    };
    auto response = s.cli->Post("/message?session_id=missing", headers, "{}",
                                "application/json");
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 401);
    EXPECT_EQ(response->get_header_value("Access-Control-Allow-Origin"),
              "https://app.example.com");
    EXPECT_EQ(response->get_header_value("WWW-Authenticate"), "Bearer");
}

TEST(Authentication, DetailedHandlerReturnsScopeChallenge) {
    int port = next_port();
    server::configuration conf;
    conf.host = "127.0.0.1";
    conf.port = port;
    conf.auth_resource_metadata_url =
        "https://mcp.example.com/.well-known/oauth-protected-resource";
    server srv(conf);
    srv.set_detailed_auth_handler([](const std::string&, const std::string&) {
        return auth_result::insufficient_scope("files:read");
    });
    srv.start(false);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    httplib::Client cli("127.0.0.1", port);
    json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                 {"params", {{"protocolVersion", LATEST_MCP_VERSION},
                             {"clientInfo", {{"name", "t"}, {"version", "0"}}},
                             {"capabilities", json::object()}}}};
    httplib::Headers headers = {{"Authorization", "Bearer narrow"}};
    auto response = cli.Post("/mcp", headers, init.dump(), "application/json");
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 403);
    const auto challenge = response->get_header_value("WWW-Authenticate");
    EXPECT_NE(challenge.find("error=\"insufficient_scope\""), std::string::npos);
    EXPECT_NE(challenge.find("scope=\"files:read\""), std::string::npos);
    EXPECT_NE(challenge.find("resource_metadata=\"https://mcp.example.com/"),
              std::string::npos);

    srv.stop();
}

// ===========================================================================
// Session principal binding (P04)
//
// A session must answer only to the caller that created it: a request whose
// credentials do not match the session's binding is answered exactly like a
// request for an unknown session, and it must not count as activity. The
// pre-fix failures these tests guard against are kept in
// docs/plans/reports/P04-fail-before.txt.
// ===========================================================================
namespace {

// Auth flavours for the principal tests:
//  - detailed: tok-a and tok-a2 authenticate as principal "alice", tok-b as
//    "bob"; anything else is rejected.
//  - simple: a bool handler accepting "good"/"other" — no principals, so the
//    server falls back to binding the literal token.
//  - none: no auth handler at all; sessions stay unbound.
enum class probe_auth { detailed, simple, none };

struct PrincipalProbeServer {
    std::unique_ptr<server> srv;
    std::unique_ptr<httplib::Client> cli;
    int port;

    explicit PrincipalProbeServer(unsigned int session_timeout = 0,
                                  bool legacy = true,
                                  probe_auth auth = probe_auth::detailed) {
        port = next_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port;
        conf.name = "PrincipalProbe";
        conf.enable_legacy_sse_transport = legacy;
        conf.session_timeout = session_timeout;
        srv = std::make_unique<server>(conf);
        switch (auth) {
        case probe_auth::detailed:
            srv->set_detailed_auth_handler(
                [](const std::string& token, const std::string&) {
                    if (token == "tok-a" || token == "tok-a2") {
                        return auth_result::allow("alice");
                    }
                    if (token == "tok-b") {
                        return auth_result::allow("bob");
                    }
                    return auth_result::reject();
                });
            break;
        case probe_auth::simple:
            srv->set_auth_handler([](const std::string& token, const std::string&) {
                return token == "good" || token == "other";
            });
            break;
        case probe_auth::none:
            break;
        }
        srv->start(false);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        cli = std::make_unique<httplib::Client>("127.0.0.1", port);
        cli->set_connection_timeout(2);
        cli->set_read_timeout(5);
    }

    ~PrincipalProbeServer() {
        cli.reset();
        if (srv) srv->stop();
    }
};

httplib::Headers bearer(const std::string& token) {
    return {{"Authorization", "Bearer " + token}};
}

}  // namespace

TEST(SessionPrincipal, PostOnForeignSessionIsNotFound) {
    PrincipalProbeServer s;
    std::atomic<int> hits{0};
    s.srv->register_method("probe/count", [&hits](const json&, const std::string&) {
        ++hits;
        return json::object();
    });

    auto [sid, _init] = mcp_initialize(*s.cli, "/mcp", bearer("tok-a"));
    ASSERT_FALSE(sid.empty());

    httplib::Client bob("127.0.0.1", s.port);
    bob.set_connection_timeout(2);
    bob.set_read_timeout(5);
    json req = {{"jsonrpc", "2.0"}, {"id", 7}, {"method", "probe/count"}};
    auto res = mcp_post(bob, "/mcp", req, sid, bearer("tok-b"));

    EXPECT_EQ(res.value("_status", 0), 404);
    EXPECT_EQ(hits.load(), 0) << "the foreign request must not reach the method";

    // The answer must be indistinguishable from the one an unknown session
    // gets: same status, same body for the same request id.
    auto unknown = mcp_post(bob, "/mcp", req,
                            "00000000-0000-4000-8000-000000000000", bearer("tok-b"));
    EXPECT_EQ(unknown.value("_status", 0), 404);
    EXPECT_EQ(res.value("_body", json::object()),
              unknown.value("_body", json::object()));
}

TEST(SessionPrincipal, GetOnForeignSessionIsNotFound) {
    PrincipalProbeServer s;
    auto [sid, _init] = mcp_initialize(*s.cli, "/mcp", bearer("tok-a"));
    ASSERT_FALSE(sid.empty());

    // Short read timeout: without binding the foreign GET opens a stream and
    // never answers, so the client gives up instead of seeing a 404.
    httplib::Client bob("127.0.0.1", s.port);
    bob.set_connection_timeout(2);
    bob.set_read_timeout(2);
    auto res = bob.Get("/mcp", httplib::Headers{{"Mcp-Session-Id", sid},
                                {"Authorization", "Bearer tok-b"}});

    ASSERT_TRUE(res) << "the foreign GET opened a stream instead of answering 404";
    EXPECT_EQ(res->status, 404);
}

TEST(SessionPrincipal, DeleteOnForeignSessionIsNotFound) {
    PrincipalProbeServer s;
    auto [sid, _init] = mcp_initialize(*s.cli, "/mcp", bearer("tok-a"));
    ASSERT_FALSE(sid.empty());

    httplib::Client bob("127.0.0.1", s.port);
    bob.set_connection_timeout(2);
    bob.set_read_timeout(5);
    auto del = bob.Delete("/mcp", httplib::Headers{{"Mcp-Session-Id", sid},
                                   {"Authorization", "Bearer tok-b"}});
    ASSERT_TRUE(del);
    EXPECT_EQ(del->status, 404);

    // The owner must still be able to use (and still see) the session.
    json ping = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "ping"}};
    auto ok = mcp_post(*s.cli, "/mcp", ping, sid, bearer("tok-a"));
    EXPECT_EQ(ok.value("_status", 0), 200);
    ASSERT_EQ(1u, s.srv->get_sessions().size());
}

TEST(SessionPrincipal, SecondTokenSamePrincipalKeepsSession) {
    // tok-a2 is a different token string for the same principal — a refreshed
    // access token. The binding is to the principal, so the session stays.
    PrincipalProbeServer s;
    auto [sid, _init] = mcp_initialize(*s.cli, "/mcp", bearer("tok-a"));
    ASSERT_FALSE(sid.empty());

    json ping = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "ping"}};
    auto refreshed = mcp_post(*s.cli, "/mcp", ping, sid, bearer("tok-a2"));
    EXPECT_EQ(refreshed.value("_status", 0), 200);
}

TEST(SessionPrincipal, SimpleAuthHandlerBindsToken) {
    // The simple bool handler carries no principal, so the server falls back
    // to binding the literal token: a second accepted token is a foreign
    // caller.
    PrincipalProbeServer s(0, true, probe_auth::simple);
    auto [sid, _init] = mcp_initialize(*s.cli, "/mcp", bearer("good"));
    ASSERT_FALSE(sid.empty());

    json ping = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "ping"}};
    auto foreign = mcp_post(*s.cli, "/mcp", ping, sid, bearer("other"));
    EXPECT_EQ(foreign.value("_status", 0), 404);

    auto owner = mcp_post(*s.cli, "/mcp", ping, sid, bearer("good"));
    EXPECT_EQ(owner.value("_status", 0), 200);
}

TEST(SessionPrincipal, NoAuthConfiguredDoesNotBind) {
    // With no auth handler there is no credential to bind to: every caller
    // reaches every session. This is the pre-binding behaviour, kept as the
    // default for hosts that do not configure auth.
    PrincipalProbeServer s(0, true, probe_auth::none);
    auto [sid, _init] = mcp_initialize(*s.cli, "/mcp");
    ASSERT_FALSE(sid.empty());

    httplib::Client other("127.0.0.1", s.port);
    other.set_connection_timeout(2);
    other.set_read_timeout(5);
    json ping = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "ping"}};
    auto res = mcp_post(other, "/mcp", ping, sid);
    EXPECT_EQ(res.value("_status", 0), 200);
}

TEST(SessionPrincipal, SessionInfoCarriesPrincipal) {
    PrincipalProbeServer s;
    auto [sid, _init] = mcp_initialize(*s.cli, "/mcp", bearer("tok-a"));
    ASSERT_FALSE(sid.empty());

    std::string principal = "<unset>";
    for (const auto& info : s.srv->get_sessions()) {
        if (info.session_id == sid) principal = info.principal;
    }
    EXPECT_EQ(principal, "alice");

    // The simple handler reports no principal: the binding is the raw token,
    // and session_info reflects that.
    PrincipalProbeServer simple(0, true, probe_auth::simple);
    auto [sid2, _init2] = mcp_initialize(*simple.cli, "/mcp", bearer("good"));
    ASSERT_FALSE(sid2.empty());

    std::string simple_principal = "<unset>";
    for (const auto& info : simple.srv->get_sessions()) {
        if (info.session_id == sid2) simple_principal = info.principal;
    }
    EXPECT_EQ(simple_principal, "");
}

TEST(SessionPrincipal, OpenHookReceivesPrincipal) {
    PrincipalProbeServer s;
    std::mutex hook_mutex;
    std::string one_arg_sid;
    std::string two_arg_sid;
    std::string two_arg_principal;
    s.srv->register_session_open("one-arg", [&](const std::string& session_id) {
        std::lock_guard<std::mutex> lock(hook_mutex);
        one_arg_sid = session_id;
    });
    s.srv->register_session_open("two-arg",
                                 [&](const std::string& session_id,
                                     const std::string& principal) {
        std::lock_guard<std::mutex> lock(hook_mutex);
        two_arg_sid = session_id;
        two_arg_principal = principal;
    });

    auto [sid, _init] = mcp_initialize(*s.cli, "/mcp", bearer("tok-a"));
    ASSERT_FALSE(sid.empty());

    EXPECT_EQ(one_arg_sid, sid);
    EXPECT_EQ(two_arg_sid, sid);
    EXPECT_EQ(two_arg_principal, "alice");
}

TEST(SessionPrincipal, RejectedRequestsLeaveSessionStateUntouched) {
    PrincipalProbeServer s;
    auto [sid, _init] = mcp_initialize(*s.cli, "/mcp", bearer("tok-a"));
    ASSERT_FALSE(sid.empty());

    const auto before = s.srv->get_sessions();
    ASSERT_EQ(1u, before.size());
    // Cross a unix-second boundary so any touch would show up.
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    json ping = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "ping"}};
    auto unauth = mcp_post(*s.cli, "/mcp", ping, sid);
    EXPECT_EQ(unauth.value("_status", 0), 401);
    auto foreign = mcp_post(*s.cli, "/mcp", ping, sid, bearer("tok-b"));
    EXPECT_EQ(foreign.value("_status", 0), 404);

    const auto after = s.srv->get_sessions();
    ASSERT_EQ(1u, after.size());
    EXPECT_EQ(before[0].session_id, after[0].session_id);
    EXPECT_EQ(before[0].client_name, after[0].client_name);
    EXPECT_EQ(before[0].client_version, after[0].client_version);
    EXPECT_EQ(before[0].remote_addr, after[0].remote_addr);
    EXPECT_EQ(before[0].protocol_version, after[0].protocol_version);
    EXPECT_EQ(before[0].connected_at_unix, after[0].connected_at_unix);
    EXPECT_EQ(before[0].last_seen_unix, after[0].last_seen_unix)
        << "a rejected request must not count as activity";
    EXPECT_EQ(before[0].tool_call_count, after[0].tool_call_count);
    EXPECT_EQ(before[0].principal, after[0].principal);
}

TEST(SessionPrincipal, LegacyMessageOnForeignSessionIsNotFound) {
    PrincipalProbeServer s;

    // Learn the legacy endpoint the way a legacy client does: open /sse and
    // read the endpoint event.
    httplib::Client stream_cli("127.0.0.1", s.port);
    stream_cli.set_read_timeout(10);
    std::mutex stream_mutex;
    std::string received;
    bool stream_done = false;
    std::thread reader([&] {
        stream_cli.Get("/sse", bearer("tok-a"), [&](const char* data, size_t n) {
            std::lock_guard<std::mutex> lock(stream_mutex);
            received.append(data, n);
            return !stream_done;
        });
        std::lock_guard<std::mutex> lock(stream_mutex);
        stream_done = true;
    });

    // Wait (bounded) for the endpoint event to arrive. The lock must be
    // released while sleeping: holding it across the sleep starves the reader
    // callback, which needs the same mutex to append.
    std::string endpoint;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (std::chrono::steady_clock::now() < deadline) {
        {
            std::lock_guard<std::mutex> lock(stream_mutex);
            const auto pos = received.find("/message?session_id=");
            if (pos != std::string::npos) {
                const auto eol = received.find("\r\n", pos);
                if (eol != std::string::npos) {
                    endpoint = received.substr(pos, eol - pos);
                }
            }
        }
        if (!endpoint.empty()) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    if (!endpoint.empty()) {
        // The session lives with the stream: both POSTs must run while it is
        // still open. A non-ping method: on an unknown session the legacy
        // path answers 404, while a ping would be silently accepted with 202.
        json req = {{"jsonrpc", "2.0"}, {"id", 9}, {"method", "probe/legacy"}};
        httplib::Client bob("127.0.0.1", s.port);
        bob.set_connection_timeout(2);
        bob.set_read_timeout(5);
        auto foreign = mcp_post(bob, endpoint, req, "", bearer("tok-b"));
        EXPECT_EQ(foreign.value("_status", 0), 404);
        EXPECT_EQ(foreign.value("_body", json::object())["error"]["message"],
                  "Session not found");

        auto owner = mcp_post(*s.cli, endpoint, req, "", bearer("tok-a"));
        EXPECT_EQ(owner.value("_status", 0), 202);
    }

    // Tear the stream down last, on every path: a joinable thread left
    // running aborts the process, and dropping the connection closes the
    // legacy session — both POSTs above need it open.
    {
        std::lock_guard<std::mutex> lock(stream_mutex);
        stream_done = true;
    }
    stream_cli.stop();
    reader.join();
    ASSERT_FALSE(endpoint.empty()) << "never received the legacy endpoint event";
}

TEST(SessionPrincipal, ForeignRequestDoesNotKeepSessionAlive) {
    // session_timeout=2 and the maintenance pass runs every second: after the
    // fix Alice's session must expire even while Bob hammers it, because none
    // of his requests may count as activity.
    PrincipalProbeServer s(2, false);
    auto [sid, _init] = mcp_initialize(*s.cli, "/mcp", bearer("tok-a"));
    ASSERT_FALSE(sid.empty());

    httplib::Client bob("127.0.0.1", s.port);
    bob.set_connection_timeout(2);
    bob.set_read_timeout(5);
    json ping = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "ping"}};

    const auto t0 = std::chrono::steady_clock::now();
    int foreign_answers = 0;
    int unexpected = 0;
    while (std::chrono::steady_clock::now() - t0 < std::chrono::milliseconds(2800)) {
        auto res = mcp_post(bob, "/mcp", ping, sid, bearer("tok-b"));
        ++foreign_answers;
        if (res.value("_status", 0) != 404) ++unexpected;
        std::this_thread::sleep_for(std::chrono::milliseconds(400));
    }
    EXPECT_EQ(unexpected, 0) << foreign_answers << " foreign POSTs sent";

    // The reaper must catch the idle session despite Bob's traffic.
    bool gone = false;
    const auto give_up =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(1700);
    while (std::chrono::steady_clock::now() < give_up) {
        bool found = false;
        for (const auto& info : s.srv->get_sessions()) {
            if (info.session_id == sid) found = true;
        }
        if (!found) {
            gone = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    EXPECT_TRUE(gone)
        << "the session survived a foreign request storm past the idle timeout";
}

// ===========================================================================
// Session id logging
// ===========================================================================
#ifndef _WIN32
TEST(SessionLogs, FullSessionIdNeverLogged) {
    // Session ids reach the logs truncated to their first 8 characters, so
    // a log reader cannot lift a usable id out of them. Capture the server's
    // stderr through a pipe and exercise both an INFO and a WARNING site
    // that print the id.
    set_log_level(log_level::info);

    int pipe_fds[2];
    ASSERT_EQ(0, pipe(pipe_fds));
    const int saved_fd2 = dup(2);
    ASSERT_GE(saved_fd2, 0);
    ASSERT_NE(-1, dup2(pipe_fds[1], 2));  // returns the new fd, not 0
    close(pipe_fds[1]);  // fd 2 keeps the only remaining write reference

    // Restores fd 2 even when a request below fails. Its scope must end
    // before the drain: EOF on the pipe needs every write reference gone,
    // and fd 2 holds one until the restore runs.
    struct Fd2Restorer {
        int saved;
        ~Fd2Restorer() {
            dup2(saved, 2);
            close(saved);
        }
    };

    std::string sid;
    {
        Fd2Restorer restorer{saved_fd2};
        PrincipalProbeServer s;
        // Initialize without the notifications/initialized follow-up: the
        // session stays uninitialized, which is what the two sites need.
        json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                     {"params", {{"protocolVersion", MCP_VERSION},
                                 {"clientInfo", {{"name", "LogProbe"},
                                                 {"version", "0"}}},
                                 {"capabilities", json::object()}}}};
        const auto auth = bearer("tok-a");
        auto res = mcp_post(*s.cli, "/mcp", init, "", auth);
        sid = res.value("_session_id", "");
        ASSERT_FALSE(sid.empty());
        ASSERT_EQ(36u, sid.size());

        // WARNING site: a request on an uninitialized session.
        json tools = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "tools/list"}};
        mcp_post(*s.cli, "/mcp", tools, sid, auth);

        // INFO site: logging/setLevel is handled before the initialization
        // check, so it fires on the same uninitialized session.
        json level = {{"jsonrpc", "2.0"}, {"id", 3}, {"method", "logging/setLevel"},
                      {"params", {{"level", "warning"}}}};
        mcp_post(*s.cli, "/mcp", level, sid, auth);
    }  // server stopped and fd 2 restored, in that order

    std::string captured;
    char buf[4096];
    ssize_t n;
    while ((n = read(pipe_fds[0], buf, sizeof(buf))) > 0) {
        captured.append(buf, static_cast<size_t>(n));
    }
    close(pipe_fds[0]);

    EXPECT_NE(captured.find(sid.substr(0, 8) + "..."), std::string::npos)
        << "the truncated id should appear in the logs";
    EXPECT_EQ(captured.find(sid), std::string::npos)
        << "the full session id must never reach the logs";
}
#endif

// ===========================================================================
// Log hygiene for request-derived strings
// ===========================================================================
#ifndef _WIN32
// Strings from the network reach LOG_* as is unless they pass through the
// escaping helper: a newline or ANSI sequence in a tool name, method name,
// URI or client info would otherwise forge log lines or paint the terminal,
// and one huge argument would bloat a line without bound. Capture stderr
// and exercise the escaping and cut paths through real requests.
TEST(LogHygiene, EscapesAndTruncatesRequestDerivedStrings) {
    set_log_level(log_level::info);

    int pipe_fds[2];
    ASSERT_EQ(0, pipe(pipe_fds));
    const int saved_fd2 = dup(2);
    ASSERT_GE(saved_fd2, 0);
    ASSERT_NE(-1, dup2(pipe_fds[1], 2));  // returns the new fd, not 0
    close(pipe_fds[1]);  // fd 2 keeps the only remaining write reference

    // Restores fd 2 even when a request below fails. Its scope must end
    // before the drain: EOF on the pipe needs every write reference gone.
    struct Fd2Restorer {
        int saved;
        ~Fd2Restorer() {
            dup2(saved, 2);
            close(saved);
        }
    };

    std::string captured;
    {
        Fd2Restorer restorer{saved_fd2};

        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = next_port();
        conf.name = "LogHygiene";
        conf.version = "1.0.0";
        conf.max_sessions = 10;
        server srv(conf);

        // A tool whose name carries control characters and whose handler
        // fails with a message that does too: calling it must log both.
        auto nasty = tool_builder("NASTY\nTOOL\x1b[31m")
                         .with_description("Nasty")
                         .with_string_param("text", "text")
                         .build();
        srv.register_tool(nasty, [](const json& args, const std::string&) -> json {
            (void)args;
            throw std::runtime_error("boom\nred\x1b[31m");
        });
        srv.register_resource_template(
            "test://items/{id}", "item", "text/plain", "Item",
            [](const std::string&, const std::map<std::string, std::string>&,
               const std::string&) -> json { return json::object(); });

        ASSERT_TRUE(srv.start(false));
        // Give the server a moment to bind
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        httplib::Client cli("127.0.0.1", conf.port);
        cli.set_connection_timeout(2);
        cli.set_read_timeout(5);

        // The "Client connected" INFO site logs the client info strings.
        json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                     {"params", {{"protocolVersion", MCP_VERSION},
                                 {"clientInfo", {{"name", "CLI\nEVIL\x1b[31m"},
                                                 {"version", "1"}}},
                                 {"capabilities", json::object()}}}};
        auto init_res = mcp_post(cli, "/mcp", init);
        const std::string sid = init_res.value("_session_id", "");
        ASSERT_FALSE(sid.empty());

        json initialized = {{"jsonrpc", "2.0"},
                            {"method", "notifications/initialized"}};
        mcp_post(cli, "/mcp", initialized, sid);

        // The tool handler exception site logs the tool name and the error.
        json call = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "tools/call"},
                     {"params", {{"name", "NASTY\nTOOL\x1b[31m"},
                                 {"arguments", {{"text", "hi"}}}}}};
        mcp_post(cli, "/mcp", call, sid);

        // An unknown method is logged before dispatch and again as not
        // found; the name carries control characters.
        json weird = {{"jsonrpc", "2.0"}, {"id", 3},
                      {"method", "weird\nmethod\x1b[31m"}};
        mcp_post(cli, "/mcp", weird, sid);

        // A 1000-byte method name is past the cut: the log must show the
        // marker with the original length instead of the whole payload.
        json huge = {{"jsonrpc", "2.0"}, {"id", 4},
                     {"method", std::string(1000, 'y')}};
        mcp_post(cli, "/mcp", huge, sid);

        // The resource-not-found error carries the URI into the exception
        // log site; the URI carries control characters.
        json read = {{"jsonrpc", "2.0"}, {"id", 5}, {"method", "resources/read"},
                     {"params", {{"uri", "test://items/a\nb\x1b[31m"}}}};
        mcp_post(cli, "/mcp", read, sid);

        srv.stop();
    }  // server stopped and fd 2 restored, in that order

    char buf[4096];
    ssize_t n;
    while ((n = read(pipe_fds[0], buf, sizeof(buf))) > 0) {
        captured.append(buf, static_cast<size_t>(n));
    }
    close(pipe_fds[0]);

    // The escaped forms are what reaches the log.
    EXPECT_NE(captured.find("CLI\\x0aEVIL\\x1b[31m"), std::string::npos)
        << "clientInfo should be logged escaped";
    EXPECT_NE(captured.find("NASTY\\x0aTOOL\\x1b[31m"), std::string::npos)
        << "the tool name should be logged escaped";
    EXPECT_NE(captured.find("boom\\x0ared\\x1b[31m"), std::string::npos)
        << "the tool error text should be logged escaped";
    EXPECT_NE(captured.find("weird\\x0amethod\\x1b[31m"), std::string::npos)
        << "the method name should be logged escaped";
    // No raw payload sequence may survive. Only payload-specific sequences
    // are checked: the logger emits its own ANSI color codes around every
    // level tag, so a bare escape sequence proves nothing here.
    EXPECT_EQ(captured.find("CLI\nEVIL"), std::string::npos)
        << "a raw payload newline must not reach the logs";
    EXPECT_EQ(captured.find("NASTY\nTOOL"), std::string::npos)
        << "a raw payload newline must not reach the logs";
    EXPECT_EQ(captured.find("weird\nmethod"), std::string::npos)
        << "a raw payload newline must not reach the logs";
    // The cut marker names the original length, and the payload body is cut.
    EXPECT_NE(captured.find("...(1000 bytes)"), std::string::npos)
        << "the cut marker should name the original length";
    const std::string run(300, 'y');
    EXPECT_EQ(captured.find(run), std::string::npos)
        << "a 300-byte run of the payload must not survive the cut";
}
#endif

// start(false) must report the bind outcome, not just that a thread was
// spawned. Before this, listen() ran bind and accept-loop together on the
// worker, so start() returned true for a server that never bound and the host
// was left to infer failure -- by polling is_running(), or by probing the port
// with a TCP connect, which does not even identify the owner where
// SO_REUSEPORT is in play. The bind is forced to fail with an address this
// machine does not own (RFC 5737 TEST-NET-1).
TEST(ServerLifecycle, StartReportsBindFailureSynchronously) {
    server::configuration conf;
    conf.host = "192.0.2.1";  // TEST-NET-1: guaranteed not a local address
    conf.port = next_port();
    conf.name = "CannotBind";
    conf.version = "1.0.0";

    server losing(conf);
    EXPECT_FALSE(losing.start(false)) << "start() must return the bind failure";
    EXPECT_FALSE(losing.is_running());
}

// A successful start still reports true, and the server is actually reachable
// by the time start() returns -- the point of binding on the calling thread.
TEST(ServerLifecycle, StartReportsSuccessOnlyOnceBound) {
    server::configuration conf;
    conf.host = "127.0.0.1";
    conf.port = next_port();
    conf.name = "Binds";
    conf.version = "1.0.0";

    server winner(conf);
    ASSERT_TRUE(winner.start(false));
    EXPECT_TRUE(winner.is_running());

    // No sleep, no polling: if start() only returns after the bind, the port
    // is already accepting.
    httplib::Client cli("127.0.0.1", conf.port);
    cli.set_connection_timeout(2);
    auto res = cli.Get("/");
    EXPECT_TRUE(res) << "port should be accepting the moment start() returns";

    winner.stop();
}

// Destroying a server whose listen() failed used to abort the host process.
// The listener thread clears running_ when the bind fails, stop() returned
// early on exactly that flag, and so server_thread_ -- a unique_ptr<std::thread>
// that is still joinable even after the thread has finished -- was destroyed
// unjoined, which calls std::terminate. A host has no way to defend against it:
// the crash happens inside the destructor of a server it was told had failed.
// A port another live server holds must be refused. httplib's default socket
// options set SO_REUSEPORT wherever the platform defines it, which silently
// permits a second bind and has the kernel load-balance connections between
// the two -- so both servers report success and each serves an arbitrary half
// of the traffic. For a control interface that is worse than failing outright:
// it works when tested and drops requests in production, and no amount of
// checking the bind result downstream can detect it.
TEST(ServerLifecycle, SecondServerCannotStealAPortInUse) {
    const int port = next_port();

    server::configuration held;
    held.host = "127.0.0.1";
    held.port = port;
    held.name = "Holder";
    held.version = "1.0.0";

    server holder(held);
    ASSERT_TRUE(holder.start(false)) << "the first server must get the port";

    server::configuration contender = held;
    contender.name = "Contender";

    server second(contender);
    EXPECT_FALSE(second.start(false)) << "a port already served must not be shared";
    EXPECT_FALSE(second.is_running());

    holder.stop();
}

// The property SO_REUSEADDR is actually kept for: a port left in TIME_WAIT by a
// previous run rebinds immediately, so a restart does not have to wait.
TEST(ServerLifecycle, PortIsReusableAfterTheHolderStops) {
    const int port = next_port();

    server::configuration conf;
    conf.host = "127.0.0.1";
    conf.port = port;
    conf.name = "Restarts";
    conf.version = "1.0.0";

    {
        server first(conf);
        ASSERT_TRUE(first.start(false));
        first.stop();
    }

    server second(conf);
    EXPECT_TRUE(second.start(false)) << "a released port must rebind without waiting";
    second.stop();
}

TEST(ServerLifecycle, DestroyingAServerThatFailedToBindDoesNotTerminate) {
    server::configuration conf;
    conf.host = "192.0.2.1";
    conf.port = next_port();
    conf.name = "CannotBind";
    conf.version = "1.0.0";

    {
        auto losing = std::make_unique<server>(conf);
        losing->start(false);
        ASSERT_FALSE(losing->is_running());

        // The assertion is that this scope exits at all: the destructor runs
        // here, and before the fix it aborted the process.
    }

    SUCCEED() << "destroyed a failed server without terminating";
}

TEST(RequestLimits, RejectsOversizedRequestBody) {
    int port = next_port();
    server::configuration conf;
    conf.host = "127.0.0.1";
    conf.port = port;
    conf.max_request_body_size = 64;
    server srv(conf);
    srv.start(false);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    httplib::Client cli("127.0.0.1", port);
    cli.set_connection_timeout(2);
    cli.set_read_timeout(2);

    std::string body(256, 'x');
    auto resp = cli.Post("/mcp", body, "application/json");
    ASSERT_TRUE(resp);
    EXPECT_EQ(resp->status, 413);

    srv.stop();
}

TEST(SessionTimeout, ActivePostOnlySessionStaysAliveInBlockingMode) {
    int port = next_port();
    server::configuration conf;
    conf.host = "127.0.0.1";
    conf.port = port;
    conf.session_timeout = 1;
    server srv(conf);
    std::thread server_thread([&] { srv.start(true); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    httplib::Client cli("127.0.0.1", port);
    cli.set_connection_timeout(2);
    cli.set_read_timeout(2);
    auto [sid, _] = mcp_initialize(cli);

    int last_status = 0;
    if (sid.empty()) {
        ADD_FAILURE() << "Failed to initialize blocking-mode server";
    } else {
        for (int i = 0; i < 8; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(300));
            json ping = {{"jsonrpc", "2.0"}, {"id", i + 2}, {"method", "ping"}};
            auto response = mcp_post(cli, "/mcp", ping, sid);
            last_status = response.value("_status", 0);
            EXPECT_EQ(last_status, 200);
        }
    }

    srv.stop();
    server_thread.join();
    EXPECT_EQ(last_status, 200);
}

// Spec 2025-06-18 removed JSON-RPC batching. Servers MUST reject array bodies.
TEST_F(ServerTest, BatchRejected) {
    auto [sid, _] = mcp_initialize(*cli_);
    json batch = json::array({
        {{"jsonrpc", "2.0"}, {"id", 10}, {"method", "ping"}},
        {{"jsonrpc", "2.0"}, {"id", 11}, {"method", "ping"}}
    });
    auto res = mcp_post(*cli_, "/mcp", batch, sid);
    EXPECT_EQ(res["_status"], 400);
    EXPECT_EQ(res["_body"]["error"]["code"].get<int>(),
              static_cast<int>(error_code::invalid_request));
}

TEST_F(ServerTest, BatchedInitializeRejected) {
    json batch = json::array({
        {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
         {"params", {{"protocolVersion", MCP_VERSION},
                     {"clientInfo", {{"name", "Bad"}, {"version", "1.0"}}},
                     {"capabilities", json::object()}}}},
        {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "ping"}}
    });
    auto res = mcp_post(*cli_, "/mcp", batch);
    EXPECT_EQ(res["_status"], 400);
}

TEST_F(ServerTest, MalformedJsonRpcReturnsProtocolError) {
    auto [sid, _] = mcp_initialize(*cli_);
    json bad = {{"jsonrpc", "2.0"}, {"id", 77}, {"method", 42},
                {"params", json::object()}};
    auto res = mcp_post(*cli_, "/mcp", bad, sid);
    EXPECT_EQ(res["_status"], 400);
    EXPECT_EQ(res["_body"]["id"], 77);
    EXPECT_EQ(res["_body"]["error"]["code"].get<int>(),
              static_cast<int>(error_code::invalid_request));
}

// ===========================================================================
// Tools via Streamable HTTP
// ===========================================================================

TEST_F(ServerTest, ToolsList) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 3}, {"method", "tools/list"},
                {"params", json::object()}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto tools = res["_body"]["result"]["tools"];
    ASSERT_EQ(tools.size(), 1);
    EXPECT_EQ(tools[0]["name"], "echo");
}

TEST_F(ServerTest, ToolsListNoCursorWhenAllFit) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 50}, {"method", "tools/list"},
                {"params", json::object()}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto result = res["_body"]["result"];
    EXPECT_TRUE(result.contains("tools"));
    // With only 1 tool (< page size 100), no nextCursor should be present
    EXPECT_FALSE(result.contains("nextCursor"));
}

TEST_F(ServerTest, ToolsListWithCursor) {
    auto [sid, _] = mcp_initialize(*cli_);
    // Request with cursor "0" — should return same as no cursor
    json req = {{"jsonrpc", "2.0"}, {"id", 51}, {"method", "tools/list"},
                {"params", {{"cursor", "0"}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto tools = res["_body"]["result"]["tools"];
    EXPECT_EQ(tools.size(), 1);
}

TEST_F(ServerTest, ResourcesListNoCursor) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 52}, {"method", "resources/list"},
                {"params", json::object()}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto result = res["_body"]["result"];
    EXPECT_TRUE(result.contains("resources"));
    EXPECT_FALSE(result.contains("nextCursor"));
}

TEST_F(ServerTest, TemplatesListNoCursor) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 53}, {"method", "resources/templates/list"},
                {"params", json::object()}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto result = res["_body"]["result"];
    EXPECT_TRUE(result.contains("resourceTemplates"));
    EXPECT_FALSE(result.contains("nextCursor"));
}

TEST_F(ServerTest, ToolCall) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 4}, {"method", "tools/call"},
                {"params", {{"name", "echo"}, {"arguments", {{"text", "hello"}}}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto content = res["_body"]["result"]["content"];
    ASSERT_FALSE(content.empty());
    EXPECT_EQ(content[0]["text"], "hello");
}

// Spec 2025-11-25 (SEP-1303): tools/call validation errors are returned as
// CallToolResult with isError:true, not as JSON-RPC -32602 protocol errors,
// so the model can self-correct on the next attempt.

// A request nested a few thousand levels deep is only a few KB, but nlohmann's
// copy and dump recurse once per level and end a worker thread's stack (a
// release build at about 3,000 levels, ASan at about 100). The server refuses
// it before parsing, with or without a session.

TEST(JsonNesting, CountsObjectsAndArraysButNotBracketsInStrings) {
    EXPECT_FALSE(json_nesting_exceeds(R"({"a":[1,{"b":2}]})", 3));
    EXPECT_TRUE(json_nesting_exceeds(R"({"a":[1,{"b":[2]}]})", 3));
    EXPECT_FALSE(json_nesting_exceeds(R"({"a":"[[[[{{{{"})", 1));
    EXPECT_FALSE(json_nesting_exceeds(R"({"a":"\"[[[[\\"})", 1));
    EXPECT_TRUE(json_nesting_exceeds(R"({"a":"\\",[[]]})", 2));
    EXPECT_FALSE(json_nesting_exceeds(nested_array(64), 64));
    EXPECT_TRUE(json_nesting_exceeds(nested_array(65), 64));
    EXPECT_FALSE(json_nesting_exceeds("]]]]{}", 1));
}

TEST_F(ServerTest, DeeplyNestedInitializeIsRefusedAndTheServerStaysUp) {
    const std::string body =
        R"({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":")" +
        std::string(LATEST_MCP_VERSION) +
        R"(","capabilities":{},"clientInfo":{"name":"deep","version":"1"},"x":)" +
        nested_array(3000) + "}}";
    auto res = mcp_post_text(*cli_, "/mcp", body);
    ASSERT_FALSE(res.contains("_http_error")) << "the server ended";
    EXPECT_EQ(res["_status"], 400);
    EXPECT_EQ(res["_body"]["error"]["code"], static_cast<int>(error_code::parse_error));
    auto [sid, init] = mcp_initialize(*cli_);
    EXPECT_FALSE(sid.empty()) << "the server answers the next request";
}

TEST_F(ServerTest, DeeplyNestedToolArgumentsAreRefused) {
    auto [sid, _] = mcp_initialize(*cli_);
    const std::string body =
        R"({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"echo","arguments":{"text":)" +
        nested_array(3000) + "}}}";
    auto res = mcp_post_text(*cli_, "/mcp", body, sid);
    ASSERT_FALSE(res.contains("_http_error")) << "the server ended";
    EXPECT_EQ(res["_status"], 400);
    json ping = {{"jsonrpc", "2.0"}, {"id", 5}, {"method", "ping"}};
    EXPECT_EQ(mcp_post(*cli_, "/mcp", ping, sid)["_status"], 200);
}

TEST_F(ServerTest, DeeplyNestedArgumentsInAStringAreAToolError) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 4}, {"method", "tools/call"},
                {"params", {{"name", "echo"},
                            {"arguments", R"({"text":)" + nested_array(3000) + "}"}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    ASSERT_FALSE(res.contains("_http_error")) << "the server ended";
    ASSERT_EQ(res["_status"], 200);
    EXPECT_EQ(res["_body"]["result"]["isError"], true);
    const std::string text = res["_body"]["result"]["content"][0]["text"];
    EXPECT_NE(text.find("nested deeper than 64 levels"), std::string::npos) << text;
}

TEST_F(ServerTest, DeeplyNestedLegacyMessageIsRefused) {
    auto res = cli_->Post("/message?session_id=missing",
                          R"({"jsonrpc":"2.0","id":1,"method":"ping","params":{"x":)" +
                              nested_array(3000) + "}}",
                          "application/json");
    ASSERT_TRUE(res) << "the server ended";
    EXPECT_EQ(res->status, 400);
    EXPECT_NE(res->body.find("nested deeper than"), std::string::npos) << res->body;
}

// The legacy endpoint must classify a body the same way /mcp does: anything
// that is not a JSON object is an invalid request (400, -32600, null id),
// and the parse failures are proper -32700 errors instead of plain
// {"error":...} bodies. Before this, an array, string or number body threw
// out of the ping check and answered 500.
TEST_F(ServerTest, LegacyMessageBodyClassification) {
    const std::vector<std::string> non_object_bodies = {"[]", "\"x\"", "42", "null"};
    for (const auto& body : non_object_bodies) {
        auto res = mcp_post_text(*cli_, "/message?session_id=missing", body);
        ASSERT_FALSE(res.contains("_http_error")) << "the server ended";
        EXPECT_EQ(res["_status"], 400) << body;
        EXPECT_EQ(res["_body"]["jsonrpc"], "2.0") << body;
        ASSERT_TRUE(res["_body"]["error"].is_object())
            << body << ": expected a JSON-RPC error object";
        EXPECT_EQ(res["_body"]["error"]["code"],
                  static_cast<int>(error_code::invalid_request)) << body;
        EXPECT_TRUE(res["_body"]["id"].is_null()) << body;
    }

    // Broken JSON is a parse error, not a plain error body.
    auto bad = mcp_post_text(*cli_, "/message?session_id=missing", "{");
    ASSERT_FALSE(bad.contains("_http_error")) << "the server ended";
    EXPECT_EQ(bad["_status"], 400);
    ASSERT_TRUE(bad["_body"]["error"].is_object()) << "expected a JSON-RPC error object";
    EXPECT_EQ(bad["_body"]["error"]["code"], static_cast<int>(error_code::parse_error));
    EXPECT_TRUE(bad["_body"]["id"].is_null());

    // Too-deep nesting keeps its message and gains the parse error shape.
    auto deep = mcp_post_text(*cli_, "/message?session_id=missing", nested_array(3000));
    ASSERT_FALSE(deep.contains("_http_error")) << "the server ended";
    EXPECT_EQ(deep["_status"], 400);
    ASSERT_TRUE(deep["_body"]["error"].is_object()) << "expected a JSON-RPC error object";
    EXPECT_EQ(deep["_body"]["error"]["code"], static_cast<int>(error_code::parse_error));
    EXPECT_NE(deep["_body"]["error"]["message"].get<std::string>().find("nested deeper than"),
              std::string::npos);
    EXPECT_TRUE(deep["_body"]["id"].is_null());

    // The server still answers the next request.
    auto [sid, init] = mcp_initialize(*cli_);
    EXPECT_FALSE(sid.empty()) << "the server is still alive";
}

TEST_F(ServerTest, NestingWithinTheLimitIsAccepted) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 4}, {"method", "tools/call"},
                {"params", {{"name", "echo"},
                            {"arguments", {{"text", "hello"}}},
                            {"_meta", json::parse(nested_array(50))}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    ASSERT_EQ(res["_status"], 200);
    EXPECT_EQ(res["_body"]["result"]["content"][0]["text"], "hello");
}

// The tools page lists an unknown tool and a malformed request (no usable
// name) under protocol errors: -32602, not a CallToolResult. SEP-1303 moved
// only input validation of a known tool's arguments to isError results.
TEST_F(ServerTest, ToolCallUnknownIsProtocolError) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 5}, {"method", "tools/call"},
                {"params", {{"name", "nonexistent"}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    ASSERT_EQ(res["_status"], 200);
    ASSERT_TRUE(res["_body"].contains("error"));
    EXPECT_FALSE(res["_body"].contains("result"));
    EXPECT_EQ(res["_body"]["error"]["code"], -32602);
    EXPECT_EQ(res["_body"]["error"]["message"], "Unknown tool: nonexistent");
}

TEST_F(ServerTest, ToolCallMissingNameIsProtocolError) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 5}, {"method", "tools/call"},
                {"params", json::object()}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    ASSERT_EQ(res["_status"], 200);
    ASSERT_TRUE(res["_body"].contains("error"));
    EXPECT_EQ(res["_body"]["error"]["code"], -32602);
}

TEST_F(ServerTest, ToolCallBadJsonStringArgsReturnsToolError) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 5}, {"method", "tools/call"},
                {"params", {{"name", "echo"}, {"arguments", "{not valid json"}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    ASSERT_EQ(res["_status"], 200);
    ASSERT_TRUE(res["_body"].contains("result"));
    EXPECT_EQ(res["_body"]["result"]["isError"], true);
}

TEST_F(ServerTest, ToolCallMissingRequiredSchemaParamReturnsToolError) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 5}, {"method", "tools/call"},
                {"params", {{"name", "echo"}, {"arguments", json::object()}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    ASSERT_EQ(res["_status"], 200);
    ASSERT_TRUE(res["_body"].contains("result"));
    EXPECT_EQ(res["_body"]["result"]["isError"], true);
    EXPECT_NE(res["_body"]["result"]["content"][0]["text"].get<std::string>().find("text"),
              std::string::npos);
}

TEST_F(ServerTest, ToolCallWrongSchemaTypeReturnsToolError) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 5}, {"method", "tools/call"},
                {"params", {{"name", "echo"}, {"arguments", {{"text", 42}}}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    ASSERT_EQ(res["_status"], 200);
    ASSERT_TRUE(res["_body"].contains("result"));
    EXPECT_EQ(res["_body"]["result"]["isError"], true);
    EXPECT_NE(res["_body"]["result"]["content"][0]["text"].get<std::string>().find("string"),
              std::string::npos);
}

TEST_F(ServerTest, ToolCallEnforcesCommonJsonSchemaConstraints) {
    tool constrained;
    constrained.name = "constrained";
    constrained.description = "Constrained input";
    constrained.parameters_schema = {
        {"type", "object"},
        {"properties", {
            {"mode", {{"type", "string"}, {"enum", {"safe", "fast"}}}},
            {"count", {{"type", "integer"}, {"minimum", 1}, {"maximum", 3}}},
            {"code", {{"type", "string"}, {"pattern", "^[A-Z]{2}$"}}}
        }},
        {"required", {"mode", "count", "code"}},
        {"additionalProperties", false}
    };

    std::atomic<int> calls{0};
    srv_->register_tool(constrained,
        [&calls](const json&, const std::string&) -> json {
            ++calls;
            return json::array({{{"type", "text"}, {"text", "ok"}}});
        });

    auto [sid, _] = mcp_initialize(*cli_);
    auto call = [&](const json& arguments, int id) {
        json request = {{"jsonrpc", "2.0"}, {"id", id}, {"method", "tools/call"},
                        {"params", {{"name", "constrained"},
                                    {"arguments", arguments}}}};
        return mcp_post(*cli_, "/mcp", request, sid);
    };

    auto bad_enum = call({{"mode", "admin"}, {"count", 2}, {"code", "AB"}}, 60);
    EXPECT_TRUE(bad_enum["_body"]["result"]["isError"]);

    auto bad_range = call({{"mode", "safe"}, {"count", 9}, {"code", "AB"}}, 61);
    EXPECT_TRUE(bad_range["_body"]["result"]["isError"]);

    auto bad_pattern = call({{"mode", "safe"}, {"count", 2}, {"code", "bad"}}, 62);
    EXPECT_TRUE(bad_pattern["_body"]["result"]["isError"]);

    auto extra = call({{"mode", "safe"}, {"count", 2}, {"code", "AB"},
                       {"unexpected", true}}, 63);
    EXPECT_TRUE(extra["_body"]["result"]["isError"]);
    EXPECT_EQ(calls.load(), 0);

    auto valid = call({{"mode", "safe"}, {"count", 2}, {"code", "AB"}}, 64);
    EXPECT_FALSE(valid["_body"]["result"]["isError"]);
    EXPECT_EQ(calls.load(), 1);
}

// std::regex recurses per input byte, so an unbounded string matched against a
// "pattern" used to overflow the stack and take the whole process down.
TEST_F(ServerTest, ToolCallRefusesStringTooLongForPatternMatching) {
    tool patterned;
    patterned.name = "patterned";
    patterned.description = "Patterned input";
    patterned.parameters_schema = {
        {"type", "object"},
        {"properties", {
            {"word", {{"type", "string"}, {"pattern", "^(a|b)*$"}}},
            {"text", {{"type", "string"}, {"pattern", "^(.|\\n)*$"}}},
            {"negated", {{"not", {{"pattern", "^b"}}}}},
            {"one", {{"oneOf", {{{"pattern", "^a"}}, {{"type", "string"}}}}}},
            {"free", {{"type", "string"}}}
        }}
    };

    std::atomic<int> calls{0};
    srv_->register_tool(patterned,
        [&calls](const json&, const std::string&) -> json {
            ++calls;
            return json::array({{{"type", "text"}, {"text", "ok"}}});
        });

    auto [sid, _] = mcp_initialize(*cli_);
    int id = 70;
    auto call = [&](const json& arguments) {
        json request = {{"jsonrpc", "2.0"}, {"id", id++}, {"method", "tools/call"},
                        {"params", {{"name", "patterned"},
                                    {"arguments", arguments}}}};
        return mcp_post(*cli_, "/mcp", request, sid);
    };
    auto expect_refused = [&](const char* key, size_t length) {
        SCOPED_TRACE(std::string(key) + " of " + std::to_string(length));
        auto res = call({{key, std::string(length, 'a')}});
        ASSERT_EQ(res["_status"], 200);
        EXPECT_TRUE(res["_body"]["result"]["isError"]);
        const auto message =
            res["_body"]["result"]["content"][0]["text"].get<std::string>();
        EXPECT_NE(message.find(std::string("arguments.") + key + " is too long"),
                  std::string::npos) << message;
    };

    const size_t limit = MCP_MAX_PATTERN_LENGTH;

    expect_refused("word", 200000);
    expect_refused("word", limit + 1);
    expect_refused("text", limit + 1);
    // A refusal must not read as a mismatch, which these two would accept.
    expect_refused("negated", limit + 1);
    expect_refused("one", limit + 1);
    EXPECT_EQ(calls.load(), 0);

    // The server survived, and strings at the limit are still matched.
    auto at_limit = call({{"word", std::string(limit, 'a')},
                          {"text", std::string(limit, '\n')}});
    ASSERT_EQ(at_limit["_status"], 200);
    EXPECT_FALSE(at_limit["_body"]["result"]["isError"]);
    EXPECT_EQ(calls.load(), 1);

    auto mismatch = call({{"word", std::string(limit - 1, 'a') + "c"}});
    EXPECT_TRUE(mismatch["_body"]["result"]["isError"]);

    // Without a pattern there is nothing to protect against.
    auto unpatterned = call({{"free", std::string(200000, 'a')}});
    ASSERT_EQ(unpatterned["_status"], 200);
    EXPECT_FALSE(unpatterned["_body"]["result"]["isError"]);
    EXPECT_EQ(calls.load(), 2);
}

// One property of a tool's input schema, a value for it, and the text expected
// in the refusal (empty when the call is expected to go through).
struct schema_case {
    std::string name;
    json schema;
    json value;
    std::string refusal;
};

static void run_schema_cases(server& srv, httplib::Client& cli,
                             const std::vector<schema_case>& cases) {
    tool combined;
    combined.name = "combined";
    combined.description = "Schema cases";
    combined.parameters_schema = {{"type", "object"}, {"properties", json::object()}};
    for (const auto& c : cases) {
        combined.parameters_schema["properties"][c.name] = c.schema;
    }
    srv.register_tool(combined, [](const json&, const std::string&) -> json {
        return json::array({{{"type", "text"}, {"text", "ok"}}});
    });

    auto [sid, _] = mcp_initialize(cli);
    int id = 100;
    for (const auto& c : cases) {
        SCOPED_TRACE(c.name);
        json request = {{"jsonrpc", "2.0"}, {"id", id++}, {"method", "tools/call"},
                        {"params", {{"name", "combined"},
                                    {"arguments", {{c.name, c.value}}}}}};
        auto res = mcp_post(cli, "/mcp", request, sid);
        ASSERT_EQ(res["_status"], 200);
        const auto& result = res["_body"]["result"];
        EXPECT_EQ(result["isError"].get<bool>(), !c.refusal.empty());
        if (!c.refusal.empty()) {
            const auto message = result["content"][0]["text"].get<std::string>();
            EXPECT_NE(message.find(c.refusal), std::string::npos) << message;
        }
    }
}

// A schema that cannot be evaluated is not a mismatch: read as one, "not" turns
// it into acceptance and "anyOf"/"oneOf" hide it behind another branch.
TEST_F(ServerTest, ToolCallRefusesUnevaluableSchemaInsideCombinators) {
    const json ref = {{"$ref", "#/$defs/x"}};
    const json bad_pattern = {{"pattern", "("}};
    const json bad_type = {{"type", 5}};
    const json str = {{"type", "string"}};
    auto negated = [](const json& s) { return json{{"not", s}}; };
    auto one_of = [](const json& a, const json& b) {
        return json{{"oneOf", json::array({a, b})}};
    };
    auto any_of = [](const json& a, const json& b) {
        return json{{"anyOf", json::array({a, b})}};
    };

    const std::string keyword = "unsupported JSON Schema keyword '$ref'";
    const std::string pattern = "has invalid pattern schema";
    const std::string type = "has invalid type schema";
    const std::vector<schema_case> cases = {
        {"not_ref", negated(ref), "x", keyword},
        {"not_pattern", negated(bad_pattern), "x", pattern},
        {"not_type", negated(bad_type), "x", type},
        {"not_type_name", negated({{"type", "strin"}}), "x", type},
        {"not_type_list", negated({{"type", {"strin"}}}), "x", type},
        {"not_type_empty", negated({{"type", json::array()}}), "x", type},
        {"not_not_ref", negated(negated(ref)), "x", keyword},
        {"one_ref", one_of(ref, str), "x", keyword},
        {"one_pattern", one_of(bad_pattern, str), "x", pattern},
        {"one_type", one_of(bad_type, str), "x", type},
        {"any_ref_first", any_of(ref, str), "x", keyword},
        {"any_ref_last", any_of(str, ref), "x", keyword},
        {"any_pattern", any_of(str, bad_pattern), "x", pattern},
        {"any_type", any_of(str, bad_type), "x", type},
        {"not_schema", negated(5), "x", "has an invalid JSON Schema"},
        {"not_enum", negated({{"enum", json::array()}}), "x", "has invalid enum schema"},
        {"not_all_of", negated({{"allOf", 5}}), "x", "has invalid allOf schema"},
        {"not_any_of", negated({{"anyOf", 5}}), "x", "has invalid anyOf schema"},
        {"not_one_of", negated({{"oneOf", 5}}), "x", "has invalid oneOf schema"},
        {"not_length", negated({{"minLength", -1}}), "x", "has invalid minLength schema"},
        {"not_pattern_kind", negated({{"pattern", 5}}), "x", pattern},
        {"not_multiple", negated({{"multipleOf", 0}}), 3,
         "has invalid multipleOf schema"},
        {"not_required", negated({{"required", 5}}), json::object(),
         "has invalid required schema"},
        {"not_required_entry", negated({{"required", {"a", 5}}}), json::object(),
         "has non-string required property"},
        {"not_properties", negated({{"properties", 5}}), json::object(),
         "has invalid properties schema"},
        {"not_additional", negated({{"additionalProperties", 5}}), json::object(),
         "has invalid additionalProperties schema"},
        {"not_unique", negated({{"uniqueItems", 5}}), {1}, "has invalid uniqueItems schema"},
        {"not_items", negated({{"items", 5}}), {1}, "has an invalid JSON Schema"},
        // Valid schemas, where a mismatch is still only a mismatch.
        {"not_matching", negated(str), "x", "matches a forbidden schema"},
        {"not_mismatching", negated(str), 1, ""},
        {"not_false", negated(false), "x", ""},
        {"not_true", negated(true), "x", "matches a forbidden schema"},
        {"any_false", any_of(false, str), "x", ""},
        {"one_false", one_of(false, str), "x", ""},
    };

    run_schema_cases(*srv_, *cli_, cases);
}

// A keyword with an unusable value used to be skipped, or only noticed when the
// value happened to have the type the keyword applies to.
TEST_F(ServerTest, ToolCallRefusesUnusableKeywordValuesWhateverTheValue) {
    std::vector<schema_case> cases;
    int n = 0;
    auto bad = [&](const std::string& keyword, const json& setting,
                   const json& value, std::string refusal = "") {
        if (refusal.empty()) {
            refusal = "has invalid " + keyword + " schema";
        }
        const json schema = {{keyword, setting}};
        cases.push_back({"c" + std::to_string(n++), schema, value, refusal});
        cases.push_back({"c" + std::to_string(n++), {{"not", schema}}, value, refusal});
    };

    for (const char* keyword : {"minimum", "maximum", "exclusiveMinimum",
                                "exclusiveMaximum", "multipleOf"}) {
        bad(keyword, "1", 5);
        bad(keyword, nullptr, "not a number");
    }
    // The draft-4 spelling.
    bad("exclusiveMinimum", true, 5);
    bad("multipleOf", -2, "x");
    for (const char* keyword : {"minLength", "maxLength", "minItems", "maxItems",
                                "minProperties", "maxProperties"}) {
        bad(keyword, -1, 5);
        bad(keyword, "1", nullptr);
    }
    bad("uniqueItems", 1, "x");
    bad("required", 5, "x");
    bad("properties", 5, "x");
    bad("additionalProperties", 5, "x");
    bad("pattern", "(", 5);
    bad("items", 5, "x", "has an invalid JSON Schema");
    // A mismatch elsewhere in the same schema must not get there first.
    cases.push_back({"behind_const", {{"not", {{"const", 1}, {"type", 5}}}}, 2,
                     "has invalid type schema"});

    cases.push_back({"in_range", {{"minimum", 1}, {"maximum", 9},
                                  {"exclusiveMinimum", 0}, {"exclusiveMaximum", 10},
                                  {"multipleOf", 0.5}}, 2.5, ""});
    cases.push_back({"other_type", {{"minimum", 1}, {"minLength", 3.0},
                                    {"minItems", 1}}, true, ""});

    run_schema_cases(*srv_, *cli_, cases);
}

// The MCP specification: 2020-12 when "$schema" is absent, and an error that
// says so for a dialect the server does not support.
TEST_F(ServerTest, ToolCallRefusesUnsupportedSchemaDialects) {
    std::vector<schema_case> cases;
    int n = 0;
    auto add = [&](const json& schema, const json& value, const std::string& refusal) {
        cases.push_back({"c" + std::to_string(n++), schema, value, refusal});
    };
    auto dialect = [](const json& uri) {
        return json{{"$schema", uri}, {"type", "string"}};
    };

    for (const char* scheme : {"http://", "https://"}) {
        for (const char* name : {"json-schema.org/draft/2020-12/schema",
                                 "json-schema.org/draft-07/schema"}) {
            for (const char* end : {"", "#"}) {
                add(dialect(std::string(scheme) + name + end), "x", "");
            }
        }
    }

    const std::string refused = "dialect that is not supported: '";
    for (const std::string uri : {
             "http://json-schema.org/draft-04/schema#",
             "http://json-schema.org/draft-06/schema#",
             "https://json-schema.org/draft/2019-09/schema",
             "https://json-schema.org/draft/2020-12/schema##",
             "json-schema.org/draft-07/schema", ""}) {
        add(dialect(uri), "x", refused + uri + "'");
        add({{"not", dialect(uri)}}, 1, refused + uri + "'");
    }
    add(dialect(std::string(5000, 'a')), "x", refused + std::string(100, 'a') + "...'");
    // Not valid UTF-8 once cut or as it stands; the reply still has to be.
    add(dialect(std::string(99, 'a') + "\xc3\xa9"), "x",
        refused + std::string(99, 'a') + "?...'");
    add(dialect(5), "x", "has invalid $schema schema");

    // A draft-07 schema of the usual shape.
    const json draft07 = {
        {"$schema", "http://json-schema.org/draft-07/schema#"},
        {"$id", "http://example.com/s"},
        {"definitions", json::object()},
        {"type", "object"},
        {"properties", {{"tags", {{"type", "array"}, {"items", {{"type", "string"}}},
                                  {"additionalItems", false}}},
                        {"n", {{"type", "integer"}, {"exclusiveMinimum", 0}}}}},
        {"required", {"n"}},
        {"additionalProperties", false}};
    add(draft07, {{"n", 1}, {"tags", {"a", "b"}}}, "");
    add(draft07, {{"n", 0}}, "must be greater than the exclusive minimum");
    add(draft07, {{"n", 1}, {"tags", {1}}}, "must be of type 'string'");
    // Positional "items" means something else in 2020-12.
    add({{"$schema", "http://json-schema.org/draft-07/schema#"},
         {"items", {{{"type", "string"}}}}, {"additionalItems", false}},
        json::array(), "unsupported array-form 'items'");

    run_schema_cases(*srv_, *cli_, cases);
}

TEST_F(ServerTest, ToolCallEnforcesOrRefusesEveryAssertionKeyword) {
    std::vector<schema_case> cases;
    int n = 0;
    auto add = [&](const json& schema, const json& value, const std::string& refusal) {
        cases.push_back({"c" + std::to_string(n++), schema, value, refusal});
    };

    for (const char* keyword : {"$recursiveRef", "dependencies", "unevaluatedItems"}) {
        const json schema = {{keyword, json::object()}};
        const std::string refusal =
            std::string("unsupported JSON Schema keyword '") + keyword + "'";
        add(schema, "x", refusal);
        add({{"not", schema}}, "x", refusal);
    }

    const json dependent = {{"dependentRequired", {{"card", {"cvc"}}}}};
    add(dependent, {{"card", 1}, {"cvc", 2}}, "");
    add(dependent, {{"cvc", 2}}, "");
    add(dependent, "not an object", "");
    add(dependent, {{"card", 1}},
        "Missing required parameter 'cvc' (required with 'card')");
    add({{"not", dependent}}, {{"card", 1}}, "");
    for (const json& bad : {json(5), json{{"a", "b"}}, json{{"a", {1}}}}) {
        add({{"not", {{"dependentRequired", bad}}}}, json::object(),
            "has invalid dependentRequired schema");
    }
    add({{"minProperties", 1}}, json::object(), "has too few properties");
    add({{"maxProperties", 0}}, {{"a", 1}}, "has too many properties");

    // Annotations and extensions constrain nothing.
    add({{"$comment", "c"}, {"$id", "urn:x"}, {"$anchor", "a"}, {"$defs", json::object()},
         {"definitions", json::object()}, {"title", "t"}, {"description", "d"},
         {"default", 1}, {"examples", {1}}, {"deprecated", true}, {"readOnly", true},
         {"writeOnly", true}, {"format", "email"}, {"contentEncoding", "base64"},
         {"contentMediaType", "text/plain"}, {"contentSchema", json::object()},
         {"additionalItems", false}, {"x-vendor", "Name"}, {"x-anything", 5}},
        "x", "");

    run_schema_cases(*srv_, *cli_, cases);
}

TEST_F(ServerTest, NullArgumentsTreatedAsEmptyObject) {
    tool no_args;
    no_args.name = "no_args";
    no_args.description = "Takes no arguments";
    no_args.parameters_schema = {{"type", "object"}};

    std::atomic<int> calls{0};
    srv_->register_tool(no_args,
        [&calls](const json&, const std::string&) -> json {
            ++calls;
            return json::array({{{"type", "text"}, {"text", "ok"}}});
        });

    auto [sid, _] = mcp_initialize(*cli_);

    // "arguments" is optional, so an explicit null means the same as omitting
    // the key. Clients send it that way routinely for no-argument tools - our
    // own sse_client does, since a default constructed json is null - and
    // validating null against {"type":"object"} would reject every such call.
    json explicit_null = {{"jsonrpc", "2.0"}, {"id", 70}, {"method", "tools/call"},
                          {"params", {{"name", "no_args"}, {"arguments", nullptr}}}};
    auto with_null = mcp_post(*cli_, "/mcp", explicit_null, sid);
    EXPECT_FALSE(with_null["_body"]["result"]["isError"]);

    json omitted = {{"jsonrpc", "2.0"}, {"id", 71}, {"method", "tools/call"},
                    {"params", {{"name", "no_args"}}}};
    auto without = mcp_post(*cli_, "/mcp", omitted, sid);
    EXPECT_FALSE(without["_body"]["result"]["isError"]);

    EXPECT_EQ(calls.load(), 2);
}

TEST_F(ServerTest, UnsupportedToolSchemaKeywordFailsClosed) {
    tool referenced;
    referenced.name = "referenced";
    referenced.description = "Unsupported schema";
    referenced.parameters_schema = {
        {"type", "object"},
        {"properties", {{"value", {{"$ref", "#/$defs/value"}}}}},
        {"$defs", {{"value", {{"type", "string"}}}}}
    };

    std::atomic<bool> called{false};
    srv_->register_tool(referenced,
        [&called](const json&, const std::string&) -> json {
            called = true;
            return json::array();
        });

    auto [sid, _] = mcp_initialize(*cli_);
    json request = {{"jsonrpc", "2.0"}, {"id", 65}, {"method", "tools/call"},
                    {"params", {{"name", "referenced"},
                                {"arguments", {{"value", "x"}}}}}};
    auto response = mcp_post(*cli_, "/mcp", request, sid);
    EXPECT_TRUE(response["_body"]["result"]["isError"]);
    EXPECT_NE(response["_body"]["result"]["content"][0]["text"]
                  .get<std::string>().find("unsupported"),
              std::string::npos);
    EXPECT_FALSE(called.load());
}

TEST_F(ServerTest, InternalMcpExceptionDetailsAreSanitized) {
    srv_->register_method("secret/fail",
        [](const json&, const std::string&) -> json {
            throw mcp_exception(error_code::internal_error,
                                "database password is hunter2");
        });

    auto secret_tool = tool_builder("secret_tool").with_description("fails").build();
    srv_->register_tool(secret_tool,
        [](const json&, const std::string&) -> json {
            throw mcp_exception(error_code::internal_error,
                                "private tool implementation detail");
        });

    auto [sid, _] = mcp_initialize(*cli_);
    json method_request = {{"jsonrpc", "2.0"}, {"id", 66},
                           {"method", "secret/fail"}};
    auto method_response = mcp_post(*cli_, "/mcp", method_request, sid);
    EXPECT_EQ(method_response["_body"]["error"]["message"], "Internal error");

    json tool_request = {{"jsonrpc", "2.0"}, {"id", 67}, {"method", "tools/call"},
                         {"params", {{"name", "secret_tool"},
                                     {"arguments", json::object()}}}};
    auto tool_response = mcp_post(*cli_, "/mcp", tool_request, sid);
    EXPECT_EQ(tool_response["_body"]["result"]["content"][0]["text"],
              "Tool execution failed");
}

// ===========================================================================
// Resources via Streamable HTTP
// ===========================================================================

TEST_F(ServerTest, ResourcesList) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 6}, {"method", "resources/list"},
                {"params", json::object()}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto resources = res["_body"]["result"]["resources"];
    ASSERT_GE(resources.size(), 1);
    EXPECT_EQ(resources[0]["uri"], "test://hello");
}

TEST_F(ServerTest, ResourceRead) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 7}, {"method", "resources/read"},
                {"params", {{"uri", "test://hello"}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto contents = res["_body"]["result"]["contents"];
    ASSERT_FALSE(contents.empty());
    EXPECT_EQ(contents[0]["text"], "Hello, world!");
}

TEST_F(ServerTest, ResourceSubscribeAndUnsubscribe) {
    auto [sid, _] = mcp_initialize(*cli_);
    json sub = {{"jsonrpc", "2.0"}, {"id", 20}, {"method", "resources/subscribe"},
                {"params", {{"uri", "test://hello"}}}};
    auto res1 = mcp_post(*cli_, "/mcp", sub, sid);
    EXPECT_EQ(res1["_status"], 200);

    json unsub = {{"jsonrpc", "2.0"}, {"id", 21}, {"method", "resources/unsubscribe"},
                  {"params", {{"uri", "test://hello"}}}};
    auto res2 = mcp_post(*cli_, "/mcp", unsub, sid);
    EXPECT_EQ(res2["_status"], 200);
}

TEST_F(ServerTest, ResourceTemplateRead) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 8}, {"method", "resources/read"},
                {"params", {{"uri", "test://items/42"}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto contents = res["_body"]["result"]["contents"];
    ASSERT_FALSE(contents.empty());
    EXPECT_EQ(contents[0]["text"], "{\"id\":\"42\"}");
}

TEST_F(ServerTest, ResourceTemplateList) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 9}, {"method", "resources/templates/list"},
                {"params", json::object()}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto templates = res["_body"]["result"]["resourceTemplates"];
    ASSERT_GE(templates.size(), 1);
    EXPECT_EQ(templates[0]["uriTemplate"], "test://items/{id}");
}

// Assert that a resources/read on the given URI comes back as the plain
// "Resource not found" error: the template must not match at all.
static void expect_resource_read_refused(httplib::Client& cli, const std::string& sid,
                                         const std::string& uri, int id) {
    json req = {{"jsonrpc", "2.0"}, {"id", id}, {"method", "resources/read"},
                {"params", {{"uri", uri}}}};
    auto res = mcp_post(cli, "/mcp", req, sid);
    ASSERT_TRUE(res["_body"].contains("error")) << uri << " should not match the template";
    EXPECT_EQ(res["_body"]["error"]["code"],
              static_cast<int>(error_code::invalid_params)) << uri;
    const std::string msg = res["_body"]["error"]["message"].get<std::string>();
    EXPECT_NE(msg.find("Resource not found"), std::string::npos) << uri << ": " << msg;
}

// The handler must receive captures percent-decoded: "a%2Fb" is the slash
// the client meant, and "%41" is "A". The encoding is transparent here.
TEST_F(ServerTest, ResourceTemplateCapturesArePercentDecoded) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 80}, {"method", "resources/read"},
                {"params", {{"uri", "test://items/a%2Fb"}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto contents = res["_body"]["result"]["contents"];
    ASSERT_FALSE(contents.empty());
    EXPECT_EQ(contents[0]["text"], "{\"id\":\"a/b\"}");

    json req2 = {{"jsonrpc", "2.0"}, {"id", 81}, {"method", "resources/read"},
                 {"params", {{"uri", "test://items/%41%42"}}}};
    auto res2 = mcp_post(*cli_, "/mcp", req2, sid);
    auto contents2 = res2["_body"]["result"]["contents"];
    ASSERT_FALSE(contents2.empty());
    EXPECT_EQ(contents2[0]["text"], "{\"id\":\"AB\"}");
}

// A decoded capture containing dot segments could walk a handler out of the
// template's own subtree, so the URI must not match at all. The answer stays
// the plain "Resource not found" the unmatched path already gives.
TEST_F(ServerTest, ResourceTemplateCapturesWithDotSegmentsRefused) {
    auto [sid, _] = mcp_initialize(*cli_);
    const std::vector<std::string> uris = {
        "test://items/..",         // capture is exactly a dot segment
        "test://items/../x",       // starts with ../
        "test://items/x/..",       // ends with /..
        "test://items/x/../y",     // contains /../
        "test://items/%2e%2e",     // .. spelled in percent encoding
        "test://items/%2E%2E%2Fx", // ../x spelled in mixed-case encoding
        "test://items/x%5C..%5Cy", // middle .. with backslash separators
        "test://items/x%2F..%5Cy", // middle .. with mixed separators
    };
    int id = 90;
    for (const auto& uri : uris) {
        expect_resource_read_refused(*cli_, sid, uri, id++);
    }
}

// Control characters in a decoded capture are refused the same way: a
// handler must never receive bytes it cannot log or display safely. The
// backslash forms arrive percent-encoded so the request target stays plain.
TEST_F(ServerTest, ResourceTemplateCapturesWithControlCharsRefused) {
    auto [sid, _] = mcp_initialize(*cli_);
    const std::vector<std::string> uris = {
        "test://items/%00",     // NUL
        "test://items/a%0Ab",   // newline inside the capture
        "test://items/a%7Fb",   // DEL
        "test://items/..%5Cx",  // decodes to ..\x: leading backslash form
        "test://items/x%5C..",  // decodes to x\..: trailing backslash form
    };
    int id = 96;
    for (const auto& uri : uris) {
        expect_resource_read_refused(*cli_, sid, uri, id++);
    }
}

// A percent escape that is not two hex digits is malformed input, not a
// capture: the URI must not match instead of matching with the raw text.
TEST_F(ServerTest, ResourceTemplateMalformedEscapesRefused) {
    auto [sid, _] = mcp_initialize(*cli_);
    const std::vector<std::string> uris = {
        "test://items/a%zzb",  // not hex digits
        "test://items/%4",     // truncated escape
        "test://items/%",      // lone percent sign
        "test://items/%2",     // truncated escape
    };
    int id = 101;
    for (const auto& uri : uris) {
        expect_resource_read_refused(*cli_, sid, uri, id++);
    }
}

// Registration is the first line of defense: a template whose variables run
// together, that never closes, or that names nothing cannot be told apart on
// a URI, so it is refused before it can shadow requests.
TEST(ResourceTemplateRegistration, RejectsMalformedTemplates) {
    server::configuration conf;
    conf.host = "127.0.0.1";
    conf.port = next_port();
    conf.name = "TemplateRegistration";
    conf.version = "1.0.0";
    server srv(conf);

    const auto ok_handler =
        [](const std::string&, const std::map<std::string, std::string>&,
           const std::string&) { return json::object(); };

    for (const std::string& tmpl : {"{a}{b}", "{a", "{}"}) {
        EXPECT_THROW(srv.register_resource_template(tmpl, "n", "text/plain", "d",
                                                    ok_handler),
                     std::invalid_argument)
            << "template should be refused: " << tmpl;
    }
    // A well-formed multi-variable template still registers.
    EXPECT_NO_THROW(srv.register_resource_template("{a}x{b}", "n", "text/plain", "d",
                                                   ok_handler));
}

// ===========================================================================
// Logging Protocol
// ===========================================================================

TEST_F(ServerTest, LoggingSetLevel) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 30}, {"method", "logging/setLevel"},
                {"params", {{"level", "debug"}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    EXPECT_EQ(res["_status"], 200);
    EXPECT_EQ(res["_body"]["result"], json::object());
}

TEST_F(ServerTest, BroadcastLog) {
    auto [sid, _] = mcp_initialize(*cli_);
    // Set level to debug so all messages pass
    json req = {{"jsonrpc", "2.0"}, {"id", 31}, {"method", "logging/setLevel"},
                {"params", {{"level", "debug"}}}};
    mcp_post(*cli_, "/mcp", req, sid);

    // broadcast_log shouldn't crash
    EXPECT_NO_THROW(srv_->broadcast_log("info", "test", "Hello from test"));
}

// ===========================================================================
// Prompts via Streamable HTTP
// ===========================================================================

TEST_F(ServerTest, PromptsList) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 40}, {"method", "prompts/list"},
                {"params", json::object()}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto prompts = res["_body"]["result"]["prompts"];
    ASSERT_EQ(prompts.size(), 1);
    EXPECT_EQ(prompts[0]["name"], "greet");
    EXPECT_TRUE(prompts[0].contains("arguments"));
}

TEST_F(ServerTest, PromptsGet) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 41}, {"method", "prompts/get"},
                {"params", {{"name", "greet"}, {"arguments", {{"name", "Alice"}}}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    auto messages = res["_body"]["result"]["messages"];
    ASSERT_FALSE(messages.empty());
    EXPECT_EQ(messages[0]["role"], "user");
}

TEST_F(ServerTest, PromptsGetNotFound) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 42}, {"method", "prompts/get"},
                {"params", {{"name", "nonexistent"}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    EXPECT_TRUE(res["_body"].contains("error"));
}

// ===========================================================================
// CORS Headers
// ===========================================================================

TEST_F(ServerTest, CorsPreflightHeaders) {
    // A preflight from an allowed loopback Origin gets the full CORS set,
    // with the Origin reflected.
    httplib::Headers h = {{"Origin", "http://localhost:5173"}};
    auto res = cli_->Options("/mcp", h);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 204);
    EXPECT_EQ(res->get_header_value("Access-Control-Allow-Origin"), "http://localhost:5173");
    EXPECT_EQ(res->get_header_value("Vary"), "Origin");
    EXPECT_TRUE(res->has_header("Access-Control-Allow-Methods"));
    EXPECT_TRUE(res->has_header("Access-Control-Allow-Headers"));
    EXPECT_TRUE(res->has_header("Access-Control-Expose-Headers"));

    std::string expose = res->get_header_value("Access-Control-Expose-Headers");
    EXPECT_NE(expose.find("Mcp-Session-Id"), std::string::npos);

    // Without an Origin there is no browser to serve: no CORS headers.
    auto plain = cli_->Options("/mcp");
    ASSERT_TRUE(plain);
    EXPECT_EQ(plain->status, 204);
    EXPECT_FALSE(plain->has_header("Access-Control-Allow-Origin"));
    EXPECT_FALSE(plain->has_header("Access-Control-Allow-Methods"));
    EXPECT_FALSE(plain->has_header("Access-Control-Allow-Headers"));
    EXPECT_FALSE(plain->has_header("Access-Control-Expose-Headers"));
}

TEST_F(ServerTest, StreamableHttpGetSendsInitialBytesImmediately) {
    auto [sid, _] = mcp_initialize(*cli_);
    ASSERT_FALSE(sid.empty());

    std::atomic<bool> got_data{false};
    auto sse_cli = std::make_unique<httplib::Client>("127.0.0.1", port_);
    sse_cli->set_read_timeout(2);

    httplib::Headers headers;
    headers.emplace("Accept", "text/event-stream");
    headers.emplace("Mcp-Session-Id", sid);

    std::thread t([&] {
        sse_cli->Get("/mcp", headers, [&](const char* data, size_t len) {
            if (len > 0) {
                got_data.store(true);
            }
            return false; // close after the initial SSE bytes
        });
    });
    t.join();

    EXPECT_TRUE(got_data.load());
}

// ===========================================================================
// Legacy SSE Transport
// ===========================================================================

TEST_F(ServerTest, SseEndpointReturnsEventStream) {
    // Verify the SSE endpoint accepts connections and sends the endpoint event.
    std::atomic<bool> got_data{false};
    auto sse_cli = std::make_unique<httplib::Client>("127.0.0.1", port_);
    sse_cli->set_read_timeout(2);
    std::thread t([&] {
        sse_cli->Get("/sse", [&](const char* data, size_t len) {
            if (len > 0) got_data.store(true);
            return false; // close after first chunk
        });
    });
    t.join();
    EXPECT_TRUE(got_data.load());
}

namespace {

// Accumulates what a legacy /sse connection pushes back, so a test can read
// the answers the legacy transport sends over the stream. The reader thread
// ends when the connection closes; request_stop makes the receiver return
// false on the next chunk, and one more server event then closes it.
class sse_capture {
public:
    explicit sse_capture(int port) : cli_("127.0.0.1", port) {
        // Keepalives arrive every few seconds; the timeout is a backstop so
        // a stuck reader cannot outlive the test by much.
        cli_.set_read_timeout(10);
    }

    ~sse_capture() {
        request_stop();
        if (reader_.joinable()) reader_.join();
    }

    void start() {
        reader_ = std::thread([this]() {
            cli_.Get("/sse", [this](const char* data, size_t len) -> bool {
                std::lock_guard<std::mutex> lock(mtx_);
                buf_.append(data, len);
                return !done_.load();
            });
        });
    }

    // Waits until the stream holds the marker; false on timeout.
    bool wait_for(const std::string& marker, int timeout_ms) {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            if (contains(marker)) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
        }
        return contains(marker);
    }

    // The data payload of the first frame containing the marker, or "".
    std::string frame_with(const std::string& marker) {
        std::lock_guard<std::mutex> lock(mtx_);
        size_t pos = 0;
        while (pos < buf_.size()) {
            const size_t frame_end = buf_.find("\r\n\r\n", pos);
            if (frame_end == std::string::npos) return "";
            const std::string frame = buf_.substr(pos, frame_end - pos);
            pos = frame_end + 4;
            if (frame.find(marker) == std::string::npos) continue;
            const size_t data_at = frame.find("data: ");
            if (data_at == std::string::npos) return "";
            return frame.substr(data_at + 6);
        }
        return "";
    }

    void request_stop() { done_.store(true); }

private:
    bool contains(const std::string& marker) {
        std::lock_guard<std::mutex> lock(mtx_);
        return buf_.find(marker) != std::string::npos;
    }

    httplib::Client cli_;
    std::thread reader_;
    std::mutex mtx_;
    std::string buf_;
    std::atomic<bool> done_{false};
};

// Reads the session id out of the endpoint event's data payload.
std::string sse_session_id(const std::string& endpoint_frame) {
    const size_t sid_at = endpoint_frame.find("session_id=");
    if (sid_at == std::string::npos) return "";
    std::string sid = endpoint_frame.substr(sid_at + std::string("session_id=").size());
    const size_t sid_end = sid.find_first_of("\r\n");
    if (sid_end != std::string::npos) sid = sid.substr(0, sid_end);
    return sid;
}

json legacy_initialize_request(int id, const std::string& client_name,
                               const std::string& client_version) {
    return {{"jsonrpc", "2.0"}, {"id", id}, {"method", "initialize"},
            {"params", {{"protocolVersion", MCP_VERSION},
                        {"clientInfo", {{"name", client_name},
                                        {"version", client_version}}},
                        {"capabilities", json::object()}}}};
}

}  // namespace

// The legacy transport routes initialize into process_request, which used to
// run handle_initialize again on an already initialized session and
// overwrite its client info and negotiated version. The second initialize
// must be refused with a JSON-RPC error on the stream, and the session must
// keep the first client's identity.
TEST_F(ServerTest, LegacyReInitializeIsRefused) {
    sse_capture stream(port_);
    stream.start();

    // The endpoint event carries the session id the POSTs must use.
    ASSERT_TRUE(stream.wait_for("event: endpoint", 2000));
    const std::string sid = sse_session_id(stream.frame_with("event: endpoint"));
    ASSERT_FALSE(sid.empty());

    const auto post_legacy = [&](const json& body) {
        return mcp_post_text(*cli_, "/message?session_id=" + sid, body.dump());
    };

    ASSERT_EQ(post_legacy(legacy_initialize_request(1, "FirstClient", "1.0"))["_status"],
              202);
    ASSERT_TRUE(stream.wait_for("serverInfo", 2000))
        << "the initialize answer should arrive on the stream";

    json initialized = {{"jsonrpc", "2.0"},
                        {"method", "notifications/initialized"}};
    ASSERT_EQ(post_legacy(initialized)["_status"], 202);

    // A second initialize with a different client must be refused.
    ASSERT_EQ(post_legacy(legacy_initialize_request(3, "SecondClient", "2.0"))["_status"],
              202);
    ASSERT_TRUE(stream.wait_for("Session already initialized", 3000))
        << "the refusal should arrive on the stream";

    const std::string frame = stream.frame_with("Session already initialized");
    json answer;
    ASSERT_NO_THROW(answer = json::parse(frame)) << frame;
    EXPECT_EQ(answer["error"]["code"], static_cast<int>(error_code::invalid_request));
    EXPECT_EQ(answer["error"]["message"], "Session already initialized");
    EXPECT_EQ(answer["id"], 3);

    // The session still belongs to the first client.
    bool found = false;
    for (const auto& info : srv_->get_sessions()) {
        if (info.session_id == sid) {
            found = true;
            EXPECT_EQ(info.client_name, "FirstClient");
            EXPECT_EQ(info.protocol_version, MCP_VERSION);
        }
    }
    EXPECT_TRUE(found) << "the session should still exist";

    // One more request gives the reader a chunk to notice the stop on.
    stream.request_stop();
    json ping = {{"jsonrpc", "2.0"}, {"id", 99}, {"method", "ping"}};
    post_legacy(ping);
}

// The re-init refusal cannot wait for notifications/initialized: a legacy
// session exists before its first initialize, so the client entry
// handle_initialize writes is the signal. A session that initialized but
// never sent the notification must be refused too.
TEST_F(ServerTest, LegacyReInitializeWithoutInitializedNotificationIsRefused) {
    sse_capture stream(port_);
    stream.start();

    ASSERT_TRUE(stream.wait_for("event: endpoint", 2000));
    const std::string sid = sse_session_id(stream.frame_with("event: endpoint"));
    ASSERT_FALSE(sid.empty());

    const auto post_legacy = [&](const json& body) {
        return mcp_post_text(*cli_, "/message?session_id=" + sid, body.dump());
    };

    ASSERT_EQ(post_legacy(legacy_initialize_request(1, "FirstClient", "1.0"))["_status"],
              202);
    ASSERT_TRUE(stream.wait_for("serverInfo", 2000))
        << "the initialize answer should arrive on the stream";

    // No notifications/initialized here: the session is still uninitialized
    // when the second initialize arrives.

    ASSERT_EQ(post_legacy(legacy_initialize_request(3, "SecondClient", "2.0"))["_status"],
              202);
    ASSERT_TRUE(stream.wait_for("Session already initialized", 3000))
        << "the refusal should arrive on the stream";

    const std::string frame = stream.frame_with("Session already initialized");
    json answer;
    ASSERT_NO_THROW(answer = json::parse(frame)) << frame;
    EXPECT_EQ(answer["error"]["code"], static_cast<int>(error_code::invalid_request));
    EXPECT_EQ(answer["id"], 3);

    bool found = false;
    for (const auto& info : srv_->get_sessions()) {
        if (info.session_id == sid) {
            found = true;
            EXPECT_EQ(info.client_name, "FirstClient");
            EXPECT_EQ(info.protocol_version, MCP_VERSION);
        }
    }
    EXPECT_TRUE(found) << "the session should still exist";

    stream.request_stop();
    json ping = {{"jsonrpc", "2.0"}, {"id", 99}, {"method", "ping"}};
    post_legacy(ping);
}

TEST(LegacySseTransport, CanBeDisabled) {
    int port = next_port();
    server::configuration conf;
    conf.host = "127.0.0.1";
    conf.port = port;
    conf.enable_legacy_sse_transport = false;
    server srv(conf);
    srv.start(false);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    httplib::Client cli("127.0.0.1", port);
    cli.set_connection_timeout(2);
    cli.set_read_timeout(2);

    auto sse = cli.Get("/sse");
    ASSERT_TRUE(sse);
    EXPECT_EQ(sse->status, 404);

    auto message = cli.Post("/message?session_id=missing", "{}", "application/json");
    ASSERT_TRUE(message);
    EXPECT_EQ(message->status, 404);

    srv.stop();
}

TEST(LegacySseTransport, DisabledByDefault) {
    int port = next_port();
    server::configuration conf;
    conf.host = "127.0.0.1";
    conf.port = port;
    // Nothing else set: the legacy transport is off by default now.
    server srv(conf);
    srv.start(false);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    httplib::Client cli("127.0.0.1", port);
    cli.set_connection_timeout(2);
    cli.set_read_timeout(2);

    auto sse = cli.Get("/sse");
    ASSERT_TRUE(sse);
    EXPECT_EQ(sse->status, 404);

    auto message = cli.Post("/message?session_id=missing", "{}", "application/json");
    ASSERT_TRUE(message);
    EXPECT_EQ(message->status, 404);

    srv.stop();
}

// ===========================================================================
// Configuration Defaults
// ===========================================================================

TEST(ConfigurationDefaults, SecureValues) {
    // The CMake defaults (MCP_MAX_SESSIONS, MCP_SESSION_TIMEOUT) feed the
    // configuration struct through macros; a change to either default has
    // to be deliberate, and this test is where it shows up.
    server::configuration conf;
    EXPECT_EQ(conf.max_sessions, 64u);
    EXPECT_EQ(conf.session_timeout, 300u);
}

// ===========================================================================
// Progress & Cancellation
// ===========================================================================

TEST_F(ServerTest, CancellationTracking) {
    auto [sid, _] = mcp_initialize(*cli_);

    // Send a cancellation notification for request ID 42
    json cancel = {{"jsonrpc", "2.0"}, {"method", "notifications/cancelled"},
                   {"params", {{"requestId", 42}, {"reason", "User abort"}}}};
    auto res = mcp_post(*cli_, "/mcp", cancel, sid);
    EXPECT_EQ(res["_status"], 202);

    // Request 42 is not running, so the cancel is ignored. Cancelling a
    // running request: LifecycleTest.CancelMarksOnlyRunningRequests.
    EXPECT_FALSE(srv_->is_cancelled(42, sid));
    EXPECT_FALSE(srv_->is_cancelled(99, sid));
}

TEST_F(ServerTest, SendProgress) {
    auto [sid, _] = mcp_initialize(*cli_);
    // Just verify send_progress doesn't crash — actual delivery requires SSE stream
    EXPECT_NO_THROW(srv_->send_progress(sid, "token-abc", 50, 100, "Half done"));
}

// ===========================================================================
// SSE Client Integration (uses sse_client class)
// ===========================================================================

class SseClientTest : public ::testing::Test {
protected:
    void SetUp() override {
        port_ = next_port();
        server::configuration conf;
        conf.host = "127.0.0.1";
        conf.port = port_;
        conf.name = "SseTestServer";
        conf.version = "1.0.0";
        // sse_client speaks the legacy HTTP+SSE transport, off by default.
        conf.enable_legacy_sse_transport = true;

        srv_ = std::make_unique<server>(conf);
        srv_->set_capabilities({{"tools", {{"listChanged", true}}}});

        auto t = tool_builder("greet")
            .with_description("Greet")
            .with_string_param("name", "Name")
            .build();
        srv_->register_tool(t, [](const json& args, const std::string&) -> json {
            return json::array({{{"type", "text"},
                                 {"text", "Hi " + args.value("name", "world")}}});
        });

        ASSERT_TRUE(srv_->start(false));

        std::string url = "http://127.0.0.1:" + std::to_string(port_);
        client_ = std::make_unique<sse_client>(url);
    }

    void TearDown() override {
        client_.reset();
        if (srv_) srv_->stop();
        srv_.reset();
    }

    int port_;
    std::unique_ptr<server> srv_;
    std::unique_ptr<sse_client> client_;
};

TEST_F(SseClientTest, InitializeAndPing) {
    ASSERT_TRUE(client_->initialize("TestClient", "1.0.0"));
    EXPECT_TRUE(client_->ping());
}

TEST_F(SseClientTest, GetTools) {
    ASSERT_TRUE(client_->initialize("TestClient", "1.0.0"));
    auto tools = client_->get_tools();
    ASSERT_EQ(tools.size(), 1);
    EXPECT_EQ(tools[0].name, "greet");
}

TEST_F(SseClientTest, CallTool) {
    ASSERT_TRUE(client_->initialize("TestClient", "1.0.0"));
    json result = client_->call_tool("greet", {{"name", "Alice"}});
    EXPECT_EQ(result["content"][0]["text"], "Hi Alice");
}

TEST_F(SseClientTest, ServerCapabilities) {
    ASSERT_TRUE(client_->initialize("TestClient", "1.0.0"));
    json caps = client_->get_server_capabilities();
    EXPECT_TRUE(caps.contains("tools"));
}

// ===========================================================================
// Session Limits
// ===========================================================================

TEST_F(ServerTest, SessionLimitEnforced) {
    // The fixture pins max_sessions to 10. Fill them up via Streamable HTTP.
    std::vector<std::string> sessions;
    for (int i = 0; i < 10; i++) {
        auto [sid, body] = mcp_initialize(*cli_);
        if (!sid.empty()) sessions.push_back(sid);
    }
    ASSERT_EQ(sessions.size(), 10);

    // 11th should be rejected with 503
    json init_req = {
        {"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
        {"params", {
            {"protocolVersion", MCP_VERSION},
            {"clientInfo", {{"name", "Overflow"}, {"version", "1.0"}}},
            {"capabilities", json::object()}
        }}
    };
    auto res = mcp_post(*cli_, "/mcp", init_req);
    EXPECT_EQ(res["_status"], 503);

    // Clean up: delete sessions so other tests aren't affected
    for (const auto& sid : sessions) {
        httplib::Headers headers;
        headers.emplace("Mcp-Session-Id", sid);
        cli_->Delete("/mcp", headers);
    }
}

// ===========================================================================
// Method Not Found
// ===========================================================================

TEST_F(ServerTest, MethodNotFound) {
    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 99}, {"method", "nonexistent/method"},
                {"params", json::object()}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    EXPECT_TRUE(res["_body"].contains("error"));
    EXPECT_EQ(res["_body"]["error"]["code"],
              static_cast<int>(error_code::method_not_found));
}

// ===========================================================================
// Broadcast Notification
// ===========================================================================

TEST_F(ServerTest, BroadcastNotification) {
    auto [sid, _] = mcp_initialize(*cli_);
    ASSERT_FALSE(sid.empty());

    auto sessions = srv_->get_active_sessions();
    EXPECT_GE(sessions.size(), 1);

    // Just verify it doesn't crash — actual delivery requires SSE stream
    auto notif = request::create_notification("test_event", {{"data", "hello"}});
    EXPECT_NO_THROW(srv_->broadcast_notification(notif));
}

// ===========================================================================
// resource_manager: callbacks must not run under the manager's mutex,
// so reentrant subscribe/unsubscribe/notify don't self-deadlock.
// ===========================================================================

// Helper: run `fn` on a background thread. If it doesn't finish within
// `timeout`, detach it (leaking the thread) and return false. Used to test
// for deadlocks without hanging the whole suite. NOTE: detached deadlocked
// threads hold whatever locks they were stuck on, so subsequent tests in
// the same process that touch the same locks may be affected. Acceptable
// here because these regression tests verify the fix is in place; if they
// fail, the suite is already in a degraded state and needs developer
// attention regardless.
static bool run_with_timeout(std::function<void()> fn,
                             std::chrono::milliseconds timeout) {
    auto done = std::make_shared<std::atomic<bool>>(false);
    std::thread t([fn = std::move(fn), done]() {
        fn();
        done->store(true);
    });
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!done->load() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    if (done->load()) {
        t.join();
        return true;
    }
    t.detach();
    return false;
}

TEST(ResourceManagerReentrancy, CallbackCanUnsubscribeWithoutDeadlocking) {
    // Regression: notify_resource_changed() used to invoke subscriber
    // callbacks while holding g_resource_manager_mutex. Any callback that
    // touched the manager (subscribe/unsubscribe/list_resources/get_resource)
    // would re-lock the same non-recursive mutex and hard-deadlock.
    auto& mgr = resource_manager::instance();

    auto res = std::make_shared<text_resource>(
        "test://reentry-unsub", "reentry-unsub", "text/plain");
    res->set_text("ok");
    mgr.register_resource(res);

    int sub_id = -1;
    std::atomic<bool> called{false};
    sub_id = mgr.subscribe(
        "test://reentry-unsub",
        [&](const std::string&) {
            called.store(true);
            mgr.unsubscribe(sub_id);  // would deadlock without the fix
        });

    bool finished = run_with_timeout(
        [&]() { mgr.notify_resource_changed("test://reentry-unsub"); },
        std::chrono::seconds(2));

    ASSERT_TRUE(finished)
        << "notify_resource_changed deadlocks when callback re-enters manager";
    EXPECT_TRUE(called.load());
    mgr.unregister_resource("test://reentry-unsub");
}

TEST(ResourceManagerReentrancy, CallbackCanListResourcesWithoutDeadlocking) {
    auto& mgr = resource_manager::instance();
    auto res = std::make_shared<text_resource>(
        "test://reentry-list", "reentry-list", "text/plain");
    res->set_text("ok");
    mgr.register_resource(res);

    std::atomic<bool> called{false};
    int sub_id = mgr.subscribe(
        "test://reentry-list",
        [&](const std::string&) {
            called.store(true);
            (void)mgr.list_resources();  // would deadlock without the fix
        });

    bool finished = run_with_timeout(
        [&]() { mgr.notify_resource_changed("test://reentry-list"); },
        std::chrono::seconds(2));

    ASSERT_TRUE(finished)
        << "notify_resource_changed deadlocks when callback calls list_resources";
    EXPECT_TRUE(called.load());

    mgr.unsubscribe(sub_id);
    mgr.unregister_resource("test://reentry-list");
}

// ===========================================================================
// event_dispatcher: queued events are delivered in order
// ===========================================================================
//
// Regression for the lost-event race fixed by the queue-based dispatcher.
// The pre-fix dispatcher had a single std::string slot plus an id_/cid_
// equality predicate: two send_event() calls between consume cycles would
// (a) overwrite the first message in the slot, and (b) skip cid_ past the
// consumer's snapshot, stranding wait_event() until keepalive timeout.
// Practical impact: large/slow tool responses (e.g. 80KB add_stage payload)
// raced with the 5-second heartbeat thread and never reached the client —
// the SSE channel just kept emitting heartbeats forever.

TEST(EventDispatcher, DeliversAllQueuedEventsInOrder) {
    event_dispatcher dispatcher;

    // Enqueue three events before any consumer runs. Pre-fix this would
    // leave only the third in the slot and strand wait_event waiting for
    // a stale id snapshot.
    EXPECT_TRUE(dispatcher.send_event("event-1"));
    EXPECT_TRUE(dispatcher.send_event("event-2"));
    EXPECT_TRUE(dispatcher.send_event("event-3"));

    std::string out;
    httplib::DataSink sink;
    sink.write = [&out](const char* data, size_t len) {
        out.append(data, len);
        return true;
    };
    sink.is_writable = [] { return true; };
    sink.done = [] {};
    sink.done_with_trailer = [](const httplib::Headers&) {};

    EXPECT_TRUE(dispatcher.wait_event(&sink, std::chrono::milliseconds(50)));
    EXPECT_EQ(out, "event-1");
    out.clear();

    EXPECT_TRUE(dispatcher.wait_event(&sink, std::chrono::milliseconds(50)));
    EXPECT_EQ(out, "event-2");
    out.clear();

    EXPECT_TRUE(dispatcher.wait_event(&sink, std::chrono::milliseconds(50)));
    EXPECT_EQ(out, "event-3");
}

TEST(EventDispatcher, ConcurrentSendersDoNotLoseEvents) {
    // Reproduces the heartbeat-vs-tool-response race. Two threads emit
    // distinct messages while a single consumer drains them. Pre-fix the
    // strict cid_ == id predicate stranded the consumer when the second
    // sender ran between the consumer's wakeup and lock acquisition;
    // here we expect EVERY message from both senders to reach the sink.
    event_dispatcher dispatcher;

    constexpr int N = 50;
    std::atomic<int> heartbeats_sent{0};
    std::atomic<int> responses_sent{0};

    std::thread hb([&] {
        for (int i = 0; i < N; ++i) {
            if (dispatcher.send_event("hb-" + std::to_string(i))) {
                ++heartbeats_sent;
            }
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    });
    std::thread resp([&] {
        for (int i = 0; i < N; ++i) {
            if (dispatcher.send_event("resp-" + std::to_string(i))) {
                ++responses_sent;
            }
            std::this_thread::sleep_for(std::chrono::microseconds(150));
        }
    });

    hb.join();
    resp.join();

    std::string out;
    httplib::DataSink sink;
    sink.write = [&out](const char* data, size_t len) {
        out.append(data, len);
        return true;
    };
    sink.is_writable = [] { return true; };
    sink.done = [] {};
    sink.done_with_trailer = [](const httplib::Headers&) {};

    int consumed = 0;
    while (consumed < heartbeats_sent + responses_sent) {
        std::string before = out;
        if (!dispatcher.wait_event(&sink, std::chrono::milliseconds(50))) {
            break;
        }
        if (out.size() > before.size()) {
            ++consumed;
        }
    }

    EXPECT_EQ(heartbeats_sent.load(), N);
    EXPECT_EQ(responses_sent.load(), N);
    EXPECT_EQ(consumed, 2 * N);

    // Every message body must appear exactly once in the sink output.
    for (int i = 0; i < N; ++i) {
        EXPECT_NE(out.find("hb-" + std::to_string(i)), std::string::npos)
            << "lost hb-" << i;
        EXPECT_NE(out.find("resp-" + std::to_string(i)), std::string::npos)
            << "lost resp-" << i;
    }
}

TEST(EventDispatcher, OverflowReturnsFalseRatherThanBlocking) {
    // The bounded queue caps memory growth if a consumer stalls. Past the
    // cap, send_event returns false so the caller can detect a wedged
    // connection rather than silently dropping or growing unbounded.
    event_dispatcher dispatcher;

    size_t sent = 0;
    while (dispatcher.send_event("x") && sent < event_dispatcher::MAX_QUEUED_EVENTS + 10) {
        ++sent;
    }
    EXPECT_EQ(sent, event_dispatcher::MAX_QUEUED_EVENTS);

    // After overflow, further sends still fail until the consumer drains.
    EXPECT_FALSE(dispatcher.send_event("y"));

    std::string out;
    httplib::DataSink sink;
    sink.write = [&out](const char* data, size_t len) {
        out.append(data, len);
        return true;
    };
    sink.is_writable = [] { return true; };
    sink.done = [] {};
    sink.done_with_trailer = [](const httplib::Headers&) {};
    EXPECT_TRUE(dispatcher.wait_event(&sink, std::chrono::milliseconds(50)));

    // One slot freed — next send succeeds.
    EXPECT_TRUE(dispatcher.send_event("y"));
}

// Streamable HTTP GET streams are reconnectable: an event whose write failed
// must reach the client's next stream rather than vanish with the dead one.
TEST(EventDispatcher, ReconnectableStreamKeepsEventWhoseWriteFailed) {
    event_dispatcher dispatcher;
    ASSERT_TRUE(dispatcher.send_event("event-1"));

    httplib::DataSink dead;
    dead.write = [](const char*, size_t) { return false; };
    dead.is_writable = [] { return false; };
    EXPECT_FALSE(dispatcher.wait_event(&dead, std::chrono::milliseconds(50),
                                       dispatcher.attach_stream()));
    EXPECT_FALSE(dispatcher.is_closed());

    std::string out;
    httplib::DataSink live;
    live.write = [&out](const char* data, size_t len) {
        out.append(data, len);
        return true;
    };
    live.is_writable = [] { return true; };
    EXPECT_TRUE(dispatcher.wait_event(&live, std::chrono::milliseconds(50),
                                      dispatcher.attach_stream()));
    EXPECT_EQ("event-1", out);
}

// A peer that vanished without a FIN leaves its GET writable for minutes. Once
// the client reconnects, that stale stream must stop taking its events.
TEST(EventDispatcher, NewerStreamSupersedesOlderStream) {
    event_dispatcher dispatcher;
    std::string stale_out;
    httplib::DataSink stale;
    stale.write = [&stale_out](const char* data, size_t len) {
        stale_out.append(data, len);
        return true;
    };
    stale.is_writable = [] { return true; };
    const auto first = dispatcher.attach_stream();
    auto parked = std::async(std::launch::async, [&] {
        return dispatcher.wait_event(&stale, std::chrono::seconds(5), first);
    });
    const auto second = dispatcher.attach_stream();
    ASSERT_EQ(std::future_status::ready, parked.wait_for(std::chrono::seconds(1)));
    EXPECT_FALSE(parked.get());

    ASSERT_TRUE(dispatcher.send_event("event-1"));
    EXPECT_FALSE(dispatcher.wait_event(&stale, std::chrono::milliseconds(50), first));
    std::string out;
    httplib::DataSink live;
    live.write = [&out](const char* data, size_t len) {
        out.append(data, len);
        return true;
    };
    live.is_writable = [] { return true; };
    EXPECT_TRUE(dispatcher.wait_event(&live, std::chrono::milliseconds(50), second));
    EXPECT_EQ("event-1", out);
    EXPECT_TRUE(stale_out.empty());
}

// clientInfo is the only identity a client volunteers, and it arrives once at
// initialize. Discarding it leaves a server operator unable to tell their own
// tooling apart from a client they did not start -- which matters most when the
// transport has no authentication.
TEST_F(ServerTest, InitializeRetainsClientIdentity) {
    auto [sid, _] = mcp_initialize(*cli_);

    auto sessions = srv_->get_sessions();
    ASSERT_EQ(1u, sessions.size());
    EXPECT_EQ(sid, sessions[0].session_id);
    EXPECT_FALSE(sessions[0].client_name.empty()) << "clientInfo.name was discarded";
    EXPECT_FALSE(sessions[0].protocol_version.empty());
    EXPECT_GT(sessions[0].connected_at_unix, 0);
}

// A host tracking who is attached has register_session_cleanup for the way out
// but nothing for the way in, leaving it to poll get_sessions() to notice a
// connection. The handler must fire after the session is recorded, or a host
// that responds by reading get_sessions() would not find the client it was just
// told about.
TEST_F(ServerTest, SessionOpenHandlerFiresAfterTheSessionIsRecorded) {
    std::mutex seen_mutex;
    std::vector<std::string> opened;
    std::vector<size_t> visible_session_counts;

    srv_->register_session_open("test", [&](const std::string& session_id) {
        std::lock_guard<std::mutex> lock(seen_mutex);
        opened.push_back(session_id);
        visible_session_counts.push_back(srv_->get_sessions().size());
    });

    auto [sid, _] = mcp_initialize(*cli_);

    std::lock_guard<std::mutex> lock(seen_mutex);
    ASSERT_EQ(1u, opened.size()) << "handler should fire exactly once per session";
    EXPECT_EQ(sid, opened[0]);
    ASSERT_EQ(1u, visible_session_counts.size());
    EXPECT_EQ(1u, visible_session_counts[0])
        << "get_sessions() must already include the session being announced";
}

// The initialize request is the one request guaranteed to carry the peer
// address before the open hook publishes a client snapshot. Recording the
// address only on later requests leaves that first snapshot incomplete -- and
// legacy SSE sessions never refreshed it at all.
TEST_F(ServerTest, SessionOpenHandlerSeesTheInitializingPeerAddress) {
    std::string remote_at_open;

    srv_->register_session_open("test", [&](const std::string& session_id) {
        for (const auto& session : srv_->get_sessions()) {
            if (session.session_id == session_id) {
                remote_at_open = session.remote_addr;
            }
        }
    });

    mcp_initialize(*cli_);

    EXPECT_FALSE(remote_at_open.empty());
}

// Cleanup hooks are server-wide registrants, not per-session callbacks. Every
// registrant must receive the one session that is actually closing; passing
// each hook's registration key made a host either clean the wrong session or
// register one hook per session and clean every client on any disconnect.
TEST_F(ServerTest, CleanupHandlersReceiveOnlyTheClosingSessionId) {
    auto [sid_a, _a] = mcp_initialize(*cli_);

    httplib::Client second("127.0.0.1", port_);
    auto [sid_b, _b] = mcp_initialize(second);
    ASSERT_NE(sid_a, sid_b);

    std::vector<std::string> first_seen;
    std::vector<std::string> second_seen;
    srv_->register_session_cleanup(
        "first", [&](const std::string& session_id) { first_seen.push_back(session_id); });
    srv_->register_session_cleanup(
        "second", [&](const std::string& session_id) { second_seen.push_back(session_id); });

    httplib::Headers headers;
    headers.emplace("Mcp-Session-Id", sid_a);
    auto deleted = cli_->Delete("/mcp", headers);
    ASSERT_TRUE(deleted);
    ASSERT_EQ(200, deleted->status);

    EXPECT_EQ(std::vector<std::string>{sid_a}, first_seen);
    EXPECT_EQ(std::vector<std::string>{sid_a}, second_seen);

    const auto remaining = srv_->get_sessions();
    ASSERT_EQ(1u, remaining.size());
    EXPECT_EQ(sid_b, remaining.front().session_id);
    auto deleted_b = cli_->Delete("/mcp", httplib::Headers{{"Mcp-Session-Id", sid_b}});
    ASSERT_TRUE(deleted_b);
    EXPECT_EQ(200, deleted_b->status);
    EXPECT_EQ((std::vector<std::string>{sid_a, sid_b}), first_seen);
    EXPECT_EQ(first_seen, second_seen);
}

// Re-registering under the same key replaces, matching register_session_cleanup.
// Without this a host that restarts its bookkeeping would stack duplicate
// handlers and emit one event per registration.
TEST_F(ServerTest, SessionOpenHandlerKeyReplacesRatherThanAccumulates) {
    std::mutex seen_mutex;
    int first_calls = 0;
    int second_calls = 0;

    srv_->register_session_open("test", [&](const std::string&) {
        std::lock_guard<std::mutex> lock(seen_mutex);
        ++first_calls;
    });
    srv_->register_session_open("test", [&](const std::string&) {
        std::lock_guard<std::mutex> lock(seen_mutex);
        ++second_calls;
    });

    mcp_initialize(*cli_);

    std::lock_guard<std::mutex> lock(seen_mutex);
    EXPECT_EQ(0, first_calls) << "replaced handler should not still fire";
    EXPECT_EQ(1, second_calls);
}

TEST_F(ServerTest, ToolCallsAreCountedPerSession) {
    tool counted;
    counted.name = "counted";
    counted.description = "Counts";
    counted.parameters_schema = {{"type", "object"}};
    srv_->register_tool(counted, [](const json&, const std::string&) -> json {
        return json::array({{{"type", "text"}, {"text", "ok"}}});
    });

    auto [sid, _] = mcp_initialize(*cli_);
    for (int i = 0; i < 3; ++i) {
        json request = {{"jsonrpc", "2.0"}, {"id", 80 + i}, {"method", "tools/call"},
                        {"params", {{"name", "counted"}, {"arguments", json::object()}}}};
        mcp_post(*cli_, "/mcp", request, sid);
    }

    auto sessions = srv_->get_sessions();
    ASSERT_EQ(1u, sessions.size());
    EXPECT_EQ(3u, sessions[0].tool_call_count);
    EXPECT_GT(sessions[0].last_seen_unix, 0);
}

// Sessions are tracked independently, so a status view can distinguish two
// clients rather than collapsing them.
//
// Not covered here: forgetting a session on disconnect. close_session is
// private and the timeout path is too slow for a unit test; the erase sits
// beside the other per-session cleanup, which is the same path those already
// exercise.
TEST_F(ServerTest, SessionsAreTrackedIndependently) {
    auto [sid_a, _a] = mcp_initialize(*cli_);

    httplib::Client second("localhost", port_);
    auto [sid_b, _b] = mcp_initialize(second);

    ASSERT_NE(sid_a, sid_b);
    auto sessions = srv_->get_sessions();
    ASSERT_EQ(2u, sessions.size());

    std::set<std::string> ids;
    for (const auto& s : sessions) {
        ids.insert(s.session_id);
    }
    EXPECT_EQ(1u, ids.count(sid_a));
    EXPECT_EQ(1u, ids.count(sid_b));
}

// ===========================================================================
// request_context: handlers that take a context instead of a session id
// ===========================================================================

TEST_F(ServerTest, ContextToolSeesSessionIdentityAndMeta) {
    request_context seen;
    auto probe = tool_builder("probe").with_description("Probe").build();
    srv_->register_tool(probe, [&seen](const json&, const request_context& ctx) -> json {
        seen = ctx;
        return json::array({{{"type", "text"}, {"text", "ok"}}});
    });

    auto [sid, _] = mcp_initialize(*cli_);
    json req = {{"jsonrpc", "2.0"}, {"id", 7}, {"method", "tools/call"},
                {"params", {{"name", "probe"},
                            {"arguments", json::object()},
                            {"_meta", {{"progressToken", "tok-1"}}}}}};
    auto res = mcp_post(*cli_, "/mcp", req, sid);
    // The progressToken in _meta makes this a streamed reply: the body is a
    // finished SSE stream whose last frame carries the final response. The
    // assertion intent below is unchanged from the inline-JSON days.
    EXPECT_EQ(res["_content_type"], "text/event-stream");
    const json final_frame = sse_final_frame(res);
    ASSERT_FALSE(final_frame.is_null()) << res.value("_body_raw", std::string());
    ASSERT_FALSE(final_frame["result"]["isError"].get<bool>());

    EXPECT_EQ(seen.session_id, sid);
    EXPECT_TRUE(seen.has_session());
    EXPECT_EQ(seen.protocol_version, MCP_VERSION);
    EXPECT_EQ(seen.client_name, "TestClient");
    EXPECT_EQ(seen.client_version, "1.0.0");
    EXPECT_TRUE(seen.client_capabilities.is_object());
    EXPECT_EQ(seen.log_level, "warning");
    EXPECT_EQ(seen.request_id, 7);
    EXPECT_EQ(seen.meta["progressToken"], "tok-1");
    EXPECT_FALSE(seen.remote_addr.empty());
}

TEST_F(ServerTest, ContextReflectsPerSessionLogLevel) {
    std::string seen_level;
    auto probe = tool_builder("probe").with_description("Probe").build();
    srv_->register_tool(probe, [&seen_level](const json&, const request_context& ctx) -> json {
        seen_level = ctx.log_level;
        return json::array();
    });

    auto [sid, _] = mcp_initialize(*cli_);
    json set_level = {{"jsonrpc", "2.0"}, {"id", 2}, {"method", "logging/setLevel"},
                      {"params", {{"level", "debug"}}}};
    mcp_post(*cli_, "/mcp", set_level, sid);
    json req = {{"jsonrpc", "2.0"}, {"id", 3}, {"method", "tools/call"},
                {"params", {{"name", "probe"}}}};
    mcp_post(*cli_, "/mcp", req, sid);
    EXPECT_EQ(seen_level, "debug");
}

TEST_F(ServerTest, LegacyAndContextHandlersCoexist) {
    auto legacy = tool_builder("legacy").with_description("Legacy").build();
    srv_->register_tool(legacy, [](const json&, const std::string& sid) -> json {
        return json::array({{{"type", "text"}, {"text", sid}}});
    });
    auto modern = tool_builder("modern").with_description("Modern").build();
    srv_->register_tool(modern, [](const json&, const request_context& ctx) -> json {
        return json::array({{{"type", "text"}, {"text", ctx.session_id}}});
    });

    auto [sid, _] = mcp_initialize(*cli_);
    for (const char* name : {"legacy", "modern"}) {
        json req = {{"jsonrpc", "2.0"}, {"id", 4}, {"method", "tools/call"},
                    {"params", {{"name", name}}}};
        auto res = mcp_post(*cli_, "/mcp", req, sid);
        EXPECT_EQ(res["_body"]["result"]["content"][0]["text"], sid) << name;
    }
}

TEST_F(ServerTest, ContextMethodAndPromptHandlers) {
    srv_->register_method("custom/whoami", [](const json&, const request_context& ctx) -> json {
        return {{"client", ctx.client_name}};
    });
    prompt p;
    p.name = "ctx_prompt";
    srv_->register_prompt(p, [](const json&, const request_context& ctx) -> json {
        return {{"messages", json::array({{{"role", "user"},
                 {"content", {{"type", "text"}, {"text", ctx.client_version}}}}})}};
    });

    auto [sid, _] = mcp_initialize(*cli_);
    json who = {{"jsonrpc", "2.0"}, {"id", 5}, {"method", "custom/whoami"}, {"params", json::object()}};
    EXPECT_EQ(mcp_post(*cli_, "/mcp", who, sid)["_body"]["result"]["client"], "TestClient");

    json get = {{"jsonrpc", "2.0"}, {"id", 6}, {"method", "prompts/get"},
                {"params", {{"name", "ctx_prompt"}}}};
    auto res = mcp_post(*cli_, "/mcp", get, sid);
    EXPECT_EQ(res["_body"]["result"]["messages"][0]["content"]["text"], "1.0.0");
}

TEST_F(ServerTest, IsSessionAliveTracksLifecycle) {
    EXPECT_FALSE(srv_->is_session_alive(""));
    EXPECT_FALSE(srv_->is_session_alive("nope"));
    auto [sid, _] = mcp_initialize(*cli_);
    EXPECT_TRUE(srv_->is_session_alive(sid));

    httplib::Headers headers = {{"Mcp-Session-Id", sid}};
    cli_->Delete("/mcp", headers);
    EXPECT_FALSE(srv_->is_session_alive(sid));
}

TEST_F(ServerTest, ContextSendHelpersRouteToSession) {
    // send_log / send_progress / is_cancelled on a context must behave exactly
    // like the session-id forms. Cancellation is the observable one without a
    // live stream. A request is only cancellable while it is still running --
    // once its handler returns it is forgotten -- so the test holds the handler
    // in flight, cancels, and observes from inside the handler.
    request_context seen;
    bool saw_uncancelled = false;
    bool saw_cancelled = false;
    bool context_form_agrees = false;
    std::promise<void> entered;
    std::promise<void> release;
    auto entered_future = entered.get_future();
    auto release_future = release.get_future();

    auto probe = tool_builder("probe").with_description("Probe").build();
    srv_->register_tool(probe, [&](const json&, const request_context& ctx) -> json {
        seen = ctx;
        // Must not throw for a session with no open stream
        srv_->send_log(ctx, "error", "test", {{"k", 1}});
        srv_->send_progress(ctx, "tok", 0.5, 1.0);
        saw_uncancelled = srv_->is_cancelled(ctx);
        entered.set_value();
        release_future.wait();
        saw_cancelled = srv_->is_cancelled(ctx);
        context_form_agrees =
            saw_cancelled == srv_->is_cancelled(ctx.request_id, ctx.session_id);
        return json::array();
    });

    auto [sid, _] = mcp_initialize(*cli_);

    // A dedicated client so the held request does not block the fixture's.
    httplib::Client holder("127.0.0.1", port_);
    holder.set_connection_timeout(2);
    holder.set_read_timeout(10);
    json req = {{"jsonrpc", "2.0"}, {"id", 9}, {"method", "tools/call"},
                {"params", {{"name", "probe"}}}};
    auto held = std::async(std::launch::async, [&] {
        return mcp_post(holder, "/mcp", req, sid);
    });
    const bool handler_running =
        entered_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready;

    // The cancel notification is processed inline on the HTTP thread while
    // request 9 is still in flight.
    json cancel = {{"jsonrpc", "2.0"}, {"method", "notifications/cancelled"},
                   {"params", {{"requestId", 9}}}};
    mcp_post(*cli_, "/mcp", cancel, sid);

    // Release last, and unconditionally: the held future's destructor blocks
    // until the handler returns, and the handler waits for this promise.
    release.set_value();
    ASSERT_TRUE(handler_running);

    auto res = held.get();
    ASSERT_FALSE(res["_body"]["result"]["isError"].get<bool>());
    EXPECT_EQ(seen.session_id, sid);
    EXPECT_FALSE(saw_uncancelled);
    EXPECT_TRUE(saw_cancelled);
    EXPECT_TRUE(context_form_agrees);
}

// The context carries the application's principal from the detailed auth
// handler -- the identity the session was bound to, never the derived binding
// key and never the token itself.
TEST(SessionPrincipal, ContextCarriesPrincipal) {
    PrincipalProbeServer s;
    std::string seen_principal = "unset";
    auto probe = tool_builder("probe").with_description("Probe").build();
    s.srv->register_tool(probe, [&](const json&, const request_context& ctx) -> json {
        seen_principal = ctx.principal;
        return json::array();
    });

    auto [sid, _] = mcp_initialize(*s.cli, "/mcp", bearer("tok-a"));
    json req = {{"jsonrpc", "2.0"}, {"id", 11}, {"method", "tools/call"},
                {"params", {{"name", "probe"}}}};
    auto res = mcp_post(*s.cli, "/mcp", req, sid, bearer("tok-a"));
    ASSERT_FALSE(res["_body"]["result"]["isError"].get<bool>());
    EXPECT_EQ(seen_principal, "alice");
    EXPECT_NE(seen_principal, "p:alice") << "the binding key leaked into the context";
    EXPECT_NE(seen_principal, "tok-a") << "the token leaked into the context";
}

// A session bound by the simple auth handler carries a raw token, not a
// principal: the context field stays empty rather than inventing one.
TEST(SessionPrincipal, ContextPrincipalEmptyForTokenBoundSession) {
    PrincipalProbeServer s(0, true, probe_auth::simple);
    std::string seen_principal = "unset";
    auto probe = tool_builder("probe").with_description("Probe").build();
    s.srv->register_tool(probe, [&](const json&, const request_context& ctx) -> json {
        seen_principal = ctx.principal;
        return json::array();
    });

    auto [sid, _] = mcp_initialize(*s.cli, "/mcp", bearer("good"));
    json req = {{"jsonrpc", "2.0"}, {"id", 12}, {"method", "tools/call"},
                {"params", {{"name", "probe"}}}};
    auto res = mcp_post(*s.cli, "/mcp", req, sid, bearer("good"));
    ASSERT_FALSE(res["_body"]["result"]["isError"].get<bool>());
    EXPECT_TRUE(seen_principal.empty());
}
