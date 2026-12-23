/**
 * @file mcp_mrtr_test.cpp
 * @brief Tests for multi-round-trip requests (2026-07-28).
 *
 * Most requests are driven through process_request via server_test_access, so
 * no transport is involved; the transport tests at the end use real HTTP on
 * 127.0.0.1 (ports from 10100) and the stdio pipe fixture. Every wait is
 * bounded.
 */

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <string>

#include "mcp_message.h"
#include "mcp_resource.h"
#include "mcp_server.h"
#include "mcp_tool.h"
#include "server_test_access.h"

using namespace mcp;
using json = nlohmann::ordered_json;

namespace {

constexpr const char* kVer = "io.modelcontextprotocol/protocolVersion";
constexpr const char* kCaps = "io.modelcontextprotocol/clientCapabilities";

json all_caps() {
    return {{"elicitation", {{"form", json::object()}, {"url", json::object()}}},
            {"sampling", {{"tools", json::object()}, {"context", json::object()}}},
            {"roots", json::object()}};
}

// A modern request frame: params plus the per-request _meta.
json modern_frame(const std::string& method, json params, const json& caps = all_caps(),
                  int id = 1) {
    params["_meta"] = {{kVer, "2026-07-28"},
                       {kCaps, caps},
                       {"io.modelcontextprotocol/clientInfo",
                        {{"name", "mrtr-client"}, {"version", "1"}}}};
    return {{"jsonrpc", "2.0"}, {"id", id}, {"method", method}, {"params", params}};
}

std::unique_ptr<server> make_server(server::configuration conf = {}) {
    conf.name = "MrtrServer";
    conf.version = "1.0.0";
    return std::make_unique<server>(conf);
}

json send(server& srv, const json& frame, const std::string& session_id = "") {
    return server_test_access::process(srv, request::from_json(frame), session_id);
}

// A resource that reports who is reading it.
class context_resource : public text_resource {
public:
    context_resource() : text_resource("test://ctx", "ctx", "text/plain") { set_text("plain"); }
    json read_for_request(const request_context& ctx) const override {
        return {{"uri", get_uri()}, {"text", ctx.client_name}};
    }
};

}  // namespace

// ---------------------------------------------------------------------------
// Resource handlers and the request context
// ---------------------------------------------------------------------------

TEST(ResourceContext, TemplateHandlerSeesTheRequest) {
    auto srv = make_server();
    srv->register_resource_template(
        "test://item/{id}", "item", "text/plain", "one item",
        [](const std::string& uri, const std::map<std::string, std::string>& params,
           const request_context& ctx) -> json {
            return {{"uri", uri}, {"text", params.at("id") + " for " + ctx.client_name}};
        });

    const json out = send(*srv, modern_frame("resources/read", {{"uri", "test://item/7"}}));
    ASSERT_TRUE(out.contains("result")) << out.dump();
    EXPECT_EQ(out["result"]["contents"][0]["text"], "7 for mrtr-client");
}

TEST(ResourceContext, SessionIdTemplateHandlerIsUnchanged) {
    auto srv = make_server();
    srv->register_resource_template(
        "test://item/{id}", "item", "text/plain", "one item",
        [](const std::string& uri, const std::map<std::string, std::string>& params,
           const std::string& session_id) -> json {
            return {{"uri", uri}, {"text", params.at("id") + "|" + session_id}};
        });

    const json out =
        send(*srv, modern_frame("resources/read", {{"uri", "test://item/7"}}), "key-1");
    ASSERT_TRUE(out.contains("result")) << out.dump();
    EXPECT_EQ(out["result"]["contents"][0]["text"], "7|key-1");
}

TEST(ResourceContext, ResourceMayOverrideReadForRequest) {
    auto srv = make_server();
    srv->register_resource("test://ctx", std::make_shared<context_resource>());
    auto plain = std::make_shared<text_resource>("test://plain", "plain", "text/plain");
    plain->set_text("untouched");
    srv->register_resource("test://plain", plain);

    json out = send(*srv, modern_frame("resources/read", {{"uri", "test://ctx"}}));
    ASSERT_TRUE(out.contains("result")) << out.dump();
    EXPECT_EQ(out["result"]["contents"][0]["text"], "mrtr-client");
    out = send(*srv, modern_frame("resources/read", {{"uri", "test://plain"}}));
    ASSERT_TRUE(out.contains("result")) << out.dump();
    EXPECT_EQ(out["result"]["contents"][0]["text"], "untouched");
}
