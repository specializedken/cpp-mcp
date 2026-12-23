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

#include <atomic>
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

int next_port() {
    static int port = 10100;
    return port++;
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

json form_request(const std::string& message = "Name?") {
    return {{"method", "elicitation/create"},
            {"params",
             {{"mode", "form"},
              {"message", message},
              {"requestedSchema",
               {{"type", "object"}, {"properties", {{"name", {{"type", "string"}}}}}}}}}};
}

json url_request() {
    return {{"method", "elicitation/create"},
            {"params", {{"mode", "url"}, {"message", "Sign in"}, {"url", "https://e.test/"}}}};
}

json sampling_request(const json& extra = json::object()) {
    json params = {{"messages", json::array()}, {"maxTokens", 10}};
    for (const auto& item : extra.items()) params[item.key()] = item.value();
    return {{"method", "sampling/createMessage"}, {"params", params}};
}

json roots_request() { return {{"method", "roots/list"}}; }

bool answered(const request_context& ctx, const char* key) {
    return ctx.input_responses.contains(key);
}

json accept(const std::string& name) {
    return {{"action", "accept"}, {"content", {{"name", name}}}};
}

json text_content(const std::string& text) {
    return json::array({{{"type", "text"}, {"text", text}}});
}

// A tool, a prompt, a resource and a template that each ask for a name once,
// without state, and finish with it.
void register_greeters(server& srv, std::atomic<int>& runs) {
    auto name_of = [](const request_context& ctx) -> std::string {
        if (!answered(ctx, "name")) {
            throw input_required({{"name", form_request()}});
        }
        return ctx.input_responses["name"].value("/content/name"_json_pointer, "");
    };
    srv.register_tool(
        tool_builder("greet").with_description("greet").build(),
        [name_of, &runs](const json&, const request_context& ctx) -> json {
            ++runs;
            return text_content("hello " + name_of(ctx));
        });
    prompt greet;
    greet.name = "greet";
    greet.description = "greet";
    srv.register_prompt(greet, [name_of](const json&, const request_context& ctx) -> json {
        return {{"messages",
                 {{{"role", "user"},
                   {"content", {{"type", "text"}, {"text", "hello " + name_of(ctx)}}}}}}};
    });
    class greeting : public text_resource {
    public:
        greeting() : text_resource("test://greeting", "greeting", "text/plain") {}
        json read_for_request(const request_context& ctx) const override {
            if (!answered(ctx, "name")) {
                throw input_required({{"name", form_request()}});
            }
            return {{"uri", get_uri()}, {"text", "hello resource"}};
        }
    };
    srv.register_resource("test://greeting", std::make_shared<greeting>());
    srv.register_resource_template(
        "test://greet/{id}", "greet", "text/plain", "greet",
        [name_of](const std::string& uri, const std::map<std::string, std::string>&,
                  const request_context& ctx) -> json {
            return {{"uri", uri}, {"text", "hello " + name_of(ctx)}};
        });
}

struct method_case {
    std::string method;
    json params;
};

const method_case kGreeters[] = {
    {"tools/call", {{"name", "greet"}, {"arguments", json::object()}}},
    {"prompts/get", {{"name", "greet"}}},
    {"resources/read", {{"uri", "test://greeting"}}},
    {"resources/read", {{"uri", "test://greet/1"}}},
};

json result_of(const json& reply) {
    EXPECT_TRUE(reply.contains("result")) << reply.dump();
    return reply.value("result", json::object());
}

int error_of(const json& reply) {
    EXPECT_TRUE(reply.contains("error")) << reply.dump();
    return reply.value("/error/code"_json_pointer, 0);
}

// A server whose tool "ask" throws whatever the test put in `requests`.
struct asking_server {
    json requests = json::object();
    json state;
    std::unique_ptr<server> srv;

    explicit asking_server(server::configuration conf = {}) : srv(make_server(conf)) {
        srv->register_tool(tool_builder("ask").with_description("ask").build(),
                           [this](const json&, const request_context&) -> json {
                               throw input_required(requests, state);
                           });
    }

    json call(const json& caps = all_caps()) {
        return send(*srv, modern_frame("tools/call",
                                       {{"name", "ask"}, {"arguments", json::object()}}, caps));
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

// ---------------------------------------------------------------------------
// Asking for input without state
// ---------------------------------------------------------------------------

TEST(InputRequired, RoundTripForToolPromptResourceAndTemplate) {
    auto srv = make_server();
    std::atomic<int> runs{0};
    register_greeters(*srv, runs);

    for (const auto& c : kGreeters) {
        SCOPED_TRACE(c.method + " " + c.params.dump());
        const json asked = result_of(send(*srv, modern_frame(c.method, c.params)));
        EXPECT_EQ(asked["resultType"], "input_required");
        EXPECT_EQ(asked["inputRequests"]["name"], form_request());
        EXPECT_FALSE(asked.contains("requestState"));
        EXPECT_FALSE(asked.contains("ttlMs"));
        EXPECT_FALSE(asked.contains("cacheScope"));
        EXPECT_TRUE(asked["_meta"].contains("io.modelcontextprotocol/serverInfo"));

        json params = c.params;
        params["inputResponses"] = {{"name", accept("octocat")}};
        const json done = result_of(send(*srv, modern_frame(c.method, params, all_caps(), 2)));
        EXPECT_EQ(done["resultType"], "complete");
        EXPECT_NE(done.dump().find("hello "), std::string::npos) << done.dump();
    }
    EXPECT_EQ(runs.load(), 2);
    EXPECT_EQ(server_test_access::in_flight_total(*srv), 0u);
}

TEST(InputRequired, MissingAnswerAsksAgainAndUnknownKeyIsIgnored) {
    auto srv = make_server();
    std::atomic<int> runs{0};
    register_greeters(*srv, runs);
    json params = {{"name", "greet"}, {"arguments", json::object()},
                   {"inputResponses", {{"unrelated", accept("x")}}}};

    json result = result_of(send(*srv, modern_frame("tools/call", params)));
    EXPECT_EQ(result["resultType"], "input_required");

    params["inputResponses"]["name"] = accept("octocat");
    result = result_of(send(*srv, modern_frame("tools/call", params)));
    EXPECT_EQ(result["resultType"], "complete");
    EXPECT_EQ(result["content"][0]["text"], "hello octocat");
}

TEST(InputRequired, ContextMarksARetry) {
    auto srv = make_server();
    bool retry = false;
    json responses, state = "unset";
    srv->register_tool(tool_builder("probe").with_description("probe").build(),
                       [&](const json&, const request_context& ctx) -> json {
                           retry = ctx.is_retry;
                           responses = ctx.input_responses;
                           state = ctx.request_state;
                           return text_content("ok");
                       });
    json params = {{"name", "probe"}};
    result_of(send(*srv, modern_frame("tools/call", params)));
    EXPECT_FALSE(retry);
    EXPECT_EQ(responses, json::object());
    EXPECT_TRUE(state.is_null());

    params["inputResponses"] = json::object();
    result_of(send(*srv, modern_frame("tools/call", params)));
    EXPECT_TRUE(retry);
}

TEST(InputRequired, MalformedInputIsInvalidParamsAndTheHandlerDoesNotRun) {
    auto srv = make_server();
    std::atomic<int> runs{0};
    register_greeters(*srv, runs);
    const json base = {{"name", "greet"}, {"arguments", json::object()}};

    for (const json& bad : {json(nullptr), json(1), json("x"), json::array(),
                            json({{"name", 1}}), json({{"name", nullptr}})}) {
        json params = base;
        params["inputResponses"] = bad;
        EXPECT_EQ(error_of(send(*srv, modern_frame("tools/call", params))), -32602) << bad.dump();
    }
    for (const json& bad : {json(nullptr), json(1), json::object()}) {
        json params = base;
        params["requestState"] = bad;
        EXPECT_EQ(error_of(send(*srv, modern_frame("tools/call", params))), -32602) << bad.dump();
    }
    EXPECT_EQ(runs.load(), 0);
}

TEST(InputRequired, OtherMethodsIgnoreTheRetryFields) {
    auto srv = make_server();
    std::atomic<int> runs{0};
    register_greeters(*srv, runs);
    const json result = result_of(send(
        *srv, modern_frame("tools/list", {{"inputResponses", 1}, {"requestState", 2}})));
    EXPECT_EQ(result["resultType"], "complete");
    EXPECT_EQ(result["ttlMs"], 0);
    EXPECT_EQ(result["cacheScope"], "private");
}

TEST(InputRequired, CompletedRetryOfAResourceIsNeverCacheable) {
    server::configuration conf;
    conf.cache_ttl_ms = 5000;
    conf.cache_scope = "public";
    auto srv = make_server(conf);
    std::atomic<int> runs{0};
    register_greeters(*srv, runs);

    json params = {{"uri", "test://greet/1"}};
    params["inputResponses"] = {{"name", accept("a")}};
    json result = result_of(send(*srv, modern_frame("resources/read", params)));
    EXPECT_EQ(result["ttlMs"], 0);
    EXPECT_EQ(result["cacheScope"], "private");

    // A first attempt that completes keeps the configured hints.
    srv->register_resource("test://ctx", std::make_shared<context_resource>());
    result = result_of(send(*srv, modern_frame("resources/read", {{"uri", "test://ctx"}})));
    EXPECT_EQ(result["ttlMs"], 5000);
    EXPECT_EQ(result["cacheScope"], "public");
}

TEST(InputRequired, BadRequestsFromAHandlerAreInternalErrors) {
    asking_server ask;
    const std::vector<json> bad = {
        nullptr,
        json::object(),
        json::array(),
        {{"k", 1}},
        {{"k", json::object()}},
        {{"k", {{"method", "ping"}}}},
        {{"k", {{"method", "roots/list"}, {"params", 1}}}},
        {{"k", {{"method", "elicitation/create"}}}},
        {{"k", {{"method", "elicitation/create"}, {"params", {{"requestedSchema", json::object()}}}}}},
        {{"k", {{"method", "elicitation/create"}, {"params", {{"message", "m"}}}}}},
        {{"k", {{"method", "elicitation/create"}, {"params", {{"message", "m"}, {"mode", "url"}}}}}},
        {{"k", {{"method", "elicitation/create"}, {"params", {{"message", "m"}, {"mode", "voice"}}}}}},
        {{"k", {{"method", "sampling/createMessage"}, {"params", {{"maxTokens", 1}}}}}},
        {{"k", {{"method", "sampling/createMessage"}, {"params", {{"messages", json::array()}}}}}},
    };
    for (const json& requests : bad) {
        ask.requests = requests;
        const json reply = ask.call();
        EXPECT_EQ(error_of(reply), -32603) << requests.dump();
        EXPECT_EQ(reply["error"]["message"], "Internal error");
    }
}

TEST(InputRequired, UndeclaredCapabilityIsRefused) {
    struct row {
        json request, caps, required;
    };
    const json none = json::object();
    const std::vector<row> rows = {
        {form_request(), none, {{"elicitation", {{"form", json::object()}}}}},
        {form_request(), {{"elicitation", {{"url", json::object()}}}},
         {{"elicitation", {{"form", json::object()}}}}},
        {url_request(), {{"elicitation", json::object()}},
         {{"elicitation", {{"url", json::object()}}}}},
        {url_request(), {{"elicitation", {{"form", json::object()}}}},
         {{"elicitation", {{"url", json::object()}}}}},
        {sampling_request(), none, {{"sampling", json::object()}}},
        {sampling_request({{"tools", json::array()}}), {{"sampling", json::object()}},
         {{"sampling", {{"tools", json::object()}}}}},
        {sampling_request({{"toolChoice", json::object()}}), none,
         {{"sampling", {{"tools", json::object()}}}}},
        {sampling_request({{"includeContext", "thisServer"}}), {{"sampling", json::object()}},
         {{"sampling", {{"context", json::object()}}}}},
        {roots_request(), none, {{"roots", json::object()}}},
    };
    asking_server ask;
    for (const auto& r : rows) {
        SCOPED_TRACE(r.request.dump() + " " + r.caps.dump());
        ask.requests = {{"k", r.request}};
        const json reply = ask.call(r.caps);
        EXPECT_EQ(error_of(reply), -32021);
        EXPECT_EQ(reply.value("/error/data/requiredCapabilities"_json_pointer, json()),
                  r.required);
    }

    // Everything missing is named at once, and nothing is sent in part.
    ask.requests = {{"a", url_request()}, {"b", roots_request()}, {"c", form_request()}};
    const json reply = ask.call({{"elicitation", json::object()}});
    EXPECT_EQ(error_of(reply), -32021);
    EXPECT_EQ(reply["error"]["data"]["requiredCapabilities"],
              (json{{"elicitation", {{"url", json::object()}}}, {"roots", json::object()}}));
}

TEST(InputRequired, DeclaredCapabilitiesAreAccepted) {
    asking_server ask;
    ask.requests = {{"k", form_request()}};
    EXPECT_EQ(result_of(ask.call({{"elicitation", json::object()}}))["resultType"],
              "input_required");
    ask.requests = {{"a", form_request()},
                    {"b", url_request()},
                    {"c", sampling_request({{"tools", json::array()},
                                            {"includeContext", "allServers"}})},
                    {"d", roots_request()}};
    EXPECT_EQ(result_of(ask.call())["inputRequests"], ask.requests);
    ask.requests = {{"k", sampling_request({{"includeContext", "none"}})}};
    EXPECT_EQ(result_of(ask.call({{"sampling", json::object()}}))["resultType"],
              "input_required");
}

TEST(InputRequired, StateWithoutCodecIsRefusedBothWays) {
    asking_server ask;
    ask.state = {{"step", 1}};
    EXPECT_EQ(error_of(ask.call()), -32603);

    const json reply = send(*ask.srv, modern_frame("tools/call", {{"name", "ask"},
                                                                  {"requestState", "abc"}}));
    EXPECT_EQ(error_of(reply), -32602);
    EXPECT_EQ(reply["error"]["message"], "Invalid or expired requestState");
}

TEST(InputRequired, CustomMethodCannotAsk) {
    auto srv = make_server();
    srv->register_method("test/ask", [](const json&, const request_context&) -> json {
        throw input_required({{"k", roots_request()}});
    });
    const json reply = send(*srv, modern_frame("test/ask", json::object()));
    EXPECT_EQ(error_of(reply), -32603);
    EXPECT_EQ(reply.dump().find("inputRequests"), std::string::npos);
}

TEST(InputRequired, LegacyRequestGetsAFixedError) {
    server::configuration conf;
    conf.host = "127.0.0.1";
    conf.port = next_port();
    auto srv = make_server(conf);
    std::atomic<int> runs{0};
    register_greeters(*srv, runs);
    srv->register_method("test/ask", [](const json&, const request_context&) -> json {
        throw input_required({{"k", roots_request()}}, {{"secret", "s3cret"}});
    });
    // initialize needs a running server.
    ASSERT_TRUE(srv->start(false));
    const std::string sid = "legacy-1";
    const json init = {{"jsonrpc", "2.0"},
                       {"id", 1},
                       {"method", "initialize"},
                       {"params",
                        {{"protocolVersion", "2025-11-25"},
                         {"capabilities", all_caps()},
                         {"clientInfo", {{"name", "old"}, {"version", "1"}}}}}};
    server_test_access::insert_test_dispatcher(*srv, sid);
    result_of(send(*srv, init, sid));
    send(*srv, {{"jsonrpc", "2.0"}, {"method", "notifications/initialized"}}, sid);

    const std::string message =
        "The client's protocol version does not support input requests";
    int id = 2;
    auto legacy = [&](const std::string& method, const json& params) {
        return send(*srv, {{"jsonrpc", "2.0"}, {"id", id++}, {"method", method},
                           {"params", params}}, sid);
    };
    const json tool = result_of(legacy("tools/call", {{"name", "greet"}}));
    EXPECT_EQ(tool["isError"], true);
    EXPECT_EQ(tool["content"][0]["text"], message);
    EXPECT_FALSE(tool.contains("resultType"));

    for (const auto& c : {method_case{"prompts/get", {{"name", "greet"}}},
                          method_case{"resources/read", {{"uri", "test://greet/1"}}},
                          method_case{"test/ask", json::object()}}) {
        const json reply = legacy(c.method, c.params);
        EXPECT_EQ(error_of(reply), -32603) << c.method;
        EXPECT_EQ(reply["error"]["message"], message) << c.method;
        EXPECT_EQ(reply.dump().find("s3cret"), std::string::npos);
    }
    srv->stop();
}
