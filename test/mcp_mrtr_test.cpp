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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

#include "base64.hpp"
#include "mcp_message.h"
#include "mcp_resource.h"
#include "mcp_server.h"
#include "mcp_tool.h"
#include "server_test_access.h"
#include "stdio_test_fixture.h"
#include "httplib.h"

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

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

namespace {

// Not a MAC: enough to notice a change, and it needs no OpenSSL. The payload
// stays readable, so a test can look at what the library put in it.
class test_codec : public request_state_codec {
public:
    std::string seal(const std::string& payload) override {
        return tag(payload) + "." + payload;
    }
    std::optional<std::string> open(const std::string& sealed) override {
        const auto dot = sealed.find('.');
        if (dot == std::string::npos) return std::nullopt;
        std::string payload = sealed.substr(dot + 1);
        if (sealed.substr(0, dot) != tag(payload)) return std::nullopt;
        return payload;
    }

private:
    static std::string tag(const std::string& payload) {
        return std::to_string(std::hash<std::string>{}("test key" + payload));
    }
};

server::configuration stateful_conf() {
    server::configuration conf;
    conf.request_state_codec = std::make_shared<test_codec>();
    return conf;
}

const char* const kBadState = "Invalid or expired requestState";

// A tool "count" that takes three rounds, carrying what it has done in the
// state, and a prompt, resource and template that each take two.
void register_counters(server& srv, std::atomic<int>& runs) {
    auto step = [&runs](const request_context& ctx) -> int {
        ++runs;
        return ctx.request_state.is_null() ? 0 : ctx.request_state["step"].get<int>();
    };
    srv.register_tool(
        tool_builder("count").with_description("count").build(),
        [step](const json&, const request_context& ctx) -> json {
            const int done = step(ctx);
            if (done < 2) throw input_required(json::object(), {{"step", done + 1}});
            return text_content("counted");
        });
    srv.register_tool(tool_builder("other").with_description("other").build(),
                      [step](const json&, const request_context& ctx) -> json {
                          step(ctx);
                          return text_content("other ran");
                      });
    prompt count;
    count.name = "count";
    count.description = "count";
    srv.register_prompt(count, [step](const json&, const request_context& ctx) -> json {
        if (step(ctx) < 1) throw input_required(nullptr, {{"step", 1}});
        return {{"messages", json::array()}};
    });
    srv.register_resource_template(
        "test://count/{id}", "count", "text/plain", "count",
        [step](const std::string& uri, const std::map<std::string, std::string>&,
               const request_context& ctx) -> json {
            if (step(ctx) < 1) throw input_required(nullptr, {{"step", 1}});
            return {{"uri", uri}, {"text", "counted"}};
        });
}

json count_params() { return {{"name", "count"}, {"arguments", {{"a", 1}, {"b", {{"c", 2}, {"d", 3}}}}}}; }

json with_state(json params, const json& state) {
    params["requestState"] = state;
    return params;
}

struct stateful_server {
    std::atomic<int> runs{0};
    std::unique_ptr<server> srv;
    explicit stateful_server(server::configuration conf = stateful_conf())
        : srv(make_server(conf)) {
        register_counters(*srv, runs);
    }
    json call(const std::string& method, const json& params) {
        return send(*srv, modern_frame(method, params));
    }
    // The state of a first attempt.
    std::string first_state(const std::string& method, const json& params) {
        return result_of(call(method, params)).value("requestState", "");
    }
    // A refusal: the one error, and the handler left alone.
    void expect_refused(const std::string& method, const json& params) {
        const int before = runs.load();
        const json reply = call(method, params);
        EXPECT_EQ(error_of(reply), -32602);
        EXPECT_EQ(reply.value("/error/message"_json_pointer, ""), kBadState);
        EXPECT_FALSE(reply.contains("/error/data"_json_pointer));
        EXPECT_EQ(runs.load(), before);
    }
};

}  // namespace

TEST(RequestState, SeveralRoundsCarryTheState) {
    stateful_server s;
    json params = count_params();
    std::string previous;
    for (int round = 0; round < 2; ++round) {
        const json asked = result_of(s.call("tools/call", params));
        EXPECT_EQ(asked["resultType"], "input_required");
        EXPECT_FALSE(asked.contains("inputRequests"));
        const std::string state = asked["requestState"].get<std::string>();
        EXPECT_NE(state, previous);
        previous = state;
        params["requestState"] = state;
    }
    EXPECT_EQ(result_of(s.call("tools/call", params))["content"][0]["text"], "counted");
}

TEST(RequestState, PromptResourceAndTemplateRoundTrips) {
    stateful_server s;
    s.srv->register_resource(
        "test://plain", std::make_shared<text_resource>("test://plain", "p", "text/plain"));
    for (const auto& c : {method_case{"prompts/get", {{"name", "count"}}},
                          method_case{"resources/read", {{"uri", "test://count/1"}}}}) {
        SCOPED_TRACE(c.method);
        const std::string state = s.first_state(c.method, c.params);
        ASSERT_FALSE(state.empty());
        EXPECT_EQ(result_of(s.call(c.method, with_state(c.params, state)))["resultType"],
                  "complete");
    }
}

TEST(RequestState, TamperedTruncatedOrForeignStateIsRefused) {
    stateful_server s;
    const std::string state = s.first_state("tools/call", count_params());
    ASSERT_FALSE(state.empty());

    std::string tampered = state;
    tampered.replace(tampered.find("\"step\":1"), 8, "\"step\":2");
    for (const json& bad : {json(tampered), json(state.substr(0, state.size() - 1)),
                            json(state.substr(1)), json(""), json("abc"), json(7),
                            json(std::string(70000, 'a'))}) {
        s.expect_refused("tools/call", with_state(count_params(), bad));
    }
}

TEST(RequestState, BoundToTheMethodAndParameters) {
    stateful_server s;
    const json params = count_params();
    const std::string state = s.first_state("tools/call", params);

    json other_tool = params;
    other_tool["name"] = "other";
    s.expect_refused("tools/call", with_state(other_tool, state));
    // prompts/get takes the same params.
    s.expect_refused("prompts/get", with_state(params, state));

    json changed = params;
    changed["arguments"]["b"]["c"] = 4;
    s.expect_refused("tools/call", with_state(changed, state));
    changed = params;
    changed["arguments"]["a"] = 1.0;
    s.expect_refused("tools/call", with_state(changed, state));
    changed = params;
    changed.erase("arguments");
    s.expect_refused("tools/call", with_state(changed, state));
    changed = params;
    changed["extra"] = true;
    s.expect_refused("tools/call", with_state(changed, state));

    // Key order does not matter, and neither do _meta or the answers.
    json reordered = {{"arguments", {{"b", {{"d", 3}, {"c", 2}}}, {"a", 1}}}, {"name", "count"}};
    reordered["requestState"] = state;
    reordered["inputResponses"] = {{"k", json::object()}};
    const json again = result_of(send(
        *s.srv, modern_frame("tools/call", reordered, json::object(), 9)));
    EXPECT_EQ(again["resultType"], "input_required");
}

TEST(RequestState, Expires) {
    stateful_server s;
    auto now = std::make_shared<std::chrono::system_clock::time_point>(
        std::chrono::seconds(1000000));
    server_test_access::set_state_clock(*s.srv, [now] { return *now; });
    const json params = with_state(count_params(), s.first_state("tools/call", count_params()));

    *now += std::chrono::seconds(599);
    EXPECT_EQ(result_of(s.call("tools/call", params))["resultType"], "input_required");
    *now += std::chrono::seconds(1);
    s.expect_refused("tools/call", params);
}

TEST(RequestState, ZeroTtlIsAlreadyExpired) {
    auto conf = stateful_conf();
    conf.request_state_ttl_sec = 0;
    stateful_server s(conf);
    const std::string state = s.first_state("tools/call", count_params());
    ASSERT_FALSE(state.empty());
    s.expect_refused("tools/call", with_state(count_params(), state));
}

TEST(RequestState, LengthBoundHoldsBothWays) {
    auto conf = stateful_conf();
    stateful_server big(conf);
    const std::string state = big.first_state("tools/call", count_params());

    conf.max_request_state_bytes = state.size() - 1;
    stateful_server small(conf);
    EXPECT_EQ(error_of(small.call("tools/call", count_params())), -32603);
    small.expect_refused("tools/call", with_state(count_params(), state));

    conf.max_request_state_bytes = 0;
    stateful_server none(conf);
    EXPECT_EQ(error_of(none.call("tools/call", count_params())), -32603);
    none.expect_refused("tools/call", with_state(count_params(), ""));
}

TEST(RequestState, DeeperThanTheNestingLimitIsNotSent) {
    auto conf = stateful_conf();
    conf.max_json_depth = 8;
    asking_server ask(conf);
    ask.state = json::parse(nested_array(8));
    EXPECT_EQ(result_of(ask.call(json::object()))["resultType"], "input_required");
    ask.state = json::parse(nested_array(9));
    EXPECT_EQ(error_of(ask.call(json::object())), -32603);
}

TEST(RequestState, FailingCodec) {
    class throwing_codec : public request_state_codec {
        std::string seal(const std::string&) override { throw std::runtime_error("no"); }
        std::optional<std::string> open(const std::string&) override {
            throw std::runtime_error("no");
        }
    };
    class binary_codec : public test_codec {
        std::string seal(const std::string&) override { return "\xff\xfe"; }
    };
    server::configuration conf;
    conf.request_state_codec = std::make_shared<throwing_codec>();
    stateful_server s(conf);
    EXPECT_EQ(error_of(s.call("tools/call", count_params())), -32603);
    s.expect_refused("tools/call", with_state(count_params(), "x"));

    conf.request_state_codec = std::make_shared<binary_codec>();
    stateful_server binary(conf);
    EXPECT_EQ(error_of(binary.call("tools/call", count_params())), -32603);
}

TEST(RequestState, ParametersAreDigestedWhereOpenSslAllows) {
    stateful_server s;
    json params = count_params();
    params["arguments"]["blob"] = std::string(70000, 'x');
#ifdef MCP_SSL
    const std::string state = s.first_state("tools/call", params);
    ASSERT_FALSE(state.empty());
    EXPECT_LT(state.size(), 512u);
    EXPECT_NE(state.find("\"b\":\"sha256\""), std::string::npos) << state;
#else
    // Without a digest the parameters are in the state, which has a bound.
    EXPECT_EQ(error_of(s.call("tools/call", params)), -32603);
    EXPECT_NE(s.first_state("tools/call", count_params()).find("\"b\":\"params\""),
              std::string::npos);
#endif
}

// ---------------------------------------------------------------------------
// Transports and callers
// ---------------------------------------------------------------------------

namespace {

// A server on 127.0.0.1 with the counters and greeters' tools.
struct http_server {
    std::atomic<int> runs{0};
    int port = next_port();
    std::unique_ptr<server> srv;

    explicit http_server(server::configuration conf = stateful_conf(),
                         const std::function<void(server&)>& setup = nullptr) {
        conf.host = "127.0.0.1";
        conf.port = port;
        srv = make_server(conf);
        register_counters(*srv, runs);
        if (setup) setup(*srv);
        EXPECT_TRUE(srv->start(false));
    }
    ~http_server() { srv->stop(); }

    httplib::Result post(const json& frame, const std::string& token = "") {
        httplib::Client cli("127.0.0.1", port);
        cli.set_connection_timeout(2);
        cli.set_read_timeout(5);
        const std::string method = frame["method"].get<std::string>();
        httplib::Headers headers = {
            {"Accept", "application/json, text/event-stream"},
            {"MCP-Protocol-Version", "2026-07-28"},
            {"Mcp-Method", method}};
        const char* field = method == "resources/read" ? "uri" : "name";
        if (frame["params"].contains(field)) {
            headers.emplace("Mcp-Name", frame["params"][field].get<std::string>());
        }
        if (!token.empty()) headers.emplace("Authorization", "Bearer " + token);
        return cli.Post("/mcp", headers, frame.dump(), "application/json");
    }

    // The JSON body of an inline reply.
    json call(const json& params, const std::string& token = "",
              const json& caps = all_caps(), int* status = nullptr) {
        const auto res = post(modern_frame("tools/call", params, caps), token);
        if (!res) {
            ADD_FAILURE() << "no reply";
            return json::object();
        }
        if (status) *status = res->status;
        return json::parse(res->body, nullptr, false);
    }

    // A state from one caller, offered by another.
    bool accepts(const std::string& from, const std::string& to) {
        const json first = call(count_params(), from);
        const std::string state = first.value("/result/requestState"_json_pointer, "");
        EXPECT_FALSE(state.empty()) << first.dump();
        const json second = call(with_state(count_params(), state), to);
        if (second.contains("result")) return true;
        EXPECT_EQ(second.value("/error/message"_json_pointer, ""), kBadState) << second.dump();
        return false;
    }
};

void simple_auth(server& srv) {
    srv.set_auth_handler(
        [](const std::string& token, const std::string&) { return !token.empty(); });
}

// "alice-1" and "alice-2" are one principal, as after a token refresh;
// "bare-" tokens are authorized without one.
void detailed_auth(server& srv) {
    srv.set_detailed_auth_handler([](const std::string& token, const std::string&) {
        const std::string principal =
            token.rfind("bare-", 0) == 0 ? "" : token.substr(0, token.find('-'));
        return auth_result::allow(principal);
    });
}

}  // namespace

TEST(RequestStateCallers, PrincipalSurvivesATokenRefresh) {
    http_server h(stateful_conf(), detailed_auth);
    EXPECT_TRUE(h.accepts("alice-1", "alice-1"));
    EXPECT_TRUE(h.accepts("alice-1", "alice-2"));
    EXPECT_FALSE(h.accepts("alice-1", "bob-1"));
}

TEST(RequestStateCallers, TokensWithoutPrincipalStayApart) {
    for (const auto& auth : {simple_auth, detailed_auth}) {
        http_server h(stateful_conf(), auth);
#ifdef MCP_SSL
        EXPECT_TRUE(h.accepts("bare-one", "bare-one"));
        EXPECT_FALSE(h.accepts("bare-one", "bare-two"));
        // The state names the token by digest only.
        const json first = h.call(count_params(), "bare-secret");
        const std::string state = first.value("/result/requestState"_json_pointer, "");
        EXPECT_NE(state.find("\"k\":\"token\""), std::string::npos) << state;
        EXPECT_EQ(state.find("bare-secret"), std::string::npos);
#else
        // No digest, so no state either way for such a caller.
        EXPECT_EQ(error_of(h.call(count_params(), "bare-one")), -32603);
        const json reply = h.call(with_state(count_params(), "anything"), "bare-one");
        EXPECT_EQ(error_of(reply), -32602);
        EXPECT_EQ(reply["error"]["message"], kBadState);
        EXPECT_EQ(h.runs.load(), 1);  // the first attempt only
#endif
    }
}

TEST(RequestStateCallers, AnonymousAndAuthenticatedDoNotMix) {
    http_server open_server;
    http_server authed(stateful_conf(), detailed_auth);
    // Both use the same key, so only the binding can tell them apart.
    const std::string anonymous = open_server.call(count_params())
                                      .value("/result/requestState"_json_pointer, "");
    const std::string named = authed.call(count_params(), "alice-1")
                                  .value("/result/requestState"_json_pointer, "");
    ASSERT_FALSE(anonymous.empty());
    ASSERT_FALSE(named.empty());
    EXPECT_EQ(error_of(authed.call(with_state(count_params(), anonymous), "alice-1")), -32602);
    EXPECT_EQ(error_of(open_server.call(with_state(count_params(), named))), -32602);
}

namespace {

// One caller on the legacy HTTP+SSE transport: requests go to /message, the
// replies come back on the /sse stream. Never sends initialize, so requests
// with the modern _meta are served as modern ones.
class sse_caller {
public:
    sse_caller(int port, const std::string& token) : port_(port), stream_("127.0.0.1", port) {
        stream_.set_read_timeout(10);
        reader_ = std::thread([this, token] {
            stream_.Get("/sse", auth(token), [this](const char* data, size_t n) {
                std::lock_guard<std::mutex> lock(mutex_);
                received_.append(data, n);
                changed_.notify_all();
                return !done_;
            });
        });
        const std::string line = line_with("/message?");
        endpoint_ = line.substr(std::min(line.size(), line.find("/message?")));
        EXPECT_FALSE(endpoint_.empty());
    }
    ~sse_caller() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            done_ = true;
        }
        stream_.stop();
        reader_.join();
    }

    json call(const json& params, const std::string& token) {
        const int id = ++last_id_;
        httplib::Client cli("127.0.0.1", port_);
        const auto res =
            cli.Post(endpoint_, auth(token),
                     modern_frame("tools/call", params, all_caps(), id).dump(),
                     "application/json");
        EXPECT_TRUE(res && res->status == 202);
        const std::string line = line_with("\"id\":" + std::to_string(id) + ",");
        return json::parse(line.substr(std::min(line.size(), line.find('{'))), nullptr, false);
    }

private:
    static httplib::Headers auth(const std::string& token) {
        return {{"Authorization", "Bearer " + token}};
    }

    // The first complete line holding text; empty after 3 seconds.
    std::string line_with(const std::string& text) {
        std::unique_lock<std::mutex> lock(mutex_);
        std::string line;
        changed_.wait_for(lock, std::chrono::seconds(3), [&] {
            const auto at = received_.find(text);
            const auto end = at == std::string::npos ? at : received_.find('\r', at);
            if (end == std::string::npos) return false;
            const auto before = received_.rfind('\n', at);
            const auto start = before == std::string::npos ? 0 : before + 1;
            line = received_.substr(start, end - start);
            return true;
        });
        return line;
    }

    int port_;
    httplib::Client stream_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::string received_;
    bool done_ = false;
    std::string endpoint_;
    int last_id_ = 0;
    std::thread reader_;
};

}  // namespace

// A modern request may arrive on the legacy /message endpoint. Its state is
// bound to the caller there as well.
TEST(RequestStateCallers, LegacyMessageEndpointBindsTheCaller) {
    auto conf = stateful_conf();
    conf.enable_legacy_sse_transport = true;
    http_server h(conf, detailed_auth);
    sse_caller alice(h.port, "alice-1");
    sse_caller bob(h.port, "bob-1");

    const json first = alice.call(count_params(), "alice-1");
    const std::string state = first.value("/result/requestState"_json_pointer, "");
    ASSERT_FALSE(state.empty()) << first.dump();
    EXPECT_NE(state.find("\"sub\":\"alice\""), std::string::npos) << state;
    const json retry = with_state(count_params(), state);
    const int runs = h.runs.load();

    const json stolen = bob.call(retry, "bob-1");
    EXPECT_EQ(error_of(stolen), -32602) << stolen.dump();
    EXPECT_EQ(stolen.value("/error/message"_json_pointer, ""), kBadState);
    EXPECT_EQ(h.runs.load(), runs);

    // The same principal with a refreshed token, here and on /mcp.
    EXPECT_TRUE(alice.call(retry, "alice-2").contains("result"));
    EXPECT_TRUE(h.call(retry, "alice-2").contains("result"));
    EXPECT_EQ(error_of(h.call(retry, "bob-1")), -32602);
}

TEST(RequestStateCallers, APrincipalThatLooksLikeADigestDoesNotMatchAToken) {
    stateful_server s;
    detail::state_caller as_principal{detail::state_caller::kind::principal, "abc123"};
    detail::state_caller as_token{detail::state_caller::kind::token, "abc123"};
    const json first = server_test_access::process_as(
        *s.srv, request::from_json(modern_frame("tools/call", count_params())), as_principal);
    const json params =
        with_state(count_params(), result_of(first).value("requestState", ""));
    const json reply = server_test_access::process_as(
        *s.srv, request::from_json(modern_frame("tools/call", params)), as_token);
    EXPECT_EQ(error_of(reply), -32602);
}

TEST(InputRequiredHttp, ToolRoundTripInlineAndCapabilityStatus) {
    std::atomic<int> runs{0};
    http_server h(stateful_conf(), [&](server& srv) { register_greeters(srv, runs); });
    json params = {{"name", "greet"}, {"arguments", json::object()}};
    int status = 0;
    const json asked = h.call(params, "", all_caps(), &status);
    EXPECT_EQ(status, 200);
    EXPECT_EQ(asked["result"]["resultType"], "input_required");
    params["inputResponses"] = {{"name", accept("http")}};
    EXPECT_EQ(h.call(params)["result"]["content"][0]["text"], "hello http");

    params.erase("inputResponses");
    const json refused = h.call(params, "", json::object(), &status);
    EXPECT_EQ(status, 400);
    EXPECT_EQ(error_of(refused), -32021);
}

TEST(InputRequiredHttp, ToolRoundTripStreamed) {
    std::atomic<int> runs{0};
    http_server h(stateful_conf(), [&](server& srv) { register_greeters(srv, runs); });
    auto streamed = [&](const json& params, const json& caps) -> json {
        json frame = modern_frame("tools/call", params, caps);
        frame["params"]["_meta"]["progressToken"] = "p";
        const auto res = h.post(frame);
        if (!res) return json::object();
        EXPECT_EQ(res->status, 200);
        EXPECT_EQ(res->get_header_value("Content-Type"), "text/event-stream");
        const auto start = res->body.find("data: ");
        if (start == std::string::npos) return json::object();
        const auto end = res->body.find("\r\n", start);
        return json::parse(res->body.substr(start + 6, end - start - 6), nullptr, false);
    };

    json params = {{"name", "greet"}, {"arguments", json::object()}};
    EXPECT_EQ(streamed(params, all_caps())["result"]["resultType"], "input_required");
    params["inputResponses"] = {{"name", accept("sse")}};
    EXPECT_EQ(streamed(params, all_caps())["result"]["content"][0]["text"], "hello sse");
    // The status is out before the handler runs, so the error rides the stream.
    params.erase("inputResponses");
    EXPECT_EQ(error_of(streamed(params, json::object())), -32021);
    // A state crosses the streamed path too, bound to the same parameters.
    const std::string state =
        streamed(count_params(), all_caps()).value("/result/requestState"_json_pointer, "");
    ASSERT_FALSE(state.empty());
    EXPECT_EQ(streamed(with_state(count_params(), state), all_caps())["result"]["resultType"],
              "input_required");
}

#ifndef _WIN32
class InputRequiredStdio : public StdioTest {};

TEST_F(InputRequiredStdio, ToolRoundTripWithState) {
    server::configuration conf = stateful_conf();
    srv_ = ::make_server(conf);
    srv_->register_tool(
        tool_builder("greet").with_description("greet").build(),
        [](const json&, const request_context& ctx) -> json {
            if (ctx.request_state.is_null()) {
                throw input_required({{"name", form_request()}}, {{"asked", "name"}});
            }
            return text_content(ctx.request_state["asked"].get<std::string>() + "=" +
                                ctx.input_responses["name"]["content"].value("name", ""));
        });
    run_stdio();

    json params = {{"name", "greet"}, {"arguments", json::object()}};
    write_frame(modern_frame("tools/call", params, all_caps(), 1));
    const json asked = read_frame();
    ASSERT_EQ(asked.value("/result/resultType"_json_pointer, ""), "input_required")
        << asked.dump();
    params["inputResponses"] = {{"name", accept("stdio")}};
    params["requestState"] = asked["result"]["requestState"];
    write_frame(modern_frame("tools/call", params, all_caps(), 2));
    const json done = read_frame();
    EXPECT_EQ(done.value("/result/content/0/text"_json_pointer, ""), "name=stdio")
        << done.dump();
}
#endif

// ---------------------------------------------------------------------------
// The HMAC codec
// ---------------------------------------------------------------------------

#ifdef MCP_SSL
namespace {

std::string url64(const std::string& bytes) {
    return base64::encode(bytes, base64::alphabet::url_filename_safe);
}

std::string from_hex(const std::string& hex) {
    std::string out;
    for (size_t i = 0; i + 1 < hex.size(); i += 2) {
        out += static_cast<char>(std::stoi(hex.substr(i, 2), nullptr, 16));
    }
    return out;
}

const std::string kKeyA(32, 'a');
const std::string kKeyB(32, 'b');

}  // namespace

// RFC 4231, test cases 6 and 7: the ones whose key is long enough.
TEST(HmacCodec, MatchesThePublishedVectors) {
    hmac_request_state_codec codec(std::string(131, '\xaa'));
    const std::pair<std::string, std::string> vectors[] = {
        {"Test Using Larger Than Block-Size Key - Hash Key First",
         "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"},
        {"This is a test using a larger than block-size key and a larger than "
         "block-size data. The key needs to be hashed before being used by the "
         "HMAC algorithm.",
         "9b09ffa71b942fcb27635fbcd5b0e944bfdc63644f0713938a7f51535c3a35e2"},
    };
    for (const auto& [data, mac] : vectors) {
        const std::string sealed = url64(data) + "." + url64(from_hex(mac));
        EXPECT_EQ(codec.seal(data), sealed);
        EXPECT_EQ(codec.open(sealed), data);
    }
}

TEST(HmacCodec, RefusesShortKeys) {
    EXPECT_THROW(hmac_request_state_codec(std::string(31, 'k')), std::invalid_argument);
    EXPECT_THROW(hmac_request_state_codec(""), std::invalid_argument);
    EXPECT_THROW(hmac_request_state_codec(kKeyA, {std::string(31, 'k')}),
                 std::invalid_argument);
    EXPECT_NO_THROW(hmac_request_state_codec(std::string(32, 'k')));
}

TEST(HmacCodec, RefusesAnyChange) {
    hmac_request_state_codec codec(kKeyA);
    const std::string sealed = codec.seal("payload-of-some-length");
    ASSERT_TRUE(codec.open(sealed));
    for (size_t i = 0; i < sealed.size(); ++i) {
        std::string changed = sealed;
        changed[i] = changed[i] == 'A' ? 'B' : 'A';
        EXPECT_FALSE(codec.open(changed)) << i;
        EXPECT_FALSE(codec.open(sealed.substr(0, i))) << i;
    }
    for (const std::string& bad : {sealed + "A", sealed + "=", "=" + sealed,
                                   std::string("."), std::string("!!!.???")}) {
        EXPECT_FALSE(codec.open(bad)) << bad;
    }
    EXPECT_FALSE(hmac_request_state_codec(kKeyB).open(sealed));
}

TEST(HmacCodec, PreviousKeysOpenButDoNotSeal) {
    hmac_request_state_codec before(kKeyA);
    hmac_request_state_codec after(kKeyB, {kKeyA});
    EXPECT_EQ(after.open(before.seal("in flight")), "in flight");
    EXPECT_FALSE(before.open(after.seal("new")));
}

TEST(HmacCodec, CarriesAStateThroughTheServer) {
    server::configuration conf;
    conf.request_state_codec = std::make_shared<hmac_request_state_codec>(kKeyA);
    stateful_server s(conf);
    const std::string state = s.first_state("tools/call", count_params());
    ASSERT_FALSE(state.empty());
    EXPECT_EQ(result_of(s.call("tools/call", with_state(count_params(), state)))["resultType"],
              "input_required");
    s.expect_refused("tools/call", with_state(count_params(), "x" + state));
}
#endif
