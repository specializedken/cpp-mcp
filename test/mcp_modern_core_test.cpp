/**
 * @file mcp_modern_core_test.cpp
 * @brief Tests for the MCP 2026-07-28 core (stage 8).
 *
 * Transport-independent: requests are driven through process_request via
 * server_test_access, so what is tested is the routing, the finisher and
 * the per-request log level, not any particular transport.
 */

#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "mcp_message.h"
#include "mcp_server.h"
#include "mcp_tool.h"
#include "mcp_resource.h"
#include "server_test_access.h"

#ifndef _WIN32
#include <unistd.h>
#endif

using namespace mcp;
using json = nlohmann::ordered_json;

// ---------------------------------------------------------------------------
// Message layer: versions, eras, codes and data shapes
// ---------------------------------------------------------------------------

TEST(ModernMessageFormat, ModernVersionsStayApartFromLegacy) {
    const auto& modern = modern_mcp_versions();
    ASSERT_EQ(modern.size(), 1u);
    EXPECT_EQ(modern[0], "2026-07-28");
    EXPECT_TRUE(is_modern_version("2026-07-28"));
    EXPECT_FALSE(is_modern_version("2025-11-25"));
    EXPECT_FALSE(is_modern_version(""));
    // The two lists do not overlap.
    for (const auto& v : supported_mcp_versions()) {
        EXPECT_FALSE(is_modern_version(v));
    }
}

TEST(ModernMessageFormat, SupportedVersionsFollowTheEra) {
    EXPECT_EQ(supported_mcp_versions(protocol_eras::modern),
              (std::vector<std::string>{"2026-07-28"}));

    const auto& legacy = supported_mcp_versions();
    const auto both = supported_mcp_versions(protocol_eras::both);
    // Both eras: the modern versions first, then the legacy ones.
    ASSERT_EQ(both.size(), modern_mcp_versions().size() + legacy.size());
    EXPECT_EQ(both.front(), "2026-07-28");
    for (size_t i = 0; i < legacy.size(); ++i) {
        EXPECT_EQ(both[modern_mcp_versions().size() + i], legacy[i]);
    }
    // One era only: exactly that list.
    EXPECT_EQ(supported_mcp_versions(protocol_eras::legacy), legacy);
}

TEST(ModernMessageFormat, ModernErrorCodes) {
    EXPECT_EQ(static_cast<int>(error_code::header_mismatch), -32020);
    EXPECT_EQ(static_cast<int>(error_code::missing_required_client_capability), -32021);
    EXPECT_EQ(static_cast<int>(error_code::unsupported_protocol_version), -32022);
    // All three live inside the MCP-reserved -32020..-32099 range, which
    // sits between the two sentinel enumerators numerically (the start is
    // the less negative of the two).
    for (error_code c : {error_code::header_mismatch,
                         error_code::missing_required_client_capability,
                         error_code::unsupported_protocol_version}) {
        EXPECT_LE(static_cast<int>(c), static_cast<int>(error_code::server_error_start));
        EXPECT_GE(static_cast<int>(c), static_cast<int>(error_code::server_error_end));
    }
}

TEST(ModernMessageFormat, ErrorDataShapes) {
    // UnsupportedProtocolVersionError: supported list plus the requested
    // version echoed back, nothing else.
    const json unsupported =
        unsupported_protocol_version_data({"2026-07-28", "2025-11-25"}, "1999-01-01");
    EXPECT_EQ(unsupported["supported"], (json::array({"2026-07-28", "2025-11-25"})));
    EXPECT_EQ(unsupported["requested"], "1999-01-01");
    EXPECT_EQ(unsupported.size(), 2u);

    // MissingRequiredClientCapabilityError: the requiredCapabilities object,
    // nothing else.
    const json required =
        missing_required_client_capability_data(json{{"elicitation", json::object()}});
    EXPECT_TRUE(required.contains("requiredCapabilities"));
    EXPECT_TRUE(required["requiredCapabilities"].contains("elicitation"));
    EXPECT_EQ(required.size(), 1u);
}

TEST(ModernMessageFormat, ExceptionCarriesDataOnlyWhenGiven) {
    const mcp_exception bare(error_code::invalid_params, "no data");
    EXPECT_TRUE(bare.data().is_null());
    EXPECT_STREQ(bare.what(), "no data");
    EXPECT_EQ(bare.code(), error_code::invalid_params);

    const mcp_exception loaded(
        error_code::unsupported_protocol_version, "bad version",
        unsupported_protocol_version_data({"2026-07-28"}, "1999-01-01"));
    EXPECT_EQ(loaded.code(), error_code::unsupported_protocol_version);
    EXPECT_EQ(loaded.data()["requested"], "1999-01-01");
    EXPECT_STREQ(loaded.what(), "bad version");
}

// ---------------------------------------------------------------------------
// Routing fixtures and helpers
// ---------------------------------------------------------------------------

// The per-request _meta keys the routing reacts to, spelled out once here so
// the tests say what they send.
static const char* kVersionKey = "io.modelcontextprotocol/protocolVersion";
static const char* kCapsKey = "io.modelcontextprotocol/clientCapabilities";
static const char* kClientInfoKey = "io.modelcontextprotocol/clientInfo";
static const char* kServerInfoKey = "io.modelcontextprotocol/serverInfo";
static const char* kLogLevelKey = "io.modelcontextprotocol/logLevel";

// A params object carrying a modern _meta: the required version key plus
// the required capabilities ({} by default), merged with any extras.
static json modern_params(json extra_meta = json::object()) {
    json meta = extra_meta.is_object() ? extra_meta : json::object();
    meta[kVersionKey] = "2026-07-28";
    meta[kCapsKey] = json::object();
    return json{{"_meta", meta}};
}

static json modern_request(int id, const std::string& method,
                           json extra_meta = json::object()) {
    return {{"jsonrpc", "2.0"}, {"id", id}, {"method", method},
            {"params", modern_params(std::move(extra_meta))}};
}

#ifndef _WIN32
// Minimal stdio-backed fixture: start_stdio sets running_, which
// handle_initialize requires, without binding any port. The tests drive
// process_request directly and never read or write a stdio frame.
class ModernServerFixture : public ::testing::Test {
protected:
    void SetUp() override {
        ASSERT_EQ(0, pipe(in_pipe_));
        ASSERT_EQ(0, pipe(out_pipe_));
    }

    void TearDown() override {
        close_input();
        if (srv_) {
            srv_->stop();
        }
        if (run_.valid() &&
            run_.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
            ADD_FAILURE() << "start_stdio did not return within 5s of teardown";
        }
        if (out_pipe_[1] >= 0) {
            close(out_pipe_[1]);
            out_pipe_[1] = -1;
        }
        srv_.reset();
    }

    std::unique_ptr<server> make_server(protocol_eras era = protocol_eras::both) {
        server::configuration conf;
        conf.name = "ModernCoreTestServer";
        conf.version = "1.0.0";
        conf.protocol_eras = era;
        return std::make_unique<server>(conf);
    }

    void run_stdio() {
        run_ = std::async(std::launch::async,
                          [this] { srv_->start_stdio(in_pipe_[0], out_pipe_[1]); });
        // start_stdio raises running_ on its own thread, and
        // handle_initialize requires it: wait it out here, bounded, so no
        // test body races the transport's startup.
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!srv_->is_running()) {
            if (std::chrono::steady_clock::now() > deadline) {
                ADD_FAILURE() << "start_stdio did not set running_ within 5s";
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    void close_input() {
        if (in_pipe_[1] >= 0) {
            close(in_pipe_[1]);
            in_pipe_[1] = -1;
        }
    }

    // initialize + notifications/initialized through process_request, so
    // the named session is a working legacy session beside the modern ones.
    void start_legacy_session(const std::string& s) {
        server_test_access::insert_test_dispatcher(*srv_, s);
        json init = {{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                     {"params",
                      {{"protocolVersion", "2025-03-26"},
                       {"clientInfo", {{"name", "LegacyClient"}, {"version", "1"}}},
                       {"capabilities", json::object()}}}};
        json res = server_test_access::process(*srv_, request::from_json(init), s);
        EXPECT_TRUE(res.contains("result")) << "legacy initialize failed: " << res.dump();
        json done = {{"jsonrpc", "2.0"}, {"method", "notifications/initialized"}};
        server_test_access::process(*srv_, request::from_json(done), s);
    }

    int in_pipe_[2] = {-1, -1};
    int out_pipe_[2] = {-1, -1};
    std::unique_ptr<server> srv_;
    std::future<void> run_;
};

// ---------------------------------------------------------------------------
// Routing (stage 8)
// ---------------------------------------------------------------------------

TEST_F(ModernServerFixture, RemovedMethodsRefusedUnderModern) {
    srv_ = make_server();
    auto noop = tool_builder("noop").with_description("Noop").build();
    srv_->register_tool(noop,
                        [](const json&, const std::string&) -> json { return json::array(); });
    auto res = std::make_shared<text_resource>("test://r", "r", "text/plain", "");
    res->set_text("x");
    srv_->register_resource("test://r", res);
    run_stdio();

    // Every removed method answers -32601 under a modern request; the
    // notifications among them travel as notifications, the rest as
    // requests. (initialize is covered by ErasModernRefusesInitialize:
    // under "both" it still selects the legacy path.)
    const std::vector<std::string> removed_notifications = {
        "notifications/initialized", "notifications/roots/list_changed",
        "notifications/elicitation/complete",
    };
    const std::vector<std::string> removed_requests = {
        "ping", "logging/setLevel", "resources/subscribe",
        "resources/unsubscribe", "tasks/list", "tasks/result",
    };
    int id = 60;
    for (const auto& method : removed_notifications) {
        json frame = {{"jsonrpc", "2.0"}, {"method", method},
                      {"params", modern_params()}};
        json out = server_test_access::process(*srv_, request::from_json(frame), "");
        ASSERT_TRUE(out.contains("error")) << method << ": " << out.dump();
        EXPECT_EQ(out["error"]["code"], -32601) << method;
    }
    for (const auto& method : removed_requests) {
        json out = server_test_access::process(
            *srv_, request::from_json(modern_request(id++, method)), "");
        ASSERT_TRUE(out.contains("error")) << method << ": " << out.dump();
        EXPECT_EQ(out["error"]["code"], -32601) << method;
    }

    // The same methods still work under legacy rules (no modern _meta), on
    // an initialized legacy session.
    start_legacy_session("s1");
    json ping = {{"jsonrpc", "2.0"}, {"id", 70}, {"method", "ping"}};
    EXPECT_TRUE(server_test_access::process(*srv_, request::from_json(ping), "s1")
                    .contains("result"));
    json lvl = {{"jsonrpc", "2.0"}, {"id", 71}, {"method", "logging/setLevel"},
                {"params", {{"level", "debug"}}}};
    EXPECT_TRUE(server_test_access::process(*srv_, request::from_json(lvl), "s1")
                    .contains("result"));
    json sub = {{"jsonrpc", "2.0"}, {"id", 72}, {"method", "resources/subscribe"},
                {"params", {{"uri", "test://r"}}}};
    EXPECT_TRUE(server_test_access::process(*srv_, request::from_json(sub), "s1")
                    .contains("result"));
    json unsub = {{"jsonrpc", "2.0"}, {"id", 73}, {"method", "resources/unsubscribe"},
                  {"params", {{"uri", "test://r"}}}};
    EXPECT_TRUE(server_test_access::process(*srv_, request::from_json(unsub), "s1")
                    .contains("result"));
}

TEST_F(ModernServerFixture, UnsupportedModernVersionRejected) {
    srv_ = make_server();
    run_stdio();
    json frame = {{"jsonrpc", "2.0"}, {"id", 3}, {"method", "tools/list"},
                  {"params", {{"_meta",
                               {{kVersionKey, "1999-01-01"}, {kCapsKey, json::object()}}}}}};
    json out = server_test_access::process(*srv_, request::from_json(frame), "");
    ASSERT_TRUE(out.contains("error")) << out.dump();
    EXPECT_EQ(out["error"]["code"], -32022);
    EXPECT_EQ(out["error"]["data"]["requested"], "1999-01-01");
    // Both eras: the supported list names what the server serves, modern
    // first, through the same function discover reports.
    const json supported = out["error"]["data"]["supported"];
    ASSERT_TRUE(supported.is_array());
    ASSERT_EQ(supported.size(), 4u);
    EXPECT_EQ(supported[0], "2026-07-28");
    EXPECT_EQ(supported[1], "2025-11-25");
}

TEST_F(ModernServerFixture, UnsupportedVersionNamesOnlyModernUnderModernEra) {
    srv_ = make_server(protocol_eras::modern);
    run_stdio();
    json frame = {{"jsonrpc", "2.0"}, {"id", 4}, {"method", "tools/list"},
                  {"params", {{"_meta",
                               {{kVersionKey, "1999-01-01"}, {kCapsKey, json::object()}}}}}};
    json out = server_test_access::process(*srv_, request::from_json(frame), "");
    ASSERT_TRUE(out.contains("error"));
    EXPECT_EQ(out["error"]["code"], -32022);
    EXPECT_EQ(out["error"]["data"]["supported"], (json::array({"2026-07-28"})));
}

TEST_F(ModernServerFixture, LegacyVersionMetaTakesLegacyRules) {
    // A _meta claiming a legacy version is not a modern request: it takes
    // the legacy rules as if the _meta were absent, so a probing client
    // falls back to initialize naturally.
    srv_ = make_server();
    run_stdio();
    json frame = {{"jsonrpc", "2.0"}, {"id", 5}, {"method", "tools/list"},
                  {"params", {{"_meta",
                               {{kVersionKey, "2025-11-25"}, {kCapsKey, json::object()}}}}}};
    json out = server_test_access::process(*srv_, request::from_json(frame), "");
    ASSERT_TRUE(out.contains("error"));
    EXPECT_EQ(out["error"]["code"], -32600);  // the legacy session gate

    // With a legacy session the very same request rides the legacy path.
    auto echo = tool_builder("echo").with_description("Echo").build();
    srv_->register_tool(echo,
                        [](const json&, const std::string&) -> json { return json::array(); });
    start_legacy_session("s1");
    json legacy_out = server_test_access::process(*srv_, request::from_json(frame), "s1");
    EXPECT_TRUE(legacy_out.contains("result")) << legacy_out.dump();

    // A version that is not even a string is malformed _meta, not a
    // version the server could be asked about.
    json bad = {{"jsonrpc", "2.0"}, {"id", 6}, {"method", "tools/list"},
                {"params", {{"_meta", {{kVersionKey, 42}, {kCapsKey, json::object()}}}}}};
    json bad_out = server_test_access::process(*srv_, request::from_json(bad), "");
    ASSERT_TRUE(bad_out.contains("error"));
    EXPECT_EQ(bad_out["error"]["code"], -32602);
}

TEST_F(ModernServerFixture, LegacyVersionMetaUnsupportedUnderModernEra) {
    // A modern-only server has chosen not to support the legacy versions,
    // and the versioning page says a server that does not implement the
    // requested version — one unknown to it, or one it knows but has chosen
    // not to support — MUST answer with an UnsupportedProtocolVersionError.
    // So a legacy version in _meta gets -32022 here, not the legacy session
    // gate. Under "both" the same _meta takes the legacy rules instead;
    // that is LegacyVersionMetaTakesLegacyRules.
    srv_ = make_server(protocol_eras::modern);
    run_stdio();
    json frame = {{"jsonrpc", "2.0"}, {"id", 7}, {"method", "tools/list"},
                  {"params", {{"_meta",
                               {{kVersionKey, "2025-11-25"}, {kCapsKey, json::object()}}}}}};
    json out = server_test_access::process(*srv_, request::from_json(frame), "");
    ASSERT_TRUE(out.contains("error")) << out.dump();
    EXPECT_EQ(out["error"]["code"], -32022);
    EXPECT_EQ(out["error"]["data"]["supported"], (json::array({"2026-07-28"})));
    EXPECT_EQ(out["error"]["data"]["requested"], "2025-11-25");
}

TEST_F(ModernServerFixture, MissingClientCapabilitiesRejected) {
    srv_ = make_server();
    run_stdio();
    // Missing entirely: required keys give -32602.
    json no_caps = {{"jsonrpc", "2.0"}, {"id", 7}, {"method", "tools/list"},
                    {"params", {{"_meta", {{kVersionKey, "2026-07-28"}}}}}};
    json out = server_test_access::process(*srv_, request::from_json(no_caps), "");
    ASSERT_TRUE(out.contains("error"));
    EXPECT_EQ(out["error"]["code"], -32602);
    // Present but not an object.
    json bad_caps = {{"jsonrpc", "2.0"}, {"id", 8}, {"method", "tools/list"},
                     {"params", {{"_meta",
                                  {{kVersionKey, "2026-07-28"}, {kCapsKey, "x"}}}}}};
    json bad_out = server_test_access::process(*srv_, request::from_json(bad_caps), "");
    ASSERT_TRUE(bad_out.contains("error"));
    EXPECT_EQ(bad_out["error"]["code"], -32602);
    // The optional clientInfo must at least be an object when present.
    json bad_info = {{"jsonrpc", "2.0"}, {"id", 9}, {"method", "tools/list"},
                     {"params", {{"_meta",
                                  {{kVersionKey, "2026-07-28"},
                                   {kCapsKey, json::object()},
                                   {kClientInfoKey, 7}}}}}};
    json info_out = server_test_access::process(*srv_, request::from_json(bad_info), "");
    ASSERT_TRUE(info_out.contains("error"));
    EXPECT_EQ(info_out["error"]["code"], -32602);
}

TEST_F(ModernServerFixture, ModernRequestServedStatelessly) {
    srv_ = make_server();
    run_stdio();
    // The stdio transport's pseudo-session owns exactly this many
    // dispatchers; the modern request below must add nothing to it.
    const size_t dispatchers_before = server_test_access::dispatcher_count(*srv_);
    srv_->register_method(
        "modern/echo",
        [](const json&, const request_context& ctx) -> json {
            return {{"saw_modern", ctx.modern_request},
                    {"version", ctx.protocol_version},
                    {"caps", ctx.client_capabilities},
                    {"name", ctx.client_name},
                    {"has_session", ctx.has_session()},
                    {"meta_version", ctx.meta.value(kVersionKey, json(""))}};
        });
    json out = server_test_access::process(
        *srv_,
        request::from_json(modern_request(11, "modern/echo",
                                          {{kClientInfoKey,
                                            {{"name", "ModernClient"}, {"version", "2"}}}})),
        "");
    ASSERT_TRUE(out.contains("result")) << out.dump();
    const json& r = out["result"];
    EXPECT_TRUE(r["saw_modern"].get<bool>());
    EXPECT_EQ(r["version"], "2026-07-28");
    EXPECT_EQ(r["caps"], json::object());
    EXPECT_EQ(r["name"], "ModernClient");
    EXPECT_FALSE(r["has_session"].get<bool>());
    EXPECT_EQ(r["meta_version"], "2026-07-28");
    // No session state anywhere: nothing created, nothing touched. The
    // pseudo-session dispatcher above is the whole baseline; the modern
    // request adds nothing to it.
    EXPECT_EQ(server_test_access::dispatcher_count(*srv_), dispatchers_before);
    EXPECT_EQ(server_test_access::log_level_entries(*srv_), 0u);
    EXPECT_TRUE(srv_->get_active_sessions().empty());
    EXPECT_EQ(server_test_access::in_flight_entries(*srv_, ""), 0u);
}

TEST_F(ModernServerFixture, ModernRequestWritesNoSessionState) {
    srv_ = make_server();
    auto noop = tool_builder("noop").with_description("Noop").build();
    srv_->register_tool(noop,
                        [](const json&, const std::string&) -> json { return json::array(); });
    // A handler that pushes a log through the context form: whatever the
    // log machinery does, it must leave no session state behind.
    server* sp = srv_.get();
    srv_->register_method("modern/logpush",
                          [sp](const json&, const request_context& ctx) -> json {
                              sp->send_log(ctx, "debug", "test", "hello");
                              return json::object();
                          });
    run_stdio();
    // The stdio transport's pseudo-session dispatcher is the whole
    // baseline; the modern requests below must add nothing to it.
    const size_t dispatchers_before = server_test_access::dispatcher_count(*srv_);

    json call_params = modern_params();
    call_params["name"] = "noop";
    json call = {{"jsonrpc", "2.0"}, {"id", 12}, {"method", "tools/call"},
                 {"params", call_params}};
    ASSERT_TRUE(server_test_access::process(*srv_, request::from_json(call), "")
                    .contains("result"));
    json log_out = server_test_access::process(
        *srv_, request::from_json(modern_request(13, "modern/logpush")), "");
    ASSERT_TRUE(log_out.contains("result"));

    EXPECT_EQ(server_test_access::dispatcher_count(*srv_), dispatchers_before);
    EXPECT_EQ(server_test_access::log_level_entries(*srv_), 0u);
    EXPECT_TRUE(srv_->get_active_sessions().empty());
    EXPECT_TRUE(srv_->get_sessions().empty());
    EXPECT_EQ(server_test_access::in_flight_entries(*srv_, ""), 0u);
}

TEST_F(ModernServerFixture, LegacyAndModernInterleaved) {
    srv_ = make_server();
    auto echo = tool_builder("echo").with_description("Echo").build();
    srv_->register_tool(echo, [](const json& args, const std::string&) -> json {
        return json::array({{{"type", "text"}, {"text", args.value("text", "")}}});
    });
    run_stdio();
    start_legacy_session("s1");

    // The legacy session serves its own requests.
    json legacy_list = {{"jsonrpc", "2.0"}, {"id", 20}, {"method", "tools/list"}};
    ASSERT_TRUE(server_test_access::process(*srv_, request::from_json(legacy_list), "s1")
                    .contains("result"));

    // A legacy tools/call bumps the session counter...
    json legacy_call = {{"jsonrpc", "2.0"}, {"id", 21}, {"method", "tools/call"},
                        {"params", {{"name", "echo"}, {"arguments", {{"text", "hi"}}}}}};
    ASSERT_TRUE(server_test_access::process(*srv_, request::from_json(legacy_call), "s1")
                    .contains("result"));

    // ... while the same tool through a modern request does not: the
    // modern request belongs to no session.
    json modern_call_params = modern_params();
    modern_call_params["name"] = "echo";
    modern_call_params["arguments"] = {{"text", "hi"}};
    json modern_call = {{"jsonrpc", "2.0"}, {"id", 22}, {"method", "tools/call"},
                        {"params", modern_call_params}};
    ASSERT_TRUE(server_test_access::process(*srv_, request::from_json(modern_call), "")
                    .contains("result"));

    // An initialized legacy session outranks modern _meta (D7): the very
    // same request riding s1 takes the legacy path, counter and all.
    ASSERT_TRUE(server_test_access::process(*srv_, request::from_json(modern_call), "s1")
                    .contains("result"));

    // The E2 guard where it bites: the stdio transport already owns the
    // pseudo-session's dispatcher, and a client that initialized on it
    // puts it in session_clients_ — but until notifications/initialized
    // lands the routing still treats the request as modern, and the guard
    // must keep the call from counting against the pseudo-session.
    json stdio_init = {{"jsonrpc", "2.0"}, {"id", 23}, {"method", "initialize"},
                       {"params",
                        {{"protocolVersion", "2025-03-26"},
                         {"clientInfo", {{"name", "StdioClient"}, {"version", "1"}}},
                         {"capabilities", json::object()}}}};
    ASSERT_TRUE(server_test_access::process(*srv_, request::from_json(stdio_init), "stdio")
                    .contains("result"));
    ASSERT_TRUE(server_test_access::process(*srv_, request::from_json(modern_call), "stdio")
                    .contains("result"));

    // The session state is exactly what the legacy traffic made it.
    auto sessions = srv_->get_sessions();
    ASSERT_EQ(sessions.size(), 2u);
    for (const auto& s : sessions) {
        if (s.session_id == "s1") {
            // The legacy call, plus the D7 modern request that rode the
            // legacy path.
            EXPECT_EQ(s.tool_call_count, 2u);
        } else {
            EXPECT_EQ(s.session_id, "stdio");
            EXPECT_EQ(s.tool_call_count, 0u);  // the modern call bumped nothing
        }
    }

    // A modern request served beside them created nothing...
    json modern_list = {{"jsonrpc", "2.0"}, {"id", 24}, {"method", "tools/list"},
                        {"params", modern_params()}};
    ASSERT_TRUE(server_test_access::process(*srv_, request::from_json(modern_list), "")
                    .contains("result"));
    EXPECT_EQ(srv_->get_sessions().size(), 2u);
    EXPECT_EQ(server_test_access::dispatcher_count(*srv_), 2u);  // s1 + stdio only
    EXPECT_EQ(server_test_access::log_level_entries(*srv_), 0u);
    EXPECT_EQ(server_test_access::in_flight_entries(*srv_, ""), 0u);

    // ... and the legacy session still serves afterwards.
    EXPECT_TRUE(server_test_access::process(*srv_, request::from_json(legacy_list), "s1")
                    .contains("result"));
}

TEST_F(ModernServerFixture, ModernDuplicateRequestIdRefused) {
    // In-flight tracking is per-request bookkeeping, so the modern path
    // keeps P01's duplicate refusal: stdio matches replies by id, and a
    // second request sharing an in-flight id is refused, not interleaved.
    srv_ = make_server();
    run_stdio();
    auto entered = std::make_shared<std::promise<void>>();
    auto release = std::make_shared<std::promise<void>>();
    // shared_future, not future: the handler lambda is stored in a
    // std::function, so everything it captures must be copyable.
    auto entered_future = entered->get_future().share();
    auto release_future = release->get_future().share();
    srv_->register_method(
        "modern/park",
        [entered, release_future](const json&, const request_context&) -> json {
            entered->set_value();
            release_future.wait();
            return json::object();
        });

    json frame = modern_request(77, "modern/park");
    auto first = std::async(std::launch::async, [&] {
        return server_test_access::process(*srv_, request::from_json(frame), "");
    });
    ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);

    json second = server_test_access::process(*srv_, request::from_json(frame), "");
    ASSERT_TRUE(second.contains("error")) << second.dump();
    EXPECT_EQ(second["error"]["code"], -32600);
    EXPECT_EQ(second["error"]["message"], "Duplicate request id");

    release->set_value();
    ASSERT_EQ(first.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    EXPECT_TRUE(first.get().contains("result"));
    EXPECT_EQ(server_test_access::in_flight_entries(*srv_, ""), 0u);
}

TEST_F(ModernServerFixture, ErasLegacyIgnoresModernMeta) {
    srv_ = make_server(protocol_eras::legacy);
    run_stdio();
    // The modern _meta is ignored: the legacy rules answer untouched.
    json frame = modern_request(31, "tools/list");
    json out = server_test_access::process(*srv_, request::from_json(frame), "");
    ASSERT_TRUE(out.contains("error"));
    EXPECT_EQ(out["error"]["code"], -32600);

    // initialize still works, and with a legacy session even a modern
    // _meta rides the legacy path.
    auto echo = tool_builder("echo").with_description("Echo").build();
    srv_->register_tool(echo,
                        [](const json&, const std::string&) -> json { return json::array(); });
    start_legacy_session("s1");
    json legacy_out = server_test_access::process(*srv_, request::from_json(frame), "s1");
    EXPECT_TRUE(legacy_out.contains("result")) << legacy_out.dump();
}

TEST_F(ModernServerFixture, ErasModernRefusesInitialize) {
    srv_ = make_server(protocol_eras::modern);
    run_stdio();
    auto echo = tool_builder("echo").with_description("Echo").build();
    srv_->register_tool(echo,
                        [](const json&, const std::string&) -> json { return json::array(); });

    // initialize is refused outright, naming the versions the server does
    // serve: the versioning page leaves the code implementation-defined
    // and asks for exactly this diagnostic.
    json init = {{"jsonrpc", "2.0"}, {"id", 32}, {"method", "initialize"},
                 {"params",
                  {{"protocolVersion", "2025-03-26"},
                   {"clientInfo", {{"name", "C"}, {"version", "1"}}},
                   {"capabilities", json::object()}}}};
    json out = server_test_access::process(*srv_, request::from_json(init), "");
    ASSERT_TRUE(out.contains("error"));
    EXPECT_EQ(out["error"]["code"], -32601);
    EXPECT_EQ(out["error"]["data"]["supported"], (json::array({"2026-07-28"})));

    // Even an initialize carrying modern _meta is refused the same way.
    json init_modern = modern_request(33, "initialize");
    json out2 = server_test_access::process(*srv_, request::from_json(init_modern), "");
    ASSERT_TRUE(out2.contains("error"));
    EXPECT_EQ(out2["error"]["code"], -32601);

    // A modern request is still served...
    json modern_out = server_test_access::process(
        *srv_, request::from_json(modern_request(34, "tools/list")), "");
    ASSERT_TRUE(modern_out.contains("result")) << modern_out.dump();

    // ... and a request without modern _meta keeps the legacy rules.
    json plain = {{"jsonrpc", "2.0"}, {"id", 35}, {"method", "tools/list"}};
    json plain_out = server_test_access::process(*srv_, request::from_json(plain), "");
    ASSERT_TRUE(plain_out.contains("error"));
    EXPECT_EQ(plain_out["error"]["code"], -32600);
}

TEST_F(ModernServerFixture, ResourceNotFoundUnderModern) {
    srv_ = make_server();
    run_stdio();
    auto known = std::make_shared<text_resource>("test://known", "known", "text/plain", "");
    known->set_text("x");
    srv_->register_resource("test://known", known);

    // Resource not found is -32602 under modern; the retired -32002 is
    // never emitted, in either era.
    json frame = modern_request(36, "resources/read");
    frame["params"]["uri"] = "test://missing";
    json out = server_test_access::process(*srv_, request::from_json(frame), "");
    ASSERT_TRUE(out.contains("error")) << out.dump();
    EXPECT_EQ(out["error"]["code"], -32602);
    EXPECT_NE(out["error"]["message"].get<std::string>().find("Resource not found"),
              std::string::npos);

    start_legacy_session("s1");
    json legacy_frame = {{"jsonrpc", "2.0"}, {"id", 37}, {"method", "resources/read"},
                         {"params", {{"uri", "test://missing"}}}};
    json legacy_out = server_test_access::process(*srv_, request::from_json(legacy_frame), "s1");
    ASSERT_TRUE(legacy_out.contains("error"));
    EXPECT_EQ(legacy_out["error"]["code"], -32602);
}

TEST_F(ModernServerFixture, UnknownToolIsProtocolError) {
    // The tools page, in 2025-11-25 and 2026-07-28 alike: an unknown tool
    // and a call without a tool name are protocol errors (-32602), not
    // tool results with isError. Invalid arguments stay tool results.
    srv_ = make_server();
    run_stdio();
    auto noop = tool_builder("noop").with_description("Noop").build();
    srv_->register_tool(noop, [](const json&, const request_context&) -> json {
        return json::array();
    });

    json frame = modern_request(38, "tools/call");
    frame["params"]["name"] = "frobnicate";
    json out = server_test_access::process(*srv_, request::from_json(frame), "");
    ASSERT_TRUE(out.contains("error")) << out.dump();
    EXPECT_EQ(out["error"]["code"], -32602);
    EXPECT_EQ(out["error"]["message"], "Unknown tool: frobnicate");

    json nameless = modern_request(39, "tools/call");
    out = server_test_access::process(*srv_, request::from_json(nameless), "");
    ASSERT_TRUE(out.contains("error")) << out.dump();
    EXPECT_EQ(out["error"]["code"], -32602);

    start_legacy_session("s1");
    json legacy_frame = {{"jsonrpc", "2.0"}, {"id", 40}, {"method", "tools/call"},
                         {"params", {{"name", "frobnicate"}}}};
    json legacy_out =
        server_test_access::process(*srv_, request::from_json(legacy_frame), "s1");
    ASSERT_TRUE(legacy_out.contains("error")) << legacy_out.dump();
    EXPECT_EQ(legacy_out["error"]["code"], -32602);

    // Invalid arguments for a known tool remain a tool execution error.
    auto typed = tool_builder("typed")
                     .with_description("Typed")
                     .with_string_param("id", "An id")
                     .build();
    srv_->register_tool(typed, [](const json&, const request_context&) -> json {
        return json::array();
    });
    json bad_args = modern_request(41, "tools/call");
    bad_args["params"]["name"] = "typed";
    bad_args["params"]["arguments"] = {{"id", 42}};
    out = server_test_access::process(*srv_, request::from_json(bad_args), "");
    ASSERT_TRUE(out.contains("result")) << out.dump();
    EXPECT_EQ(out["result"]["isError"], true);
}

TEST_F(ModernServerFixture, MissingCapabilityErrorShape) {
    // The -32021 plumbing: a handler that needs a client capability the
    // request did not declare answers with the schema data shape, on both
    // the modern and the legacy path.
    srv_ = make_server();
    run_stdio();
    srv_->register_method(
        "modern/needs-elicitation",
        [](const json&, const request_context&) -> json {
            throw mcp_exception(
                error_code::missing_required_client_capability,
                "Serving this request needs the elicitation capability",
                missing_required_client_capability_data(json{{"elicitation", json::object()}}));
        });

    json out = server_test_access::process(
        *srv_, request::from_json(modern_request(38, "modern/needs-elicitation")), "");
    ASSERT_TRUE(out.contains("error")) << out.dump();
    EXPECT_EQ(out["error"]["code"], -32021);
    EXPECT_TRUE(out["error"]["data"]["requiredCapabilities"].contains("elicitation"));

    start_legacy_session("s1");
    json legacy_frame = {{"jsonrpc", "2.0"}, {"id", 39},
                         {"method", "modern/needs-elicitation"}};
    json legacy_out =
        server_test_access::process(*srv_, request::from_json(legacy_frame), "s1");
    ASSERT_TRUE(legacy_out.contains("error"));
    EXPECT_EQ(legacy_out["error"]["code"], -32021);
    EXPECT_TRUE(legacy_out["error"]["data"]["requiredCapabilities"].contains("elicitation"));
}

// ---------------------------------------------------------------------------
// The finisher and server/discover (stage 8)
// ---------------------------------------------------------------------------

// Registers one of each registrable thing, so the four list methods, the two
// request methods that carry names, and resources/read all exist.
static void register_everything(server& srv) {
    srv.register_tool(tool_builder("noop").with_description("Noop").build(),
                      [](const json&, const std::string&) -> json { return json::array(); });
    auto res = std::make_shared<text_resource>("test://r", "r", "text/plain", "");
    res->set_text("x");
    srv.register_resource("test://r", res);
    srv.register_resource_template(
        "test://items/{id}", "item", "application/json", "Item by ID",
        [](const std::string& uri, const std::map<std::string, std::string>& params,
           const std::string&) -> json {
            return {{"uri", uri}, {"mimeType", "application/json"},
                    {"text", params.at("id")}};
        });
    prompt greet;
    greet.name = "greet";
    greet.description = "Greet";
    srv.register_prompt(greet, [](const json&, const std::string&) -> json {
        return {{"description", "A greeting"}, {"messages", json::array()}};
    });
}

TEST_F(ModernServerFixture, DiscoverResultShape) {
    srv_ = make_server();
    run_stdio();

    json out = server_test_access::process(
        *srv_, request::from_json(modern_request(100, "server/discover")), "");
    ASSERT_TRUE(out.contains("result")) << out.dump();
    const json& result = out["result"];

    // The finisher's defaults land on every modern result...
    EXPECT_EQ(result["resultType"], "complete");
    EXPECT_GE(result["ttlMs"].get<int64_t>(), 0);
    EXPECT_EQ(result["cacheScope"], "private");
    // ...and discover adds its own payload.
    EXPECT_TRUE(result["supportedVersions"].is_array());
    EXPECT_FALSE(result["supportedVersions"].empty());
    EXPECT_TRUE(result["capabilities"].is_object());
    EXPECT_FALSE(result.contains("instructions"));
    ASSERT_TRUE(result.contains("_meta")) << result.dump();
    EXPECT_EQ(result["_meta"][kServerInfoKey]["name"], "ModernCoreTestServer");
    EXPECT_EQ(result["_meta"][kServerInfoKey]["version"], "1.0.0");
}

TEST_F(ModernServerFixture, DiscoverSupportedVersionsPerEra) {
    srv_ = make_server(protocol_eras::both);
    run_stdio();
    json both = server_test_access::process(
        *srv_, request::from_json(modern_request(101, "server/discover")), "");
    ASSERT_TRUE(both.contains("result")) << both.dump();
    const json& sv = both["result"]["supportedVersions"];
    ASSERT_FALSE(sv.empty());
    // Modern first, then the legacy versions.
    EXPECT_EQ(sv[0], "2026-07-28");
    EXPECT_EQ(sv.size(), supported_mcp_versions(protocol_eras::both).size());

    srv_.reset();
    srv_ = make_server(protocol_eras::modern);
    run_stdio();
    json modern_only = server_test_access::process(
        *srv_, request::from_json(modern_request(102, "server/discover")), "");
    ASSERT_TRUE(modern_only.contains("result")) << modern_only.dump();
    EXPECT_EQ(modern_only["result"]["supportedVersions"],
              (json::array({"2026-07-28"})));
}

TEST_F(ModernServerFixture, DiscoverCarriesInstructionsWhenConfigured) {
    srv_ = make_server();
    srv_->set_instructions("Use the tools to get things done.");
    run_stdio();

    json out = server_test_access::process(
        *srv_, request::from_json(modern_request(103, "server/discover")), "");
    ASSERT_TRUE(out.contains("result")) << out.dump();
    EXPECT_EQ(out["result"]["instructions"], "Use the tools to get things done.");
}

TEST_F(ModernServerFixture, ResultTypeOnEveryModernResult) {
    srv_ = make_server();
    register_everything(*srv_);
    run_stdio();

    // Sends one modern request and returns its result, failing the test if
    // the answer is not one.
    auto probe = [&](int id, const std::string& method,
                     json extra_params = json::object()) {
        json frame = modern_request(id, method);
        for (auto& [key, value] : extra_params.items()) {
            frame["params"][key] = value;
        }
        json out = server_test_access::process(*srv_, request::from_json(frame), "");
        if (!out.contains("result")) {
            ADD_FAILURE() << method << " failed: " << out.dump();
            return json::object();
        }
        return out["result"];
    };

    // Every modern result carries resultType, including results that are
    // otherwise empty.
    EXPECT_EQ(probe(110, "tools/list")["resultType"], "complete");
    EXPECT_EQ(probe(111, "prompts/list")["resultType"], "complete");
    EXPECT_EQ(probe(112, "resources/list")["resultType"], "complete");
    EXPECT_EQ(probe(113, "resources/templates/list")["resultType"], "complete");
    EXPECT_EQ(probe(114, "tools/call",
                    json{{"name", "noop"}, {"arguments", json::object()}})["resultType"],
              "complete");
    EXPECT_EQ(probe(115, "prompts/get", json{{"name", "greet"}})["resultType"],
              "complete");
    EXPECT_EQ(probe(116, "resources/read", json{{"uri", "test://r"}})["resultType"],
              "complete");
    EXPECT_EQ(probe(117, "server/discover")["resultType"], "complete");

    // A resultType the handler set itself survives the finisher.
    srv_->register_method(
        "test/own-type",
        [](const json&, const request_context&) -> json {
            return {{"resultType", "custom"}};
        });
    EXPECT_EQ(probe(118, "test/own-type")["resultType"], "custom");

    // Except input_required, which only throwing mcp::input_required sends.
    srv_->register_method(
        "test/input-required",
        [](const json&, const request_context&) -> json {
            return {{"resultType", "input_required"}};
        });
    const json refused = server_test_access::process(
        *srv_, request::from_json(modern_request(120, "test/input-required")), "");
    ASSERT_TRUE(refused.contains("error")) << refused.dump();
    EXPECT_EQ(refused["error"]["code"], -32603);

    // Legacy results are never touched: no resultType, no cache hints.
    start_legacy_session("s1");
    json legacy_frame = {{"jsonrpc", "2.0"}, {"id", 119}, {"method", "tools/list"}};
    json legacy_out =
        server_test_access::process(*srv_, request::from_json(legacy_frame), "s1");
    ASSERT_TRUE(legacy_out.contains("result")) << legacy_out.dump();
    EXPECT_FALSE(legacy_out["result"].contains("resultType"));
    EXPECT_FALSE(legacy_out["result"].contains("ttlMs"));
}

TEST_F(ModernServerFixture, CacheFieldsOnCacheableMethods) {
    server::configuration conf;
    conf.name = "ModernCoreTestServer";
    conf.version = "1.0.0";
    conf.protocol_eras = protocol_eras::both;
    conf.cache_ttl_ms = 1234;
    conf.cache_scope = "public";
    // A per-method override: tools/list gets its own ttl, same scope.
    conf.cache_overrides["tools/list"] =
        server::configuration::cache_override{99, std::nullopt};
    srv_ = std::make_unique<server>(conf);
    register_everything(*srv_);
    run_stdio();

    auto probe = [&](int id, const std::string& method,
                     json extra_params = json::object()) {
        json frame = modern_request(id, method);
        for (auto& [key, value] : extra_params.items()) {
            frame["params"][key] = value;
        }
        json out = server_test_access::process(*srv_, request::from_json(frame), "");
        if (!out.contains("result")) {
            ADD_FAILURE() << method << " failed: " << out.dump();
            return json::object();
        }
        return out["result"];
    };

    // The six cacheable methods carry the configured hints...
    EXPECT_EQ(probe(130, "server/discover")["ttlMs"], 1234);
    EXPECT_EQ(probe(131, "server/discover")["cacheScope"], "public");
    // ...tools/list carries its override...
    EXPECT_EQ(probe(132, "tools/list")["ttlMs"], 99);
    EXPECT_EQ(probe(133, "tools/list")["cacheScope"], "public");
    // ...and the rest carry the configured defaults.
    EXPECT_EQ(probe(134, "prompts/list")["ttlMs"], 1234);
    EXPECT_EQ(probe(135, "resources/list")["cacheScope"], "public");
    EXPECT_EQ(probe(136, "resources/templates/list")["ttlMs"], 1234);
    EXPECT_EQ(probe(137, "resources/read", json{{"uri", "test://r"}})["cacheScope"],
              "public");

    // tools/call and prompts/get are not cacheable: no hints on them.
    EXPECT_FALSE(probe(138, "tools/call",
                       json{{"name", "noop"}, {"arguments", json::object()}})
                     .contains("ttlMs"));
    EXPECT_FALSE(probe(139, "prompts/get", json{{"name", "greet"}})
                     .contains("cacheScope"));
}

TEST_F(ModernServerFixture, ServerInfoMergedNotClobbered) {
    srv_ = make_server();
    run_stdio();
    srv_->register_method(
        "test/meta-own",
        [](const json&, const request_context&) -> json {
            return {{"_meta", {{"own", 1}}}, {"value", 7}};
        });
    srv_->register_method(
        "test/meta-server-info",
        [](const json&, const request_context&) -> json {
            return {{"_meta",
                     {{kServerInfoKey, {{"name", "HandlerServer"}, {"version", "9"}}}}}};
        });

    // The finisher merges into a handler's _meta without clobbering it...
    json out = server_test_access::process(
        *srv_, request::from_json(modern_request(140, "test/meta-own")), "");
    ASSERT_TRUE(out.contains("result")) << out.dump();
    EXPECT_EQ(out["result"]["_meta"]["own"], 1);
    EXPECT_EQ(out["result"]["value"], 7);
    EXPECT_EQ(out["result"]["_meta"][kServerInfoKey]["name"], "ModernCoreTestServer");

    // ...and never overwrites a serverInfo the handler set itself.
    json own_info = server_test_access::process(
        *srv_, request::from_json(modern_request(141, "test/meta-server-info")), "");
    ASSERT_TRUE(own_info.contains("result")) << own_info.dump();
    EXPECT_EQ(own_info["result"]["_meta"][kServerInfoKey]["name"], "HandlerServer");
    EXPECT_EQ(own_info["result"]["_meta"][kServerInfoKey]["version"], "9");
}

// ---------------------------------------------------------------------------
// The per-request log level (stage 8)
// ---------------------------------------------------------------------------

TEST_F(ModernServerFixture, InvalidLogLevelRejected) {
    srv_ = make_server();
    run_stdio();

    // The logging page: an invalid _meta logLevel is rejected with -32602.
    // The accepted set is the eight syslog levels, the same one
    // logging/setLevel validates.
    json bad = modern_request(150, "server/discover", {{kLogLevelKey, "verbose"}});
    json out = server_test_access::process(*srv_, request::from_json(bad), "");
    ASSERT_TRUE(out.contains("error")) << out.dump();
    EXPECT_EQ(out["error"]["code"], -32602);

    // A level that is not even a string is the same rejection.
    json numeric = modern_request(151, "server/discover", {{kLogLevelKey, 42}});
    out = server_test_access::process(*srv_, request::from_json(numeric), "");
    ASSERT_TRUE(out.contains("error")) << out.dump();
    EXPECT_EQ(out["error"]["code"], -32602);

    // A valid level passes validation and the request is served. What the
    // handler then does with the level is tested end to end over stdio.
    json good = modern_request(152, "server/discover", {{kLogLevelKey, "debug"}});
    out = server_test_access::process(*srv_, request::from_json(good), "");
    EXPECT_TRUE(out.contains("result")) << out.dump();
}

TEST_F(ModernServerFixture, LogLevelTriggersStreamedReply) {
    srv_ = make_server();
    run_stdio();

    const std::string sse = "text/event-stream";
    const std::string json_only = "application/json";

    // A modern request carrying logLevel streams even without a progress
    // token: its notifications/message ride the reply stream.
    json modern_log = modern_request(160, "tools/list", {{kLogLevelKey, "debug"}});
    EXPECT_TRUE(server_test_access::wants_streamed_reply(
        *srv_, request::from_json(modern_log), sse));

    // The Accept rule still applies: a client that did not ask for a stream
    // stays inline.
    EXPECT_FALSE(server_test_access::wants_streamed_reply(
        *srv_, request::from_json(modern_log), json_only));

    // A legacy request with a progress token still streams: unchanged.
    json legacy_token = {{"jsonrpc", "2.0"}, {"id", 161}, {"method", "tools/call"},
                         {"params", {{"name", "t"},
                                     {"_meta", {{"progressToken", "p1"}}}}}};
    EXPECT_TRUE(server_test_access::wants_streamed_reply(
        *srv_, request::from_json(legacy_token), sse));

    // Neither trigger: no stream.
    json plain = modern_request(162, "tools/list");
    EXPECT_FALSE(server_test_access::wants_streamed_reply(
        *srv_, request::from_json(plain), sse));

    // Under the legacy era, modern _meta never triggers anything.
    srv_.reset();
    srv_ = make_server(protocol_eras::legacy);
    run_stdio();
    EXPECT_FALSE(server_test_access::wants_streamed_reply(
        *srv_, request::from_json(modern_log), sse));
}
#endif  // _WIN32