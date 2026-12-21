/**
 * @file mcp_modern_http_test.cpp
 * @brief Tests for modern Streamable HTTP (stage 9), real HTTP on 127.0.0.1.
 */

#include <gtest/gtest.h>

#include <chrono>
#include <string>
#include <thread>

#include "httplib.h"

// ---------------------------------------------------------------------------
// Vendored httplib: header values of mcp-* headers stay raw
// ---------------------------------------------------------------------------

TEST(VendoredHttplib, McpHeadersKeepRawValuesOthersAreDecoded) {
    httplib::Server svr;
    std::string mcp_name, mcp_param, proto, other;
    svr.Get("/h", [&](const httplib::Request& req, httplib::Response& res) {
        mcp_name = req.get_header_value("Mcp-Name");
        mcp_param = req.get_header_value("mcp-param-x");
        proto = req.get_header_value("MCP-Protocol-Version");
        other = req.get_header_value("X-Other");
        res.set_content("ok", "text/plain");
    });
    const int port = svr.bind_to_any_port("127.0.0.1");
    ASSERT_GT(port, 0);
    std::thread t([&] { svr.listen_after_bind(); });
    svr.wait_until_ready();

    httplib::Client cli("127.0.0.1", port);
    cli.set_connection_timeout(2);
    cli.set_read_timeout(5);
    auto res = cli.Get("/h", {{"Mcp-Name", "100%25"},
                              {"Mcp-Param-X", "%65vil"},
                              {"MCP-Protocol-Version", "2026-07-28"},
                              {"X-Other", "a%20b"}});
    svr.stop();
    t.join();
    ASSERT_TRUE(res);
    EXPECT_EQ(mcp_name, "100%25");
    EXPECT_EQ(mcp_param, "%65vil");
    EXPECT_EQ(proto, "2026-07-28");
    EXPECT_EQ(other, "a b");  // unrelated headers are still decoded
}
