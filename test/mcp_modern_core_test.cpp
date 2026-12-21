/**
 * @file mcp_modern_core_test.cpp
 * @brief Tests for the MCP 2026-07-28 core (stage 8).
 *
 * Transport-independent: requests are driven through process_request via
 * server_test_access, so what is tested is the routing, the finisher and
 * the per-request log level, not any particular transport.
 */

#include <gtest/gtest.h>
#include <set>
#include <string>
#include <vector>

#include "mcp_message.h"
#include "mcp_server.h"
#include "server_test_access.h"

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