/**
 * @file mcp_request_state.cpp
 * @brief The shipped requestState codec.
 */

#include "mcp_request_state.h"

#ifdef MCP_SSL

#include <stdexcept>
#include <utility>

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>

#include "base64.hpp"

namespace mcp {

namespace {

constexpr std::size_t kMinKeyBytes = 32;

std::string to_base64url(const std::string& bytes) {
    return base64::encode(bytes, base64::alphabet::url_filename_safe);
}

// The second half of a sealed state: the payload's MAC, encoded.
std::string encoded_mac(const std::string& key, const std::string& payload) {
    unsigned char mac[EVP_MAX_MD_SIZE];
    unsigned int size = 0;
    if (HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()),
             reinterpret_cast<const unsigned char*>(payload.data()), payload.size(),
             mac, &size) == nullptr) {
        throw std::runtime_error("HMAC-SHA256 failed");
    }
    return to_base64url(std::string(reinterpret_cast<const char*>(mac), size));
}

}  // namespace

hmac_request_state_codec::hmac_request_state_codec(std::string key,
                                                   std::vector<std::string> previous_keys)
    : keys_(std::move(previous_keys)) {
    keys_.insert(keys_.begin(), std::move(key));
    for (const auto& candidate : keys_) {
        if (candidate.size() < kMinKeyBytes) {
            throw std::invalid_argument("a requestState key needs at least 32 bytes");
        }
    }
}

std::string hmac_request_state_codec::seal(const std::string& payload) {
    return to_base64url(payload) + "." + encoded_mac(keys_.front(), payload);
}

std::optional<std::string> hmac_request_state_codec::open(const std::string& sealed) {
    const auto dot = sealed.find('.');
    if (dot == std::string::npos) {
        return std::nullopt;
    }
    const std::string encoded = sealed.substr(0, dot);
    const std::string mac = sealed.substr(dot + 1);

    std::string payload;
    try {
        payload = base64::decode(encoded, base64::alphabet::url_filename_safe);
    } catch (const base64_error&) {
        return std::nullopt;
    }
    // The decoder is lenient; only what seal() would have written passes.
    if (to_base64url(payload) != encoded) {
        return std::nullopt;
    }
    for (const auto& key : keys_) {
        const std::string expected = encoded_mac(key, payload);
        if (expected.size() == mac.size() &&
            CRYPTO_memcmp(expected.data(), mac.data(), mac.size()) == 0) {
            return payload;
        }
    }
    return std::nullopt;
}

}  // namespace mcp

#endif  // MCP_SSL
