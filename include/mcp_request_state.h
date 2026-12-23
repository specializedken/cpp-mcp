/**
 * @file mcp_request_state.h
 * @brief Protection of requestState (2026-07-28 multi-round-trip requests).
 *
 * requestState goes to the client and comes back with the retried request, so
 * the server must treat it as attacker controlled. The library builds what is
 * in it (the caller, an expiry, the method, the request parameters and the
 * application's value) and checks all of that on the way back; a codec only
 * makes sure the bytes come back unchanged.
 */

#ifndef MCP_REQUEST_STATE_H
#define MCP_REQUEST_STATE_H

#include <optional>
#include <string>
#include <vector>

namespace mcp {

/**
 * @class request_state_codec
 * @brief Authenticates the bytes of a requestState
 *
 * Called from any request thread, so it must be thread safe. Servers that are
 * to accept each other's states need the same key; use one key per service.
 */
class request_state_codec {
public:
    virtual ~request_state_codec() = default;

    /**
     * @brief Protect a payload
     * @param payload The bytes the library built
     * @return The requestState to send, as UTF-8 text
     */
    virtual std::string seal(const std::string& payload) = 0;

    /**
     * @brief Recover a payload
     * @param sealed A requestState as a client sent it
     * @return The payload given to seal(), or nothing when sealed is not an
     *         unchanged result of it
     */
    virtual std::optional<std::string> open(const std::string& sealed) = 0;
};

#ifdef MCP_SSL
/**
 * @class hmac_request_state_codec
 * @brief HMAC-SHA256 over the payload, for builds with MCP_SSL
 *
 * It authenticates and does not hide: the client can read the state, the
 * application's value and the principal included. Do not put secrets there,
 * or supply an encrypting codec.
 */
class hmac_request_state_codec : public request_state_codec {
public:
    /**
     * @param key The secret, at least 32 bytes of it
     * @param previous_keys Older keys that open() still accepts, so that a key
     *        can be rotated without refusing the states in flight
     * @throws std::invalid_argument for a key under 32 bytes
     */
    explicit hmac_request_state_codec(std::string key,
                                      std::vector<std::string> previous_keys = {});

    std::string seal(const std::string& payload) override;
    std::optional<std::string> open(const std::string& sealed) override;

private:
    std::vector<std::string> keys_;  // the first one seals
};
#endif

namespace detail {

// Who a requestState is bound to. The transport builds it from the request's
// authentication; no handler sees it.
struct state_caller {
    enum class kind {
        none,       // no authentication configured, or stdio
        principal,  // value is the principal the auth handler reported
        token,      // value is the SHA-256 of the token
        unbindable  // a token, and a build without SHA-256
    };
    kind type = kind::none;
    std::string value;
};

}  // namespace detail
}  // namespace mcp

#endif  // MCP_REQUEST_STATE_H
