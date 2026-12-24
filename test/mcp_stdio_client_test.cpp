/**
 * @file mcp_stdio_client_test.cpp
 * @brief Tests of stdio_client against servers that die, stall or misbehave.
 *
 * The servers are modes of the mcp_stdio_client_test_child helper. POSIX only.
 */

#ifndef _WIN32

#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <pthread.h>
#include <signal.h>

#include "mcp_stdio_client.h"

namespace mcp {
struct stdio_client_test_access {
    static size_t pending_count(stdio_client& client) {
        std::lock_guard<std::mutex> lock(client.response_mutex_);
        return client.pending_requests_.size();
    }
};
} // namespace mcp

namespace {

using namespace mcp;
using namespace std::chrono_literals;

// Far below the client's 60 s request timeout, far above what a loaded
// machine needs
constexpr auto prompt_limit = 20s;

std::unique_ptr<stdio_client> connect(const std::string& mode) {
    auto client = std::make_unique<stdio_client>(std::string(MCP_STDIO_TEST_CHILD) + " " + mode);
    EXPECT_TRUE(client->initialize("test", "1.0"));
    return client;
}

// The message of the mcp_exception `call` throws, or "" if it throws none
template <typename Call>
std::string failure_of(Call&& call) {
    try {
        call();
    } catch (const mcp_exception& e) {
        return e.what();
    }
    return "";
}

// The close-stdin server closes its end a moment after initialize returns
std::string notify_until_failure(stdio_client& client) {
    std::string failure;
    const auto deadline = std::chrono::steady_clock::now() + prompt_limit;
    while (failure.empty() && std::chrono::steady_clock::now() < deadline) {
        failure = failure_of([&] { client.send_notification("poke"); });
        std::this_thread::sleep_for(10ms);
    }
    return failure;
}

sigset_t sigpipe_set() {
    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGPIPE);
    return set;
}

bool sigpipe_blocked() {
    sigset_t mask;
    pthread_sigmask(SIG_BLOCK, nullptr, &mask);
    return sigismember(&mask, SIGPIPE) == 1;
}

bool sigpipe_pending() {
    sigset_t pending;
    sigpending(&pending);
    return sigismember(&pending, SIGPIPE) == 1;
}

// Every test runs with the default SIGPIPE disposition, which kills: other
// tests in this binary start HTTP servers, and cpp-httplib ignores the signal
// for the whole process.
class StdioClientTest : public ::testing::Test {
protected:
    void SetUp() override {
        struct sigaction action{};
        action.sa_handler = SIG_DFL;
        ASSERT_EQ(0, sigaction(SIGPIPE, &action, &previous_));
    }

    void TearDown() override {
        sigaction(SIGPIPE, &previous_, nullptr);
    }

private:
    struct sigaction previous_{};
};

TEST_F(StdioClientTest, WriteToDeadServerThrows) {
    auto client = connect("exit");
    std::this_thread::sleep_for(300ms);

    EXPECT_FALSE(client->is_running());
    EXPECT_NE("", failure_of([&] { client->send_notification("poke"); }));
    EXPECT_NE("", failure_of([&] { client->send_request("ping"); }));
    EXPECT_FALSE(client->ping());
}

TEST_F(StdioClientTest, BrokenPipeThrowsAndForgetsTheRequest) {
    auto client = connect("close-stdin");
    std::this_thread::sleep_for(300ms);

    const std::string failure = failure_of([&] { client->send_request("ping"); });

    EXPECT_NE(std::string::npos, failure.find("Failed to write")) << failure;
    EXPECT_FALSE(client->is_running());
    EXPECT_EQ(0u, stdio_client_test_access::pending_count(*client));
}

TEST_F(StdioClientTest, LeavesSigpipeDispositionAndMaskAlone) {
    ASSERT_FALSE(sigpipe_blocked());
    auto client = connect("close-stdin");

    EXPECT_NE(std::string::npos, notify_until_failure(*client).find("Failed to write"));

    struct sigaction action{};
    ASSERT_EQ(0, sigaction(SIGPIPE, nullptr, &action));
    EXPECT_EQ(SIG_DFL, action.sa_handler);
    EXPECT_FALSE(sigpipe_blocked());
    EXPECT_FALSE(sigpipe_pending());
}

TEST_F(StdioClientTest, KeepsAHostsBlockedSigpipeAsItFoundIt) {
    const sigset_t sigpipe = sigpipe_set();
    sigset_t previous;
    ASSERT_EQ(0, pthread_sigmask(SIG_BLOCK, &sigpipe, &previous));

    for (const bool host_has_one_pending : {false, true}) {
        SCOPED_TRACE(host_has_one_pending);
        if (host_has_one_pending) {
            raise(SIGPIPE);
        }
        auto client = connect("close-stdin");

        EXPECT_NE(std::string::npos, notify_until_failure(*client).find("Failed to write"));

        EXPECT_TRUE(sigpipe_blocked());
        EXPECT_EQ(host_has_one_pending, sigpipe_pending());
    }

    if (sigpipe_pending()) {
        int signal_number = 0;
        sigwait(&sigpipe, &signal_number);
    }
    pthread_sigmask(SIG_SETMASK, &previous, nullptr);
}

TEST_F(StdioClientTest, PendingRequestFailsWhenTheServerExits) {
    auto client = connect("exit-on-request");
    const auto start = std::chrono::steady_clock::now();

    const std::string failure = failure_of([&] { client->send_request("ping"); });

    EXPECT_LT(std::chrono::steady_clock::now() - start, prompt_limit);
    EXPECT_NE(std::string::npos, failure.find("closed the connection")) << failure;
    EXPECT_FALSE(client->is_running());
    EXPECT_NE("", failure_of([&] { client->send_request("ping"); }));
    EXPECT_EQ(0u, stdio_client_test_access::pending_count(*client));
}

// Each side numbers its own requests, so a server's request can carry the id of
// one the client is waiting on.
TEST_F(StdioClientTest, ServerRequestIsNotTakenForAReply) {
    auto client = connect("ask-back");

    const json result = client->send_request("tools/list").result;

    EXPECT_EQ(true, result.value("answered", false)) << result.dump();
}

TEST_F(StdioClientTest, InitializeFailsPromptlyForAMissingCommand) {
    stdio_client client("/nonexistent/mcp-server");
    const auto start = std::chrono::steady_clock::now();

    EXPECT_FALSE(client.initialize("test", "1.0"));

    EXPECT_LT(std::chrono::steady_clock::now() - start, prompt_limit);
    EXPECT_FALSE(client.is_running());
}

TEST_F(StdioClientTest, CanStartAgainAfterTheServerExited) {
    auto client = connect("exit-on-request");
    EXPECT_FALSE(client->ping());

    EXPECT_TRUE(client->initialize("test", "1.0"));
    EXPECT_TRUE(client->is_running());
}

TEST_F(StdioClientTest, IsNotRunningOnceTheServerExitedEvenIfItsPipesStayOpen) {
    auto client = connect("orphan");
    std::this_thread::sleep_for(300ms);

    EXPECT_FALSE(client->is_running());
}

TEST_F(StdioClientTest, LargeMessagesFromSeveralThreadsArriveIntact) {
    auto client = connect("echo");

    std::vector<std::thread> senders;
    for (char letter = 'a'; letter < 'e'; ++letter) {
        senders.emplace_back([&client, letter] {
            const json params = {{"data", std::string(200000, letter)}};
            for (int i = 0; i < 20; ++i) {
                EXPECT_EQ("", failure_of([&] { client->send_notification("large", params); }));
            }
        });
    }
    for (auto& sender : senders) {
        sender.join();
    }

    const json stats = client->send_request("stats").result;
    EXPECT_EQ(80, stats["received"]);
    EXPECT_EQ(0, stats["corrupt"]);
}

TEST_F(StdioClientTest, DestructionAbortsABlockedWrite) {
    auto client = connect("stall");
    stdio_client* raw = client.get();

    auto sender = std::async(std::launch::async, [raw] {
        return failure_of([&] {
            raw->send_notification("large", {{"data", std::string(4 << 20, 'x')}});
        });
    });
    ASSERT_EQ(std::future_status::timeout, sender.wait_for(500ms)) << "the write did not block";

    auto destruction = std::async(std::launch::async, [&client] { client.reset(); });

    ASSERT_EQ(std::future_status::ready, destruction.wait_for(prompt_limit));
    ASSERT_EQ(std::future_status::ready, sender.wait_for(prompt_limit));
    EXPECT_NE("", sender.get());
}

TEST_F(StdioClientTest, DestructionAbortsAWaitingRequest) {
    auto client = connect("stall");
    stdio_client* raw = client.get();

    auto caller = std::async(std::launch::async, [raw] {
        return failure_of([&] { raw->send_request("ping"); });
    });
    ASSERT_EQ(std::future_status::timeout, caller.wait_for(500ms));

    client.reset();

    ASSERT_EQ(std::future_status::ready, caller.wait_for(prompt_limit));
    EXPECT_NE(std::string::npos, caller.get().find("stopping"));
}

TEST_F(StdioClientTest, ServerDoesNotInheritAnotherClientsPipes) {
    auto first = connect("echo");
    const json alone = first->send_request("pipes").result;

    auto second = connect("echo");
    const json beside_another = second->send_request("pipes").result;

    EXPECT_EQ(alone["count"], beside_another["count"]);
}

} // namespace

#endif // _WIN32
