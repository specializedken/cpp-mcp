/**
 * @file mcp_stdio_stall_test.cpp
 * @brief stop() against an idle stdio client, and one that does not read.
 */

#include "stdio_test_fixture.h"

#ifndef _WIN32

#include <fcntl.h>

namespace {

// More than any pipe buffer these tests may meet.
constexpr size_t kBigReply = 1024 * 1024;

class StdioStallTest : public StdioTest {
protected:
    void start() {
        srv_ = make_server();
        srv_->register_tool(tool_builder("big").with_description("Big").build(),
                            [](const json&, const std::string&) -> json {
                                return json::array({{{"type", "text"},
                                                     {"text", std::string(kBigReply, 'x')}}});
                            });
        run_stdio();
        wait_stdio_active();
    }

    void call_big(int id) {
        write_frame(rpc_frame(id, "tools/call",
                              {{"name", "big"}, {"arguments", json::object()}}));
    }

    // Some output is there, so a writer is at work.
    bool wait_output() {
        struct pollfd pfd = {out_pipe_[0], POLLIN, 0};
        return ::poll(&pfd, 1, 3000) == 1;
    }

    // stop() on its own thread. When it does not come back in time, stdin is
    // closed and stdout drained: the test fails instead of hanging the suite.
    void expect_stop_returns() {
        auto stopped = std::async(std::launch::async, [this] { srv_->stop(); });
        if (stopped.wait_for(std::chrono::seconds(4)) == std::future_status::ready) {
            return;
        }
        ADD_FAILURE() << "stop() is blocked";
        close_input();
        char buf[65536];
        while (stopped.wait_for(std::chrono::seconds(0)) != std::future_status::ready) {
            struct pollfd pfd = {out_pipe_[0], POLLIN, 0};
            if (::poll(&pfd, 1, 10) == 1 && ::read(out_pipe_[0], buf, sizeof(buf)) <= 0) {
                return;
            }
        }
    }
};

// Idle for longer than one poll round, with stdin open and nothing to say.
TEST_F(StdioStallTest, StopReturnsWhenTheClientIsIdle) {
    start();
    handshake();
    std::this_thread::sleep_for(std::chrono::milliseconds(350));
    expect_stop_returns();
}

TEST_F(StdioStallTest, StopReturnsWithAReplyNobodyReads) {
    start();
    handshake();
    call_big(1);
    call_big(2);  // waits for the writer behind the first
    ASSERT_TRUE(wait_output());
    expect_stop_returns();
    EXPECT_EQ(run_.wait_for(std::chrono::seconds(0)), std::future_status::ready);
}

TEST_F(StdioStallTest, StopReturnsWhenTheReaderThreadIsTheOneWriting) {
    start();
    // Refusals are written by the thread that reads stdin. Enough of them
    // fill the pipe, and then that thread no longer sees the stop pipe.
    std::string junk;
    for (int i = 0; i < 4000; ++i) junk += "{\n";
    write_raw(junk);
    ASSERT_TRUE(wait_output());
    expect_stop_returns();
}

TEST_F(StdioStallTest, StopReturnsWithAListenStreamNobodyReads) {
    srv_ = make_server();
    run_stdio();
    wait_stdio_active();
    write_frame(rpc_frame(1, "subscriptions/listen",
                          {{"_meta",
                            {{"io.modelcontextprotocol/protocolVersion", "2026-07-28"},
                             {"io.modelcontextprotocol/clientCapabilities", json::object()}}},
                           {"notifications", {{"toolsListChanged", true}}}}));
    ASSERT_TRUE(wait_output());
    auto extra = tool_builder("extra").with_description("Extra").build();
    // Paced so the queue does not overflow before the pipe is full.
    for (int i = 0; i < 2000; ++i) {
        srv_->register_tool(extra, [](const json&, const std::string&) { return json::array(); });
        if (i % 50 == 0) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    expect_stop_returns();
}

TEST_F(StdioStallTest, StopReturnsAfterEofWithAReplyNobodyReads) {
    start();
    handshake();
    call_big(1);
    ASSERT_TRUE(wait_output());
    close_input();
    expect_stop_returns();
}

// Slow is not stopped: a client that takes its time gets the whole reply,
// and so does one that is still reading when stop() comes.
TEST_F(StdioStallTest, SlowClientStillGetsTheWholeReply) {
    start();
    handshake();
    call_big(1);
    ASSERT_TRUE(wait_output());
    // Longer than the limit that applies during stop().
    std::this_thread::sleep_for(std::chrono::milliseconds(1300));
    const json first = read_frame();
    EXPECT_EQ(first["result"]["content"][0]["text"].get<std::string>().size(), kBigReply);

    call_big(2);
    ASSERT_TRUE(wait_output());
    auto stopped = std::async(std::launch::async, [this] { srv_->stop(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    const json second = read_frame();
    EXPECT_EQ(second["id"], 2);
    EXPECT_EQ(second["result"]["content"][0]["text"].get<std::string>().size(), kBigReply);
    EXPECT_EQ(stopped.wait_for(std::chrono::seconds(3)), std::future_status::ready);
}

// A full non-blocking pipe reports EAGAIN, which is not a dead client.
TEST_F(StdioStallTest, NonBlockingOutputIsWrittenInFull) {
    ASSERT_EQ(0, ::fcntl(out_pipe_[1], F_SETFL, O_NONBLOCK));
    start();
    handshake();
    call_big(1);
    ASSERT_TRUE(wait_output());
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    const json reply = read_frame();
    EXPECT_EQ(reply["result"]["content"][0]["text"].get<std::string>().size(), kBigReply);
}

} // namespace

#endif  // !_WIN32
