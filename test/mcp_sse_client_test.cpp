/**
 * @file mcp_sse_client_test.cpp
 * @brief Regression tests for the legacy HTTP+SSE client.
 */

#include "mcp_sse_client.h"

#include <gtest/gtest.h>

#ifndef _WIN32
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

#include <atomic>
#include <chrono>
#include <csignal>
#include <condition_variable>
#include <deque>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace mcp;

// Just enough of the legacy transport to see what the client sends and to
// control what it gets back. Listens on an ephemeral port.
class FakeSseServer {
public:
    FakeSseServer() {
        server_.Get("/sse", [this](const httplib::Request& req, httplib::Response& res) {
            std::shared_ptr<Stream> stream;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                stream_requests_.push_back(req.headers);
                if (refuse_streams_) {
                    res.status = 503;
                    return;
                }
                stream = std::make_shared<Stream>();
                stream->id = static_cast<int>(streams_.size());
                stream->events.push_back("event: endpoint\r\ndata: /message?session_id=" +
                                         std::to_string(stream->id) + "\r\n\r\n");
                streams_.push_back(stream);
            }
            res.set_chunked_content_provider(
                "text/event-stream", [this, stream](size_t, httplib::DataSink& sink) {
                    std::string event;
                    {
                        std::unique_lock<std::mutex> lock(mutex_);
                        changed_.wait_for(lock, std::chrono::milliseconds(20), [&] {
                            return stopping_ || !stream->events.empty();
                        });
                        if (stopping_) {
                            return false;
                        }
                        // A comment when idle, so that a gone peer is noticed.
                        event = ":\n\n";
                        if (!stream->events.empty()) {
                            event = stream->events.front();
                            stream->events.pop_front();
                        }
                    }
                    return sink.write(event.data(), event.size());
                });
        });

        server_.Post("/message", [this](const httplib::Request& req, httplib::Response& res) {
            const json message = json::parse(req.body);
            const auto id = std::stoi(req.get_param_value("session_id"));
            std::lock_guard<std::mutex> lock(mutex_);
            posts_.push_back(req.headers);
            res.status = 202;
            if (!message.contains("id")) {
                return;
            }
            if (message["method"] == "hang") {
                ++hanging_;
                changed_.notify_all();
                return;
            }
            if (message["method"] == "ask-back") {
                // First a request of the server's own that has the same id.
                const json own = {{"jsonrpc", "2.0"}, {"id", message["id"]}, {"method", "roots/list"}};
                streams_[id]->events.push_back("event: message\r\ndata: " + own.dump() + "\r\n\r\n");
            }
            json result = json::object();
            if (message["method"] == "initialize") {
                result["capabilities"] = json::object();
            } else if (message["method"] == "ask-back") {
                result["answered"] = true;
            }
            const json reply = {{"jsonrpc", "2.0"},
                                {"id", message["id"]},
                                {"result", result}};
            streams_[id]->events.push_back("event: message\r\ndata: " + reply.dump() +
                                           "\r\n\r\n");
            changed_.notify_all();
        });

        port_ = server_.bind_to_any_port("127.0.0.1");
        thread_ = std::thread([this] { server_.listen_after_bind(); });
        server_.wait_until_ready();
    }

    ~FakeSseServer() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
            changed_.notify_all();
        }
        server_.stop();
        thread_.join();
    }

    std::string url() const { return "http://127.0.0.1:" + std::to_string(port_); }

    void refuse_streams(bool refuse) {
        std::lock_guard<std::mutex> lock(mutex_);
        refuse_streams_ = refuse;
    }

    std::vector<httplib::Headers> stream_requests() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return stream_requests_;
    }

    std::vector<httplib::Headers> posts() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return posts_;
    }

    // Wait until a "hang" request, which is never answered, has arrived.
    bool wait_for_hanging_request() {
        std::unique_lock<std::mutex> lock(mutex_);
        return changed_.wait_for(lock, std::chrono::seconds(5), [this] { return hanging_ > 0; });
    }

private:
    struct Stream {
        int id = 0;
        std::deque<std::string> events;
    };

    httplib::Server server_;
    std::thread thread_;
    int port_ = 0;
    mutable std::mutex mutex_;
    std::condition_variable changed_;
    std::vector<std::shared_ptr<Stream>> streams_;
    std::vector<httplib::Headers> stream_requests_;
    std::vector<httplib::Headers> posts_;
    int hanging_ = 0;
    bool refuse_streams_ = false;
    bool stopping_ = false;
};

std::string header(const httplib::Headers& headers, const std::string& name) {
    const auto it = headers.find(name);
    return it == headers.end() ? std::string() : it->second;
}

TEST(SseClientRegression, AuthTokenAndCustomHeadersReachStreamAndPosts) {
    FakeSseServer server;
    sse_client client(server.url());
    client.set_auth_token("secret");
    client.set_header("X-Tenant", "a");
    client.set_header("X-Trace", "b");

    ASSERT_TRUE(client.initialize("test", "1"));
    EXPECT_TRUE(client.ping());

    auto requests = server.stream_requests();
    const auto posts = server.posts();
    ASSERT_EQ(1u, requests.size());
    ASSERT_EQ(3u, posts.size()); // initialize, initialized, ping
    requests.insert(requests.end(), posts.begin(), posts.end());
    for (const auto& headers : requests) {
        EXPECT_EQ("Bearer secret", header(headers, "Authorization"));
        EXPECT_EQ("a", header(headers, "X-Tenant"));
        EXPECT_EQ("b", header(headers, "X-Trace"));
        EXPECT_EQ(1u, headers.count("Authorization"));
    }
}

// Each side numbers its own requests, so a server's request can carry the id of
// one the client is waiting on.
TEST(SseClientRegression, ServerRequestIsNotTakenForAReply) {
    FakeSseServer server;
    sse_client client(server.url());
    ASSERT_TRUE(client.initialize("test", "1"));

    const json result = client.send_request("ask-back").result;
    EXPECT_EQ(true, result.value("answered", false)) << result.dump();
}

TEST(SseClientRegression, InitializeTwiceReplacesTheConnection) {
    FakeSseServer server;
    sse_client client(server.url());

    ASSERT_TRUE(client.initialize("test", "1"));
    ASSERT_TRUE(client.initialize("test", "1"));

    EXPECT_EQ(2u, server.stream_requests().size());
    EXPECT_TRUE(client.is_running());
    EXPECT_TRUE(client.ping());
}

TEST(SseClientRegression, InitializeWorksAfterAFailedAttempt) {
    FakeSseServer server;
    sse_client client(server.url());
    client.set_timeout(2);

    server.refuse_streams(true);
    EXPECT_FALSE(client.initialize("test", "1"));
    EXPECT_FALSE(client.is_running());

    server.refuse_streams(false);
    ASSERT_TRUE(client.initialize("test", "1"));
    EXPECT_TRUE(client.ping());
}

TEST(SseClientRegression, ReconnectingFailsRequestsStillWaiting) {
    FakeSseServer server;
    sse_client client(server.url());
    client.set_timeout(20);
    ASSERT_TRUE(client.initialize("test", "1"));

    auto waiting = std::async(std::launch::async, [&] { client.send_request("hang"); });
    ASSERT_TRUE(server.wait_for_hanging_request());

    const auto start = std::chrono::steady_clock::now();
    ASSERT_TRUE(client.initialize("test", "1"));
    EXPECT_THROW(waiting.get(), mcp_exception);
    // Well short of the request timeout.
    EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(10));
    EXPECT_TRUE(client.ping());
}

TEST(SseClientRegression, HeadersMayChangeWhileConnected) {
    FakeSseServer server;
    sse_client client(server.url());

    std::thread setter([&] {
        for (int i = 0; i < 200; ++i) {
            client.set_header("X-Count", std::to_string(i));
            client.set_timeout(10 + i % 2);
        }
    });
    // Each initialize() opens a new stream, which reads the headers.
    for (int i = 0; i < 3; ++i) {
        EXPECT_TRUE(client.initialize("test", "1"));
        EXPECT_TRUE(client.ping());
    }
    setter.join();
}

#ifndef _WIN32
// httplib used to match the status line with std::regex, which recurses for
// every byte: a hostile server could overflow the stack of the client's thread.
TEST(SseClientRegression, SurvivesAnEnormousStatusLine) {
    signal(SIGPIPE, SIG_IGN); // The client may hang up before all is sent.
    const int listener = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_NE(-1, listener);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t length = sizeof(address);
    ASSERT_EQ(0, bind(listener, reinterpret_cast<sockaddr*>(&address), length));
    ASSERT_EQ(0, listen(listener, 1));
    ASSERT_EQ(0, getsockname(listener, reinterpret_cast<sockaddr*>(&address), &length));

    std::atomic<size_t> sent{0};
    std::thread server([&] {
        const int connection = accept(listener, nullptr, nullptr);
        close(listener); // The client's retries are refused.
        char request[4096];
        if (recv(connection, request, sizeof(request), 0) > 0) {
            const std::string reply = "HTTP/1.1 200 " + std::string(200000, 'x') +
                                      "\r\nContent-Length: 0\r\n\r\n";
            while (sent < reply.size()) {
                const auto n = send(connection, reply.data() + sent, reply.size() - sent, 0);
                if (n <= 0) {
                    break;
                }
                sent += static_cast<size_t>(n);
            }
        }
        close(connection);
    });

    sse_client client("http://127.0.0.1:" + std::to_string(ntohs(address.sin_port)));
    client.set_timeout(2);
    EXPECT_FALSE(client.initialize("test", "1"));
    server.join();
    EXPECT_GT(sent.load(), 0u);
}
#endif

TEST(SseClientRegression, DestructionDoesNotWaitOutTheStream) {
    FakeSseServer server;
    const auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < 5; ++i) {
        sse_client client(server.url());
        ASSERT_TRUE(client.initialize("test", "1"));
    }
    // The read timeout is 30 s.
    EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(10));
}

TEST(RequestId, IsUniqueAcrossThreads) {
    constexpr int threads = 8;
    constexpr int per_thread = 2000;
    std::vector<std::vector<int>> ids(threads);
    std::vector<std::thread> workers;
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&ids, t] {
            for (int i = 0; i < per_thread; ++i) {
                ids[t].push_back(request::create("ping").id.get<int>());
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }

    std::set<int> unique;
    for (const auto& list : ids) {
        unique.insert(list.begin(), list.end());
    }
    EXPECT_EQ(static_cast<size_t>(threads * per_thread), unique.size());
    EXPECT_TRUE(request::create("ping").id.is_number_integer());
}

} // namespace
