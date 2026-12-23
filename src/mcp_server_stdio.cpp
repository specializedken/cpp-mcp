/**
 * @file mcp_server_stdio.cpp
 * @brief The stdio transport.
 */

#include "mcp_server_internal.h"

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstring>

#ifndef _WIN32
#include <poll.h>
#include <unistd.h>
#else
#include <io.h>
#endif

namespace mcp {

using namespace detail;

namespace {

// How long stop() lets a stdio client take nothing before it gives up on
// writing to it.
constexpr std::chrono::milliseconds kStdioStopStall{1000};

// Splits a stdio byte stream into newline-delimited frames and enforces the
// frame size limit: a line longer than max_frame is dropped whole and
// reported once through on_oversize, so the next frame starts aligned. An
// empty line is skipped, and a trailing partial line at end of input still
// counts as a frame. max_frame of 0 means no limit.
class stdio_frame_splitter {
public:
    stdio_frame_splitter(size_t max_frame,
                         std::function<void(const std::string&)> on_frame,
                         std::function<void()> on_oversize)
        : max_frame_(max_frame), on_frame_(std::move(on_frame)),
          on_oversize_(std::move(on_oversize)) {}

    void feed(const char* data, size_t len) {
        for (size_t i = 0; i < len; ++i) {
            const char c = data[i];
            if (c == '\n') {
                if (discarding_) {
                    discarding_ = false;
                    on_oversize_();
                } else if (!line_.empty()) {
                    on_frame_(line_);
                }
                line_.clear();
            } else if (!discarding_) {
                line_.push_back(c);
                if (max_frame_ > 0 && line_.size() > max_frame_) {
                    discarding_ = true;
                    line_.clear();
                }
            }
        }
    }

    void finish() {
        if (discarding_) {
            discarding_ = false;
            on_oversize_();
        } else if (!line_.empty()) {
            on_frame_(line_);
        }
        line_.clear();
    }

private:
    size_t max_frame_;
    std::function<void(const std::string&)> on_frame_;
    std::function<void()> on_oversize_;
    std::string line_;
    bool discarding_ = false;
};

}  // namespace

// ---------------------------------------------------------------------------
// Stdio transport
// ---------------------------------------------------------------------------

void server::start_stdio() {
    start_stdio_impl(0, 1);
}

void server::start_stdio(int in_fd, int out_fd) {
    start_stdio_impl(in_fd, out_fd);
}

void server::start_stdio_impl(int in_fd, int out_fd) {
    // The whole transport runs on this thread: the reader, the inline
    // notification handlers, and the teardown cleanup hooks. Marking the
    // thread means a stop() raised from any of those takes the deferred
    // path instead of waiting for a shutdown that joins this very thread.
    server_thread_scope scope(this);
    // One server, one transport: refuse while the HTTP side runs or a
    // shutdown is underway. start() refuses while this runs (running_).
    // Plain reads, matching start()'s contract for concurrent callers.
    if (stop_in_progress_) {
        LOG_WARNING("start_stdio refused: shutdown in progress");
        return;
    }
    if (running_) {
        LOG_WARNING("start_stdio refused: server already running");
        return;
    }
    // The done-promise is single-use, so a server object serves the stdio
    // transport at most once; after a clean EOF return, start() remains the
    // way to bring the HTTP transport up. Fast path only: admission
    // re-checks stdio_used_ under the lock, which is the authoritative
    // gate for the single future retrieval.
    if (stdio_used_) {
        LOG_WARNING("start_stdio refused: this server already served stdio");
        return;
    }
    // Clear a stale stop request before admission: from here on a stop from
    // another thread must be seen by the reader (flag or self-pipe byte),
    // and nothing may clear the flag again.
    stdio_stop_requested_ = false;
    if (request_state_codec_ && request_state_ttl_sec_ == 0) {
        LOG_WARNING("request_state_ttl_sec is 0: every requestState has expired "
                    "by the time it comes back");
    }
    // Admit under the pipe mutex, publishing the done-future in the same
    // critical section that flips stdio_active_: a stop() that observes the
    // transport as active can then always copy a valid future afterwards,
    // so its wait needs no retry loop. stdio_used_ moves here with it: the
    // done-promise is single-use, so an admitted run must be the only one
    // that ever retrieves a future from it, however the run exits.
    {
        std::lock_guard<std::mutex> lock(stdio_stop_pipe_mutex_);
        // Re-check under the lock: a caller that passed the early check
        // while a first run was still alive must not be admitted after that
        // run ended, or it would retrieve a second future from the
        // single-use promise and throw out of start_stdio. The exchange
        // stays as the running-transport guard; with the used gate above,
        // it is the defensive one.
        if (stdio_used_) {
            LOG_WARNING("start_stdio refused: this server already served stdio");
            return;
        }
        if (stdio_active_.exchange(true)) {
            LOG_WARNING("start_stdio refused: stdio transport already running");
            return;
        }
        stdio_used_ = true;
        stdio_done_ = stdio_done_promise_.get_future().share();
    }
    // Every exit after admission marks the transport down and releases a
    // waiting stop(); the guard makes that unconditional, the pipe failure
    // below included.
    struct completion_guard {
        server& self;
        ~completion_guard() {
            self.stdio_done_promise_.set_value();
            self.stdio_active_.store(false);
        }
    } completion{*this};
    // The self-pipe is how stop() wakes the reader out of its poll. The
    // mutex is the one stdio_signal_stop reads the fds under; creating the
    // pipe under it keeps that read race-free.
    {
        std::lock_guard<std::mutex> lock(stdio_stop_pipe_mutex_);
        if (pipe(stdio_stop_pipe_) != 0) {
            LOG_ERROR("start_stdio: stop pipe failed: ", std::strerror(errno));
            return;
        }
    }
    // Where the loop ended decides the teardown: EOF drains the pool so
    // every frame read gets its reply; a stop drops queued work and leaves
    // now. Starts true: the Windows path exits only at EOF/error, and an
    // exception before the loop also drains.
    bool eof = true;

    try {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto dispatcher = std::make_shared<event_dispatcher>();
            dispatcher->update_activity();
            session_dispatchers_[stdio_session_id_] = dispatcher;
            // The stdio peer is the process itself: no auth binding.
            session_bindings_[stdio_session_id_] = session_binding{{}, {}};
            running_ = true;
        }
        started_ = true;
        stdio_out_fd_ = out_fd;
        // The maintenance thread runs here too, so the stdio session's
        // exemption from expiry is exercised by the same loop that enforces
        // it for every other session.
        start_maintenance_thread();

        LOG_INFO("Starting MCP server on stdio");

        stdio_frame_splitter splitter(
            max_request_body_size_,
            [this](const std::string& line) { stdio_handle_frame(line); },
            [this]() {
                // Refuse the oversized frame once its newline arrives (or
                // EOF does), then stay aligned with the next frame.
                stdio_write_error(nullptr, error_code::invalid_request,
                                  "Payload too large");
            });

#ifndef _WIN32
        char chunk[4096];
        eof = false;
        while (!eof && !stdio_stop_requested_.load()) {
            struct pollfd pfds[2];
            pfds[0].fd = in_fd;
            pfds[0].events = POLLIN;
            pfds[0].revents = 0;
            pfds[1].fd = stdio_stop_pipe_[0];
            pfds[1].events = POLLIN;
            pfds[1].revents = 0;
            // Bounded rounds: the self-pipe byte is the fast path, the flag
            // check catches a stop() that landed before the pipe existed.
            const int rc = ::poll(pfds, 2, 100);
            if (rc < 0) {
                if (errno == EINTR) {
                    continue;
                }
                LOG_ERROR("start_stdio: poll failed: ", std::strerror(errno));
                break;
            }
            if (pfds[1].revents != 0) {
                break;  // stop() rang the bell
            }
            if (pfds[0].revents == 0) {
                continue;  // nothing to read: a read() here would block
            }
            // POLLIN, POLLHUP or POLLERR all resolve to a read: bytes extend
            // the buffer, 0 bytes is the EOF that ends the loop.
            const ssize_t n = ::read(in_fd, chunk, sizeof(chunk));
            if (n > 0) {
                splitter.feed(chunk, static_cast<size_t>(n));
            } else if (n == 0) {
                eof = true;
            } else if (errno != EINTR) {
                LOG_ERROR("start_stdio: read failed: ", std::strerror(errno));
                eof = true;
            }
        }
#else
        // Windows: a blocking read; stop() takes effect when stdin closes.
        char chunk[4096];
        int n;
        while ((n = _read(in_fd, chunk, sizeof(chunk))) > 0) {
            splitter.feed(chunk, static_cast<size_t>(n));
        }
        if (n < 0) {
            LOG_ERROR("start_stdio: read failed");
        }
#endif
        // A trailing partial line still counts as a frame at EOF. On a stop
        // request pending input is dropped instead: stop means leave now.
        if (eof) {
            splitter.finish();
        }
    } catch (const std::exception& e) {
        LOG_ERROR("start_stdio: reader failed: ", log_safe(e.what()));
    } catch (...) {
        LOG_ERROR("start_stdio: reader failed with an unknown exception");
    }

    // Teardown, branched on how the loop ended. EOF drains first: every frame
    // read from stdin gets its reply before the transport goes down, which
    // the half-close pattern depends on (write, close stdin, read the
    // answers). Tasks still see running_ == true then, and the reader is the
    // only dispatcher and it is parked in wait_idle, so the drain is finite.
    // A stop takes the other branch: close admission so queued-but-unstarted
    // tasks drop without answering, then let running handlers finish against
    // the still-live session and their replies reach the wire. Either way the
    // writer is silenced next, the self-pipe goes away, the session closes so
    // its cleanup hooks run exactly once, and stop() learns start_stdio has
    // returned. The descriptors belong to the caller and stay open.
    if (eof) {
        // A listen never finishes by itself. Dropped first, so handlers that
        // still run publish into nothing.
        drop_stdio_subscriptions();
        thread_pool_.wait_idle();
        std::lock_guard<std::mutex> lock(mutex_);
        running_ = false;
    } else {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            running_ = false;
        }
        // wait_idle outside mutex_: running handlers need it for their
        // in-flight bookkeeping, and holding it here would deadlock them.
        thread_pool_.wait_idle();
        // stop() has done this already; a failed poll has not.
        end_all_subscriptions();
    }
    // Writes the closing messages, if any, before the writer goes dead.
    join_stdio_listen_writer();
    {
        std::lock_guard<std::mutex> lock(stdio_writer_mutex_);
        stdio_writer_dead_ = true;  // nothing writes to the fd afterwards
    }
    {
        std::lock_guard<std::mutex> lock(stdio_stop_pipe_mutex_);
        for (int& fd : stdio_stop_pipe_) {
            if (fd >= 0) {
#ifndef _WIN32
                ::close(fd);
#else
                _close(fd);
#endif
                fd = -1;
            }
        }
    }
    close_session(stdio_session_id_);
    LOG_INFO("stdio transport stopped");
    // The completion guard above fires here: the done-promise is set and
    // the transport marked down on every exit path, including the pipe
    // failure and any exception on the way.
}

void server::stdio_signal_stop() {
    // The flag first: a stop() that lands before the reader is polling must
    // still be seen on the reader's next bounded round.
    stdio_stop_requested_ = true;
    std::lock_guard<std::mutex> lock(stdio_stop_pipe_mutex_);
    if (stdio_stop_pipe_[1] < 0) {
        return;  // torn down already; the flag above carries the request
    }
    // One byte is enough; a full pipe would mean a stop without a reader.
#ifndef _WIN32
    const ssize_t rc = ::write(stdio_stop_pipe_[1], "s", 1);
    (void)rc;
#else
    const int rc = _write(stdio_stop_pipe_[1], "s", 1);
    (void)rc;
#endif
}

void server::stdio_handle_frame(const std::string& line) {
    // The same gates as handle_mcp_post, in the same order, so stdio and
    // both HTTP transports validate identically.
    const auto too_deep = nesting_error(line);
    if (!too_deep.empty()) {
        stdio_write_error(nullptr, error_code::parse_error, too_deep);
        return;
    }
    json body;
    try {
        body = json::parse(line);
    } catch (const json::exception& e) {
        LOG_ERROR("Failed to parse JSON: ", log_safe(e.what()));
        stdio_write_error(nullptr, error_code::parse_error, "Invalid JSON");
        return;
    }
    if (!body.is_object()) {
        stdio_write_error(nullptr, error_code::invalid_request,
                          "JSON-RPC message must be an object");
        return;
    }
    // JSON-RPC responses sent by clients are accepted and ignored, exactly
    // as on the HTTP transports.
    if (!body.contains("method") && body.contains("id") &&
        (body.contains("result") || body.contains("error"))) {
        // A legacy client legitimately answers the requests a legacy
        // session sends it (sampling, roots), so that path stays as it was.
        // A modern client must not send responses at all, and the server
        // sends it no requests: say so on stderr, answer nothing.
        if (!stdio_legacy_active()) {
            LOG_WARNING("stdio: ignoring a JSON-RPC response from the client; "
                        "the server has sent no request to answer");
        }
        return;
    }

    request req;
    try {
        req = parse_jsonrpc_message(body);
    } catch (const mcp_exception& e) {
        stdio_write_error(request_id_or_null(body), e.code(), e.what());
        return;
    } catch (const std::exception& e) {
        LOG_WARNING("Invalid JSON-RPC request: ", log_safe(e.what()));
        stdio_write_error(request_id_or_null(body), error_code::invalid_request,
                          "Invalid JSON-RPC request");
        return;
    }

    if (req.is_notification()) {
        // Notifications are processed inline on the reader thread, like the
        // /mcp handler does: a slow notification handler delays reading the
        // next frame, exactly as a slow handler delays the next HTTP request
        // on that connection. Inline also guarantees that
        // notifications/initialized takes effect before any later request
        // is dispatched, and keeps notifications/cancelled off the pool
        // queue, where a full queue would drop it with no way to report it
        // (a notification has no response path).
        process_request(req, stdio_session_id_, stdio_session_id_);
        return;
    }

    // One id namespace per process, legacy and modern alike: an id is in
    // flight from the moment it is read until its reply is about to be
    // written. The pending record also lets a cancel reach a request that is
    // still queued, where no in-flight entry exists yet.
    const std::string pending_id = req.id.dump();
    bool accepted;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        accepted = stdio_pending_.emplace(pending_id, false).second;
    }
    if (!accepted) {
        stdio_write_error(req.id, error_code::invalid_request,
                          "Duplicate request id");
        return;
    }
    // A modern listen never finishes on its own, so it takes no pool task.
    // It goes through the same checks as any modern request, inline, which
    // also puts it in place before a following cancel is read.
    if (req.method == "subscriptions/listen" && protocol_eras_ != protocol_eras::legacy &&
        !stdio_legacy_active() && req.params.is_object() &&
        req.params.contains("_meta") && req.params["_meta"].is_object() &&
        req.params["_meta"].contains(kMetaProtocolVersion)) {
        if (!stdio_listen_thread_.joinable()) {
            stdio_listen_thread_ = std::thread([this] { stdio_listen_writer(); });
        }
        bool opened = false;
        const json result = process_request(req, stdio_session_id_, stdio_session_id_,
                                            "", &opened);
        if (!opened) {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                stdio_pending_.erase(pending_id);
            }
            stdio_write_line(wire(result));
        }
        return;
    }
    // Requests are dispatched to the thread pool: replies go out as they
    // become ready, not in request order, like the HTTP transport.
    try {
        thread_pool_.enqueue([this, req, pending_id]() {
            // Like the HTTP pool tasks: this runs server code, so stop()
            // raised from inside it must defer instead of waiting for a
            // shutdown that joins this worker.
            server_thread_scope scope(this);
            auto forget_pending = [this, &pending_id]() {
                std::lock_guard<std::mutex> lock(mutex_);
                stdio_pending_.erase(pending_id);
            };
            // Drop work that never started, like the legacy transport does.
            if (!running_) {
                forget_pending();
                return;
            }
            // A modern request the client cancelled gets no reply at all
            // (the stdio page: no further messages for it).
            bool suppressed = false;
            const json result = process_request(
                req, stdio_session_id_, stdio_session_id_, "", &suppressed);
            // The id is free again before the reply is visible, so a client
            // that reuses it the moment it reads the reply is accepted.
            forget_pending();
            if (!suppressed) {
                stdio_write_line(wire(result));
            }
        });
    } catch (const std::exception&) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stdio_pending_.erase(pending_id);
        }
        // Queue full or pool stopped. HTTP answers 503 {"error":"Server
        // busy"} — a status stdio cannot express — so the same condition
        // becomes a JSON-RPC internal error here, keeping the id so the
        // client can correlate it.
        stdio_write_error(req.id, error_code::internal_error, "Server busy");
    }
}

void server::stdio_write_line(const std::string& payload) {
    std::lock_guard<std::mutex> lock(stdio_writer_mutex_);
    if (stdio_writer_dead_ || stdio_out_fd_ < 0) {
        return;
    }
    std::string out = payload;
    out.push_back('\n');
    size_t total = 0;
#ifndef _WIN32
    // Set while a stop() is waiting and the client takes nothing.
    std::optional<std::chrono::steady_clock::time_point> stalled_since;
#endif
    while (total < out.size()) {
#ifdef _WIN32
        const int n = _write(stdio_out_fd_, out.data() + total,
                             static_cast<unsigned int>(out.size() - total));
#else
        // Wait for room in short rounds instead of inside write(), which a
        // client that stopped reading would block forever, and stop() with
        // it. Without a stop() the wait is as long as the client needs.
        struct pollfd pfd;
        pfd.fd = stdio_out_fd_;
        pfd.events = POLLOUT;
        pfd.revents = 0;
        if (::poll(&pfd, 1, 100) == 0) {
            if (stdio_stop_requested_.load()) {
                const auto now = std::chrono::steady_clock::now();
                if (!stalled_since) {
                    stalled_since = now;
                } else if (now - *stalled_since >= kStdioStopStall) {
                    // The rest of this line is lost. Nothing may follow a
                    // partial line, so the writer is dead from here on.
                    stdio_writer_dead_ = true;
                    LOG_WARNING("start_stdio: the client is not reading; "
                                "dropping unwritten output to stop");
                    return;
                }
            }
            continue;
        }
        // Ready, or an error that write() will report. A pipe that polls
        // writable has room for PIPE_BUF bytes, so this much cannot block.
        const ssize_t n =
            ::write(stdio_out_fd_, out.data() + total,
                    std::min<size_t>(out.size() - total, PIPE_BUF));
#endif
        if (n > 0) {
            total += static_cast<size_t>(n);
#ifndef _WIN32
            stalled_since.reset();
#endif
            continue;
        }
        // EAGAIN: the host gave us a non-blocking descriptor.
        if (n < 0 && (errno == EINTR || errno == EAGAIN)) {
            continue;
        }
        // EPIPE and friends: the client is gone. Latch dead so nothing
        // writes again; the complaint goes to stderr (the logger never
        // writes to stdout), so the JSON-RPC stream stays clean either way.
        // Hosts are responsible for SIGPIPE: ignore it or handle EPIPE.
        stdio_writer_dead_ = true;
        LOG_ERROR("start_stdio: write failed: ", std::strerror(errno));
        return;
    }
}

bool server::stdio_legacy_active() const {
    return is_session_initialized(stdio_session_id_);
}

bool server::stdio_pre_cancelled(const std::string& session_id,
                                 const std::string& rid) const {
    // Caller holds mutex_.
    if (session_id != stdio_session_id_) {
        return false;
    }
    auto pending = stdio_pending_.find(rid);
    return pending != stdio_pending_.end() && pending->second;
}

void server::stdio_write_request_scoped(const json& request_id, const json& message) {
    // Only while the request is in flight and not cancelled. The check and
    // the write are not one atomic step: a cancel processed by the reader
    // between them lets this one line out after the cancel was seen. The
    // client cannot tell that line from one written just before it sent the
    // cancel on this single ordered stream, and closing the window would
    // make the reader wait on the writer mutex behind a client that is not
    // draining stdout (a pipe deadlock), so the window is accepted.
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto session = in_flight_requests_.find(stdio_session_id_);
        if (session == in_flight_requests_.end()) {
            return;
        }
        auto running = session->second.find(request_id.dump());
        if (running == session->second.end() || running->second) {
            return;
        }
    }
    stdio_write_line(wire(message));
}

void server::stdio_write_error(const json& id, error_code code,
                               const std::string& message) {
    stdio_write_line(wire(response::create_error(id, code, message).to_json()));
}

}  // namespace mcp
