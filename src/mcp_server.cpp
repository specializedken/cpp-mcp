/**
 * @file mcp_server.cpp
 * @brief Construction, start and stop.
 */

#include "mcp_server_internal.h"

#include <sys/stat.h>

namespace mcp {

using namespace detail;

namespace {

bool file_exists(const std::string& path) {
    struct stat st;
    return ::stat(path.c_str(), &st) == 0;
}

// Marks threads that run on a server's behalf: its HTTP and legacy pool
// workers, heartbeat and maintenance threads, and whichever thread is running
// its shutdown. Shutdown joins those threads, so stop() and ~server() must
// know when they are on one. Marking the threads, not each callback entry
// point, covers every callback a thread runs, including future ones.
thread_local const mcp::server* current_server = nullptr;

}  // namespace

namespace detail {

server_thread_scope::server_thread_scope(const server* owner) : previous(current_server) {
    current_server = owner;
}

server_thread_scope::~server_thread_scope() { current_server = previous; }

}  // namespace detail

namespace {

// httplib's worker pool, with each request marked as running on a server thread.
class server_task_queue : public httplib::TaskQueue {
  public:
    server_task_queue(const mcp::server* owner, size_t threads, size_t max_queued)
        : owner_(owner), pool_(threads, max_queued) {}
    bool enqueue(std::function<void()> fn) override {
        return pool_.enqueue([owner = owner_, fn = std::move(fn)] {
            server_thread_scope scope(owner);
            fn();
        });
    }
    void shutdown() override { pool_.shutdown(); }

  private:
    const mcp::server* owner_;
    httplib::ThreadPool pool_;
};

}  // namespace

server::server(const server::configuration& conf)
    : host_(conf.host)
    , port_(conf.port)
    , registry_(std::make_shared<registry>(
          registry{conf.name, conf.version, json(), {}, {}, {}, {}, {}}))
    , sse_endpoint_(conf.sse_endpoint)
    , msg_endpoint_(conf.msg_endpoint)
    , mcp_endpoint_(conf.mcp_endpoint)
    , thread_pool_(conf.threadpool_size, conf.max_queued_tasks)
    , max_sessions_(conf.max_sessions)
    , session_timeout_(conf.session_timeout)
    , allowed_origins_(conf.allowed_origins)
    , allowed_hosts_(conf.allowed_hosts)
    , enable_legacy_sse_transport_(conf.enable_legacy_sse_transport)
    , require_accept_header_(conf.require_accept_header)
    , expose_error_details_(conf.expose_error_details)
    , auth_resource_metadata_url_(conf.auth_resource_metadata_url)
    , max_request_body_size_(conf.max_request_body_size)
    , max_json_depth_(conf.max_json_depth)
    , max_queued_http_requests_(conf.max_queued_http_requests)
    , http_thread_pool_size_(conf.http_thread_pool_size > 0 ? conf.http_thread_pool_size : 64)
    , read_timeout_sec_(conf.read_timeout_sec)
    , write_timeout_sec_(conf.write_timeout_sec)
    , keep_alive_timeout_sec_(conf.keep_alive_timeout_sec)
    , max_concurrent_calls_(conf.max_concurrent_calls)
    , protocol_eras_(conf.protocol_eras)
    , cache_ttl_ms_(conf.cache_ttl_ms)
    , cache_scope_(conf.cache_scope)
    , cache_overrides_(conf.cache_overrides)
{
    max_subscriptions_ = conf.max_subscriptions;
    max_subscriptions_per_principal_ = conf.max_subscriptions_per_principal;
    max_subscription_queue_ = conf.max_subscription_queue;
    max_resource_subscriptions_ = conf.max_resource_subscriptions;
    request_state_codec_ = conf.request_state_codec;
    request_state_ttl_sec_ = conf.request_state_ttl_sec;
    max_request_state_bytes_ = conf.max_request_state_bytes;

    #ifdef MCP_SSL
    if (conf.ssl.server_cert_path && conf.ssl.server_private_key_path) {
        if (!file_exists(*conf.ssl.server_cert_path)) {
            LOG_ERROR("SSL certificate file '", *conf.ssl.server_cert_path, "' not found");
        }

        if (!file_exists(*conf.ssl.server_private_key_path)) {
            LOG_ERROR("SSL key file '", *conf.ssl.server_private_key_path, "' not found");
        }

        http_server_ = std::make_unique<httplib::SSLServer>(conf.ssl.server_cert_path->c_str(),
            conf.ssl.server_private_key_path->c_str());
    } else {
        http_server_ = std::make_unique<httplib::Server>();
    }
    #else
     http_server_ = std::make_unique<httplib::Server>();
    #endif

    // Override httplib's default task queue (max(8, hardware_concurrency()-1)).
    // Each active SSE chunked content provider parks one httplib worker for
    // the lifetime of the stream, which on small embedded hosts (4-core
    // NanoPi) means a handful of concurrent clients can starve the server of
    // capacity to handle anything else — including the POST traffic those
    // same SSE clients depend on. Setting our own pool size decouples the
    // ceiling from hardware_concurrency.
    unsigned int pool_size = http_thread_pool_size_;
    size_t max_queued_http_requests = max_queued_http_requests_;
    http_server_->new_task_queue = [this, pool_size,
                                    max_queued_http_requests]() -> httplib::TaskQueue* {
        return new server_task_queue(this, pool_size, max_queued_http_requests);
    };

    if (max_request_body_size_ > 0) {
        http_server_->set_payload_max_length(max_request_body_size_);
    }

    http_server_->set_exception_handler([this](const httplib::Request& req,
                                               httplib::Response& res,
                                               std::exception_ptr ep) {
        try {
            if (ep) {
                std::rethrow_exception(ep);
            }
        } catch (const std::exception& e) {
            LOG_ERROR("Unhandled HTTP handler exception: ", log_safe(e.what()));
        } catch (...) {
            LOG_ERROR("Unhandled unknown HTTP handler exception");
        }

        // set_cors_headers only emits headers for an allowed Origin, so
        // this is safe (and useful) for any request that got this far.
        set_cors_headers(req, res, "GET, POST, DELETE, OPTIONS");
        set_jsonrpc_error(res, 500, nullptr, error_code::internal_error, "Internal error");
    });

    // server/discover is the modern era's entry point, and servers MUST
    // implement it. Installed unconditionally: unlike the list handlers it
    // does not depend on anything having been registered. The finisher adds
    // resultType, the server info and the cache hints on the way out.
    if (method_handlers_.find("server/discover") == method_handlers_.end()) {
        method_handlers_["server/discover"] =
            [this](const json& params, const request_context& ctx) -> json {
                auto reg = snapshot();
                json result;
                result["supportedVersions"] = supported_mcp_versions(protocol_eras_);
                // The capability set is open and app-configured; report it
                // as configured. A null default becomes an empty object,
                // which is what the schema asks for.
                // A modern caller is also told which change notifications
                // subscriptions/listen will deliver.
                if (ctx.modern_request) {
                    result["capabilities"] = modern_capabilities(*reg);
                } else {
                    result["capabilities"] =
                        reg->capabilities.is_object() ? reg->capabilities : json::object();
                }
                if (!reg->instructions.empty()) {
                    result["instructions"] = reg->instructions;
                }
                return result;
            };
    }
}

server::~server() {
    if (current_server == this) {
        // Shutdown joins this thread and then frees state it is still using.
        LOG_ERROR("mcp::server destroyed from one of its own threads; "
                  "destroy it from a thread the server does not own");
        std::terminate();
    }
    stop();
}

bool server::start(bool blocking) {
    if (stop_in_progress_) {
        return false;
    }
    if (running_) {
        return true;  // Already running
    }
    
    LOG_INFO("Starting MCP server on ", host_, ":", port_);

    if (request_state_codec_ && request_state_ttl_sec_ == 0) {
        LOG_WARNING("request_state_ttl_sec is 0: every requestState has expired "
                    "by the time it comes back");
    }
#ifndef MCP_SSL
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (request_state_codec_ && (auth_handler_ || detailed_auth_handler_)) {
            LOG_WARNING("Built without MCP_SSL: no requestState is sent to or "
                        "accepted from an authenticated caller unless the auth "
                        "handler reports a principal");
        }
    }
#endif

    // Origin/Host gate: runs for every request -- including OPTIONS and the
    // static files of set_mount_point -- before any route, so no handler can
    // be reached through a rebinding Host or a cross-site Origin. httplib
    // replaces a previously installed handler, so restarting does not stack
    // gates.
    http_server_->set_pre_routing_handler(
        [this](const httplib::Request& req, httplib::Response& res) {
            return guard_request(req, res);
        });

    // Setup CORS handling
    http_server_->Options(".*", [this](const httplib::Request& req, httplib::Response& res) {
        // Under the modern era only POST exists; the preflight says so.
        const bool modern_only = protocol_eras_ == protocol_eras::modern;
        set_cors_headers(req, res,
                         modern_only ? "POST, OPTIONS" : "GET, POST, DELETE, OPTIONS",
                         modern_only);
        res.status = 204; // No Content
    });

    if (enable_legacy_sse_transport_) {
        // Setup JSON-RPC endpoint (legacy HTTP+SSE transport)
        http_server_->Post(msg_endpoint_.c_str(), [this](const httplib::Request& req, httplib::Response& res) {
            this->handle_jsonrpc(req, res);
            LOG_INFO(req.remote_addr, ":", req.remote_port, " - \"POST ", log_safe(req.path),
                     " HTTP/1.1\" ", res.status);
        });

        // Setup SSE endpoint (legacy 2024-11-05 transport)
        http_server_->Get(sse_endpoint_.c_str(), [this](const httplib::Request& req, httplib::Response& res) {
            this->handle_sse(req, res);
            LOG_INFO(req.remote_addr, ":", req.remote_port, " - \"GET ", log_safe(req.path),
                     " HTTP/1.1\" ", res.status);
        });
    }

    // Streamable HTTP transport (2025-03-26)
    http_server_->Post(mcp_endpoint_.c_str(), [this](const httplib::Request& req, httplib::Response& res) {
        this->handle_mcp_post(req, res);
        LOG_INFO(req.remote_addr, ":", req.remote_port, " - \"POST ", log_safe(req.path),
                 " HTTP/1.1\" ", res.status);
    });

    http_server_->Get(mcp_endpoint_.c_str(), [this](const httplib::Request& req, httplib::Response& res) {
        this->handle_mcp_get(req, res);
        LOG_INFO(req.remote_addr, ":", req.remote_port, " - \"GET ", log_safe(req.path),
                 " HTTP/1.1\" ", res.status);
    });

    http_server_->Delete(mcp_endpoint_.c_str(), [this](const httplib::Request& req, httplib::Response& res) {
        this->handle_mcp_delete(req, res);
        LOG_INFO(req.remote_addr, ":", req.remote_port, " - \"DELETE ", log_safe(req.path),
                 " HTTP/1.1\" ", res.status);
    });
    
    start_maintenance_thread();

    // SO_REUSEADDR only -- explicitly NOT httplib's default, which sets
    // SO_REUSEPORT wherever the platform defines it (Linux, macOS). Under
    // SO_REUSEPORT a second process binds the same port happily and the
    // kernel load-balances connections between them, so two servers both
    // report success and each sees an arbitrary half of the traffic. For a
    // control interface that is worse than failing: the operator gets a
    // server that works when tested and drops requests in production.
    //
    // SO_REUSEADDR keeps the property actually wanted -- rebinding a port
    // left in TIME_WAIT by a previous run, so a restart does not have to
    // wait -- while still refusing a port another live listener holds.
    http_server_->set_socket_options([](socket_t sock) {
        int yes = 1;
#ifdef _WIN32
        setsockopt(sock,
                   SOL_SOCKET,
                   SO_REUSEADDR,
                   reinterpret_cast<const char*>(&yes),
                   sizeof(yes));
#else
        setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
#endif
    });

    // Socket timeouts: httplib applies these per connection in its accept
    // loop (SO_RCVTIMEO/SO_SNDTIMEO and select-based probes), so they must
    // be in place before the listener starts. They bound slow-request holds
    // and stalled-peer writes; healthy SSE streams are unaffected (see the
    // configuration fields for the exact semantics).
    http_server_->set_read_timeout(read_timeout_sec_);
    http_server_->set_write_timeout(write_timeout_sec_);
    http_server_->set_keep_alive_timeout(keep_alive_timeout_sec_);

    // A cap at or above the worker count (or unlimited) lets admitted calls
    // occupy every worker, which is exactly the starvation the cap exists to
    // prevent. Warn once; do not refuse -- the host may have a reason.
    if (max_concurrent_calls_ == 0 || max_concurrent_calls_ >= http_thread_pool_size_) {
        LOG_WARNING("max_concurrent_calls (", max_concurrent_calls_,
                    ") is not below http_thread_pool_size (", http_thread_pool_size_,
                    "): slow calls can occupy every worker and starve other methods");
    }

    // Every open listen stream parks a worker for as long as it lives.
    if (max_subscriptions_ == 0 || max_concurrent_calls_ == 0 ||
        std::uint64_t{max_subscriptions_} + max_concurrent_calls_ >=
            http_thread_pool_size_) {
        LOG_WARNING("max_subscriptions (", max_subscriptions_,
                    ") plus max_concurrent_calls (", max_concurrent_calls_,
                    ") is not below http_thread_pool_size (", http_thread_pool_size_,
                    "): listen streams and slow calls can occupy every worker");
    }

    // Bind on THIS thread, so start() returns the bind outcome as a fact.
    //
    // listen() bundles bind and accept-loop, so running it on the worker
    // made failure observable only asynchronously: start() returned true
    // for a server that never bound, and a host could do no better than
    // poll is_running() or probe the port with a TCP connect. Neither is
    // sound -- the listener may not have reached its failure yet, and on
    // platforms that set SO_REUSEPORT a successful connect does not even
    // prove who owns the port. bind_to_port() answers definitively before
    // any of that guesswork starts.
    if (!http_server_->bind_to_port(host_.c_str(), port_)) {
        stop_maintenance_thread();
        LOG_ERROR("Failed to bind ", host_, ":", port_);
        return false;
    }

    // Set before spawning, not after. The old order let a listener that
    // failed instantly clear running_ and then have it overwritten with
    // true by this thread, latching "running" onto a dead server.
    running_ = true;
    started_ = true;

    auto listener = std::make_shared<std::promise<bool>>();
    auto listened = listener->get_future();
    server_thread_ = std::make_unique<std::thread>([this, listener]() {
        LOG_INFO("Serving on ", host_, ":", port_);
        const bool clean = http_server_->listen_after_bind();
        if (!clean) {
            LOG_ERROR("Accept loop ended unexpectedly on ", host_, ":", port_);
            http_server_->decommission();
            running_ = false;
            stop_maintenance_thread();
        }
        listener->set_value(clean);
    });
    // httplib::stop() only closes a running accept loop. A successful bind
    // alone is insufficient: an immediate stop could otherwise happen
    // before listen_after_bind sets its running flag, and then join forever.
    http_server_->wait_until_ready();
    if (!blocking) {
        return running_;
    }
    // Blocking mode waits for the same listener thread instead of serving
    // on this one, so stop() can join the request workers in both modes.
    LOG_INFO("Starting server in blocking mode");
    return listened.get();
}

void server::stop() {
    // Clears stop_in_progress_ however the shutdown ends, so a throw cannot
    // leave start() refusing and every later stop() waiting forever.
    struct stop_guard {
        server& self;
        ~stop_guard() {
            {
                std::lock_guard<std::mutex> lock(self.stop_mutex_);
                self.stop_in_progress_ = false;
            }
            self.stop_cv_.notify_all();
        }
    };

    std::unique_lock<std::mutex> lock(stop_mutex_);
    if (current_server == this) {
        // Shutdown joins this thread, so it cannot wait for shutdown. Hand it
        // to a thread of its own; a shutdown already running covers this call.
        if (stop_in_progress_) {
            return;
        }
        if (deferred_stop_thread_.joinable()) {
            deferred_stop_thread_.join(); // Finished: it cleared stop_in_progress_.
        }
        // Report stopped at once, as a stop() that waits would. stop_impl()
        // repeats this under mutex_, which orders it with session admission.
        running_ = false;
        stop_in_progress_ = true;
        try {
            deferred_stop_thread_ = std::thread([this] {
                stop_guard guard{*this};
                try {
                    stop_impl();
                } catch (const std::exception& e) {
                    LOG_ERROR("Exception while stopping MCP server: ", log_safe(e.what()));
                } catch (...) {
                    LOG_ERROR("Unknown exception while stopping MCP server");
                }
            });
        } catch (...) {
            stop_in_progress_ = false;
            throw;
        }
        return;
    }

    // Wait out any shutdown already running, re-checking after each join: a
    // callback can start another one while the lock is released.
    while (true) {
        stop_cv_.wait(lock, [this] { return !stop_in_progress_; });
        if (!deferred_stop_thread_.joinable()) {
            break;
        }
        std::thread finished = std::move(deferred_stop_thread_);
        lock.unlock();
        finished.join();
        lock.lock();
    }
    if (!started_) {
        return; // Never started, or a shutdown already completed since.
    }
    stop_in_progress_ = true;
    lock.unlock();
    stop_guard guard{*this};
    stop_impl();
}

void server::stop_impl() {
    // Cleanup hooks below may call stop() again. On a marked thread that sees
    // the shutdown in progress and returns, instead of waiting on itself.
    server_thread_scope scope(this);

    // Admission checks and publishing new sessions use this same mutex.
    // is_cancelled() reports true from here on.
    {
        std::lock_guard<std::mutex> lock(mutex_);
        running_ = false;
    }
    // Listen streams end with their final result. Queued now, so their
    // writers can finish before anything below joins them.
    end_all_subscriptions();
    // Close every streamed-reply route before anything joins: the sweep
    // moves the whole table out under the routing lock, then closes each
    // stream outside both locks, so providers wake at once and no route can
    // appear after it (registration reads running_ under the same lock, and
    // the store above precedes this one — both orders of the race are
    // closed: a registration that landed before the sweep gets its stream
    // closed here, one that comes after sees running_ false and is refused).
    {
        std::map<std::string, std::map<std::string, std::shared_ptr<event_dispatcher>>> routes;
        {
            std::lock_guard<std::mutex> lk(stream_routes_mutex_);
            routes.swap(stream_routes_);
        }
        for (auto& session_routes : routes) {
            for (auto& entry : session_routes.second) {
                // The same stream can sit under two keys (token and id);
                // close() is idempotent, so no dedup needed.
                entry.second->close();
            }
        }
    }
    // A stdio reader parked in poll would otherwise outlive this shutdown
    // and touch freed state. Signal it and wait for the transport to be
    // gone: running handlers finish against the still-live session and
    // their replies reach the wire, queued-but-unstarted ones drop, the
    // session closes exactly once, and nothing writes to the stdio fds
    // after this returns.
    if (stdio_active_.load()) {
        stdio_signal_stop();
        // Admission published the future in the same critical section that
        // made the transport observable as active, so the copy is always
        // valid: one wait covers the whole teardown, however it ends.
        std::shared_future<void> done;
        {
            std::lock_guard<std::mutex> lock(stdio_stop_pipe_mutex_);
            done = stdio_done_;
        }
        done.wait();
    }
    http_server_->stop();
    stop_maintenance_thread();

    std::vector<std::string> sessions;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& entry : session_dispatchers_) {
            sessions.push_back(entry.first);
        }
    }
    // close_session owns exactly-once state removal and invokes host hooks
    // outside mutex_. Hooks run before the waits below, so a hook can cancel
    // the callbacks those waits are for.
    for (const auto& session_id : sessions) {
        close_session(session_id);
    }

    // The HTTP listener joins its request workers. Admission is already shut
    // down, and closing dispatchers wakes workers serving SSE responses.
    if (server_thread_ && server_thread_->joinable()) {
        server_thread_->join();
    }

    std::map<std::string, sse_thread> threads;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        threads.swap(sse_threads_);
    }
    for (auto& entry : threads) {
        if (entry.second.worker && entry.second.worker->joinable()) {
            entry.second.worker->join();
        }
    }

    // Accepted legacy requests may still be running or queued. The host frees
    // what they use once stop() returns, so they must finish first. Nothing
    // can enqueue more: the HTTP workers that do are joined above.
    thread_pool_.wait_idle();
    started_ = false;
    LOG_INFO("MCP server stopped");
}

void server::reap_finished_sse_threads() {
    std::vector<std::unique_ptr<std::thread>> finished;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = sse_threads_.begin(); it != sse_threads_.end();) {
            if (it->second.finished.wait_for(std::chrono::seconds(0)) ==
                std::future_status::ready) {
                finished.push_back(std::move(it->second.worker));
                it = sse_threads_.erase(it);
            } else {
                ++it;
            }
        }
    }
    for (auto& thread : finished) {
        if (thread && thread->joinable()) {
            thread->join();
        }
    }
}

bool server::is_running() const {
    return running_;
}

void server::set_auth_handler(auth_handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    auth_handler_ = std::move(handler);
    detailed_auth_handler_ = {};
}

void server::set_detailed_auth_handler(detailed_auth_handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    detailed_auth_handler_ = std::move(handler);
    auth_handler_ = {};
}

bool server::set_mount_point(const std::string& mount_point, const std::string& dir, httplib::Headers headers) {
    return http_server_->set_mount_point(mount_point, dir, headers);
}

}  // namespace mcp
