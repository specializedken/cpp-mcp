/**
 * @file mcp_server_subscriptions.cpp
 * @brief subscriptions/listen (2026-07-28) on both transports.
 */

#include "mcp_server_internal.h"

#include <algorithm>

namespace mcp {

using namespace detail;

json server::modern_capabilities(const registry& reg) {
    json caps = reg.capabilities.is_object() ? reg.capabilities : json::object();
    // A kind is served when the application configured it or registered
    // something of it. Only absent flags are filled: an explicit false is
    // the application's answer.
    const auto advertise = [&caps](const char* kind, bool registered,
                                   std::initializer_list<const char*> flags) {
        if (!caps.contains(kind) && !registered) {
            return;
        }
        json& entry = caps[kind];
        if (entry.is_null()) {
            entry = json::object();
        }
        if (!entry.is_object()) {
            return;
        }
        for (const char* flag : flags) {
            if (!entry.contains(flag)) {
                entry[flag] = true;
            }
        }
    };
    advertise("tools", !reg.tools.empty(), {"listChanged"});
    advertise("prompts", !reg.prompts.empty(), {"listChanged"});
    advertise("resources",
              !reg.resources.empty() || !reg.resource_templates.empty(),
              {"listChanged", "subscribe"});
    return caps;
}

server::listen_outcome server::open_subscription(const request& req,
                                                 const std::string& principal,
                                                 bool stdio) {
    listen_outcome out;
    const auto invalid = [&](const std::string& message) {
        out.error = response::create_error(req.id, error_code::invalid_params, message)
                        .to_json();
        return out;
    };

    if (!req.params.is_object() || !req.params.contains("notifications") ||
        !req.params["notifications"].is_object()) {
        return invalid("Missing or invalid 'notifications' parameter");
    }
    const json& filter = req.params["notifications"];
    for (const char* name : {"toolsListChanged", "promptsListChanged",
                             "resourcesListChanged"}) {
        if (filter.contains(name) && !filter[name].is_boolean()) {
            return invalid(std::string("notifications.") + name + " must be a boolean");
        }
    }
    if (filter.contains("resourceSubscriptions")) {
        const json& uris = filter["resourceSubscriptions"];
        if (!uris.is_array() ||
            !std::all_of(uris.begin(), uris.end(),
                         [](const json& uri) { return uri.is_string(); })) {
            return invalid("notifications.resourceSubscriptions must be an array of strings");
        }
        if (max_resource_subscriptions_ > 0 &&
            uris.size() > max_resource_subscriptions_) {
            return invalid("Too many resource subscriptions");
        }
    }

    // The agreed subset: what the client asked for and this server declares.
    const auto reg = snapshot();
    const json caps = modern_capabilities(*reg);
    const auto declares = [&caps](const char* kind, const char* flag) {
        return caps.contains(kind) && caps[kind].is_object() &&
               caps[kind].contains(flag) && caps[kind][flag] == true;
    };
    auto sub = std::make_shared<subscription>();
    sub->id = req.id;
    sub->principal = principal;
    sub->stdio = stdio;
    json agreed = json::object();
    const auto agree = [&](const char* name, const char* kind, bool& wanted) {
        wanted = filter.contains(name) && filter[name].get<bool>() &&
                 declares(kind, "listChanged");
        if (wanted) {
            agreed[name] = true;
        }
    };
    agree("toolsListChanged", "tools", sub->tools_changed);
    agree("promptsListChanged", "prompts", sub->prompts_changed);
    agree("resourcesListChanged", "resources", sub->resources_changed);
    if (filter.contains("resourceSubscriptions") && declares("resources", "subscribe")) {
        json uris = json::array();
        for (const auto& entry : filter["resourceSubscriptions"]) {
            const std::string uri = entry.get<std::string>();
            bool known = reg->resources.count(uri) != 0;
            for (const auto& tmpl : reg->resource_templates) {
                if (known) {
                    break;
                }
                std::map<std::string, std::string> captures;
                known = match_uri_template(tmpl.uri_template, uri, captures);
            }
            if (known && sub->resource_uris.insert(uri).second) {
                uris.push_back(uri);
            }
        }
        if (!uris.empty()) {
            agreed["resourceSubscriptions"] = std::move(uris);
        }
    }

    const json subscription_meta = {{kMetaSubscriptionId, req.id}};
    const json ack = {{"jsonrpc", "2.0"},
                      {"method", "notifications/subscriptions/acknowledged"},
                      {"params", {{"_meta", subscription_meta},
                                  {"notifications", agreed}}}};
    sub->queue.push_back(wire(ack));
    const json result = finish_modern_result(
        req.method, json{{"_meta", subscription_meta}});
    std::string closing = wire(response::create_success(req.id, result).to_json());
    if (stdio) {
        // Over stdio the server also says which request it tore down. One
        // message, two lines: the id is free only once both are on the way.
        closing += "\n" + wire({{"jsonrpc", "2.0"},
                                {"method", "notifications/cancelled"},
                                {"params", {{"requestId", req.id},
                                            {"_meta", subscription_meta}}}});
    }
    sub->final_messages.push_back(std::move(closing));

    {
        std::lock_guard<std::mutex> lock(subscriptions_mutex_);
        // running_ is read under this lock: stop_impl() clears it before it
        // ends the subscriptions, so none can be added behind that sweep.
        bool full = !running_ || (max_subscriptions_ > 0 &&
                                  subscriptions_.size() >= max_subscriptions_);
        if (!full && !principal.empty() && max_subscriptions_per_principal_ > 0) {
            const auto held = std::count_if(
                subscriptions_.begin(), subscriptions_.end(),
                [&](const auto& other) { return other->principal == principal; });
            full = static_cast<size_t>(held) >= max_subscriptions_per_principal_;
        }
        if (!full) {
            subscriptions_.push_back(sub);
            out.opened = std::move(sub);
            return out;
        }
    }
    out.busy = true;
    out.error = response::create_error(req.id, error_code::internal_error, "Server busy")
                    .to_json();
    return out;
}

void server::close_subscription(const std::shared_ptr<subscription>& sub) {
    std::lock_guard<std::mutex> lock(subscriptions_mutex_);
    subscriptions_.erase(
        std::remove(subscriptions_.begin(), subscriptions_.end(), sub),
        subscriptions_.end());
}

void server::end_all_subscriptions() {
    std::lock_guard<std::mutex> lock(subscriptions_mutex_);
    for (const auto& sub : subscriptions_) {
        // Events not yet written are dropped, so a slow reader cannot
        // stretch the shutdown, also on a stream a full queue already ended.
        // The acknowledgment stays: nothing may precede it, the result
        // included.
        const size_t kept = sub->ack_unsent ? 1 : 0;
        if (!sub->ending) {
            sub->queue.erase(sub->queue.begin() + kept, sub->queue.end());
            end_subscription(*sub);
        } else if (sub->queue.size() > kept + sub->final_messages.size()) {
            sub->queue.erase(sub->queue.begin() + kept,
                             sub->queue.end() - sub->final_messages.size());
        }
        sub->cv.notify_all();
    }
    stdio_listen_cv_.notify_all();
}

void server::end_subscription(subscription& sub) {
    sub.queue.insert(sub.queue.end(), sub.final_messages.begin(),
                     sub.final_messages.end());
    sub.ending = true;
}

void server::publish(const char* method, const std::string* uri,
                     const std::function<bool(const subscription&)>& wanted) {
    size_t overflowed = 0;
    {
        std::lock_guard<std::mutex> lock(subscriptions_mutex_);
        for (const auto& sub : subscriptions_) {
            if (sub->ending || !wanted(*sub)) {
                continue;
            }
            if (max_subscription_queue_ > 0 &&
                sub->queue.size() >= max_subscription_queue_) {
                // What is queued still goes out, then the final result: the
                // client learns it has to listen again and re-read.
                end_subscription(*sub);
                ++overflowed;
            } else {
                json params = {{"_meta", {{kMetaSubscriptionId, sub->id}}}};
                if (uri != nullptr) {
                    params["uri"] = *uri;
                }
                sub->queue.push_back(wire(
                    {{"jsonrpc", "2.0"}, {"method", method}, {"params", params}}));
            }
            sub->cv.notify_all();
        }
        stdio_listen_cv_.notify_all();
    }
    if (overflowed > 0) {
        LOG_WARNING("Ending ", overflowed, " subscription(s): more than ",
                    max_subscription_queue_, " messages waiting");
    }
}

void server::notify_resource_updated(const std::string& uri) {
    publish("notifications/resources/updated", &uri,
            [&uri](const subscription& sub) {
                return sub.resource_uris.count(uri) != 0;
            });
}

void server::dispatch_listen(const request& req, const std::string& principal,
                             httplib::Response& res) {
    listen_outcome outcome = open_subscription(req, principal, false);
    if (!outcome.opened) {
        if (outcome.busy) {
            res.set_header("Retry-After", "1");
            res.status = 503;
        } else {
            res.status = modern_status_for(outcome.error);
        }
        res.set_content(wire(outcome.error), "application/json");
        return;
    }

    const auto sub = std::move(outcome.opened);
    res.set_header("Cache-Control", "no-cache");
    res.set_header("X-Accel-Buffering", "no");
    res.set_chunked_content_provider(
        "text/event-stream",
        [this, sub](size_t, httplib::DataSink& sink) {
            return write_listen_stream(sub, sink);
        },
        // Runs however the response ends, also when the provider was never
        // called, so the subscription cannot outlive its stream.
        [this, sub](bool) { close_subscription(sub); });
}

bool server::cancel_stdio_subscription(const json& id) {
    const std::string key = id.dump();
    std::lock_guard<std::mutex> lock(subscriptions_mutex_);
    const auto it = std::find_if(
        subscriptions_.begin(), subscriptions_.end(),
        [&](const auto& sub) { return sub->stdio && sub->id.dump() == key; });
    if (it == subscriptions_.end()) {
        return false;
    }
    subscriptions_.erase(it);
    return true;
}

void server::drop_stdio_subscriptions() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::lock_guard<std::mutex> subscriptions_lock(subscriptions_mutex_);
    for (const auto& sub : subscriptions_) {
        if (sub->stdio) {
            stdio_pending_.erase(sub->id.dump());
        }
    }
    subscriptions_.erase(
        std::remove_if(subscriptions_.begin(), subscriptions_.end(),
                       [](const auto& sub) { return sub->stdio; }),
        subscriptions_.end());
}

// Writes one message per subscription in turn. It waits for work and on its
// own writes, never on anything else.
void server::stdio_listen_writer() {
    server_thread_scope scope(this);
    size_t turn = 0;
    while (true) {
        std::shared_ptr<subscription> sub;
        std::string message;
        bool closing = false;
        {
            std::unique_lock<std::mutex> lock(subscriptions_mutex_);
            const auto next = [&] {
                const size_t count = subscriptions_.size();
                for (size_t i = 0; i < count; ++i) {
                    const size_t at = (turn + i) % count;
                    if (subscriptions_[at]->stdio && !subscriptions_[at]->queue.empty()) {
                        sub = subscriptions_[at];
                        turn = at + 1;
                        return true;
                    }
                }
                return false;
            };
            bool found = false;
            stdio_listen_cv_.wait(lock, [&] {
                found = next();
                return found || stdio_listen_stop_;
            });
            if (!found) {
                return;  // stopping, and everything queued is written
            }
            message = std::move(sub->queue.front());
            sub->queue.pop_front();
            sub->ack_unsent = false;
            closing = sub->ending && sub->queue.empty();
        }
        if (closing) {
            // Free the id and the slot before the client can read the result.
            // A cancel that got here first wins: nothing is written then.
            std::lock_guard<std::mutex> lock(mutex_);
            std::lock_guard<std::mutex> subscriptions_lock(subscriptions_mutex_);
            const auto it = std::find(subscriptions_.begin(), subscriptions_.end(), sub);
            if (it == subscriptions_.end()) {
                continue;
            }
            subscriptions_.erase(it);
            stdio_pending_.erase(sub->id.dump());
        }
        stdio_write_line(message);
    }
}

void server::join_stdio_listen_writer() {
    if (!stdio_listen_thread_.joinable()) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(subscriptions_mutex_);
        stdio_listen_stop_ = true;
    }
    stdio_listen_cv_.notify_all();
    stdio_listen_thread_.join();
}

// Parks the HTTP worker for the life of the stream. It writes everything in
// one provider call: httplib looks for a server shutdown only between calls,
// so the final result still goes out during stop().
bool server::write_listen_stream(const std::shared_ptr<subscription>& sub,
                                 httplib::DataSink& sink) {
    using clock = std::chrono::steady_clock;
    const std::chrono::milliseconds interval(listen_keepalive_ms_.load());
    auto keepalive_at = clock::now() + interval;
    while (true) {
        std::string message;
        {
            std::unique_lock<std::mutex> lock(subscriptions_mutex_);
            if (sub->queue.empty() && !sub->ending) {
                const auto until_keepalive =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        keepalive_at - clock::now());
                sub->cv.wait_for(
                    lock,
                    std::max(std::chrono::milliseconds(0),
                             std::min(until_keepalive,
                                      std::chrono::milliseconds(MCP_SSE_PEER_CHECK_MS))),
                    [&] { return !sub->queue.empty() || sub->ending; });
            }
            if (!sub->queue.empty()) {
                message = std::move(sub->queue.front());
                sub->queue.pop_front();
                sub->ack_unsent = false;
            } else if (sub->ending) {
                break;
            }
        }
        if (!message.empty()) {
            const std::string frame = "event: message\r\ndata: " + message + "\r\n\r\n";
            if (!sink.write(frame.data(), frame.size())) {
                return false;
            }
        } else {
            // Idle: look for a client that closed the stream.
            if (!sink.is_writable()) {
                return false;
            }
            if (clock::now() < keepalive_at) {
                continue;
            }
            if (!sink.write(":\n\n", 3)) {
                return false;
            }
        }
        keepalive_at = clock::now() + interval;
    }
    sink.done();
    return true;
}

}  // namespace mcp
