/**
 * @file mcp_sse_client.cpp
 * @brief Implementation of the MCP SSE client
 * 
 * This file implements the client-side functionality for the Model Context Protocol using SSE.
 * Follows the 2024-11-05 basic protocol specification.
 */

#include "mcp_sse_client.h"
#include "base64.hpp"

namespace mcp {

namespace {

void apply_timeouts(httplib::Client& client, int connect_seconds, int io_seconds) {
    client.set_connection_timeout(connect_seconds, 0);
    client.set_read_timeout(io_seconds, 0);
    client.set_write_timeout(io_seconds, 0);
}

} // namespace

sse_client::sse_client(const std::string& scheme_host_port, const std::string& sse_endpoint, bool validate_certificates,
    const std::string& ca_cert_path)
    : scheme_host_port_(scheme_host_port), sse_endpoint_(sse_endpoint) {
    init_client(scheme_host_port, validate_certificates, ca_cert_path);
}

sse_client::~sse_client() {
    std::lock_guard<std::mutex> lifecycle(lifecycle_mutex_);
    close_sse_connection();
}


void sse_client::init_client(const std::string& scheme_host_port, bool validate_certificates, const std::string& ca_cert_path) {
    http_client_ = std::make_unique<httplib::Client>(scheme_host_port.c_str());
    sse_client_ = std::make_unique<httplib::Client>(scheme_host_port.c_str());

    #ifdef MCP_SSL
    http_client_->enable_server_certificate_verification(validate_certificates);
    sse_client_->enable_server_certificate_verification(validate_certificates);
    if (!ca_cert_path.empty()) {
        http_client_->set_ca_cert_path(ca_cert_path.c_str());
        sse_client_->set_ca_cert_path(ca_cert_path.c_str());
    }
    #endif
}

bool sse_client::initialize(const std::string& client_name, const std::string& client_version) {
    LOG_INFO("Initializing MCP client...");

    std::lock_guard<std::mutex> lifecycle(lifecycle_mutex_);
    // A previous connection, or a failed attempt, is torn down first.
    close_sse_connection();

    json capabilities;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        capabilities = capabilities_;
        server_capabilities_ = nullptr;
    }

    request req = request::create("initialize", {
        {"protocolVersion", MCP_VERSION},
        {"capabilities", capabilities},
        {"clientInfo", {
            {"name", client_name},
            {"version", client_version}
        }}
    });
    
    try {
        LOG_INFO("Opening SSE connection...");
        open_sse_connection();
        
        const auto timeout = std::chrono::milliseconds(5000);
        
        {
            std::unique_lock<std::mutex> lock(mutex_);
            
            bool success = endpoint_cv_.wait_for(lock, timeout, [this]() {
                if (!sse_running_) {
                    LOG_WARNING("SSE connection closed, stopping wait");
                    return true;
                }
                if (!msg_endpoint_.empty()) {
                    LOG_INFO("Message endpoint set, stopping wait");
                    return true;
                }
                return false;
            });
            
            if (!success) {
                LOG_WARNING("Condition variable wait timed out");
            }
            
            if (!sse_running_) {
                throw std::runtime_error("SSE connection closed, failed to get message endpoint");
            }
            
            if (msg_endpoint_.empty()) {
                throw std::runtime_error("Timeout waiting for SSE connection, failed to get message endpoint");
            }
            
            LOG_INFO("Successfully got message endpoint: ", msg_endpoint_);
        }

        json result = send_jsonrpc(req);
        
        {
            std::lock_guard<std::mutex> lock(mutex_);
            server_capabilities_ = result["capabilities"];
        }
        
        request notification = request::create_notification("initialized");
        send_jsonrpc(notification);
        
        return true;
    } catch (const std::exception& e) {
        LOG_ERROR("Initialization failed: ", e.what());
        close_sse_connection();
        return false;
    }
}

bool sse_client::ping() {
    request req = request::create("ping", {});
    
    try {
        json result = send_jsonrpc(req);
        return result.empty();
    } catch (...) {
        return false;
    }
}

void sse_client::set_auth_token(const std::string& token) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auth_token_ = token;
    }
    set_header("Authorization", "Bearer " + token);
}

void sse_client::set_header(const std::string& key, const std::string& value) {
    std::lock_guard<std::mutex> lock(mutex_);
    // Sent with each request from here on, including SSE reconnects. The
    // HTTP clients are not touched: another thread may be using them.
    default_headers_[key] = value;
}

httplib::Headers sse_client::request_headers() const {
    return httplib::Headers(default_headers_.begin(), default_headers_.end());
}

void sse_client::set_timeout(int timeout_seconds) {
    // Applied before the next POST and the next SSE connection attempt.
    std::lock_guard<std::mutex> lock(mutex_);
    timeout_seconds_ = timeout_seconds;
}

void sse_client::set_capabilities(const json& capabilities) {
    std::lock_guard<std::mutex> lock(mutex_);
    capabilities_ = capabilities;
}

response sse_client::send_request(const std::string& method, const json& params) {
    request req = request::create(method, params);
    json result = send_jsonrpc(req);
    
    response res;
    res.jsonrpc = "2.0";
    res.id = req.id;
    res.result = result;
    
    return res;
}

void sse_client::send_notification(const std::string& method, const json& params) {
    request req = request::create_notification(method, params);
    send_jsonrpc(req);
}

json sse_client::get_server_capabilities() {
    std::lock_guard<std::mutex> lock(mutex_);
    return server_capabilities_;
}

json sse_client::call_tool(const std::string& tool_name, const json& arguments) {
    return send_request("tools/call", {
        {"name", tool_name},
        {"arguments", arguments}
    }).result;
}

std::vector<tool> sse_client::get_tools() {
    std::vector<tool> tools;
    std::string cursor;

    // Follow nextCursor pagination until exhausted
    while (true) {
        json params = json::object();
        if (!cursor.empty()) {
            params["cursor"] = cursor;
        }
        json response_json = send_request("tools/list", params).result;

        json tools_json;
        if (response_json.contains("tools") && response_json["tools"].is_array()) {
            tools_json = response_json["tools"];
        } else if (response_json.is_array()) {
            tools_json = response_json;
        } else {
            break;
        }

        for (const auto& tool_json : tools_json) {
            tool t;
            t.name = tool_json["name"];
            t.description = tool_json["description"];

            if (tool_json.contains("inputSchema")) {
                t.parameters_schema = tool_json["inputSchema"];
            }

            tools.push_back(t);
        }

        // Check for more pages
        if (response_json.contains("nextCursor") && response_json["nextCursor"].is_string()) {
            cursor = response_json["nextCursor"].get<std::string>();
            if (cursor.empty()) break;
        } else {
            break;
        }
    }

    return tools;
}

json sse_client::get_capabilities() {
    std::lock_guard<std::mutex> lock(mutex_);
    return capabilities_;
}

json sse_client::list_resources(const std::string& cursor) {
    json params = json::object();
    if (!cursor.empty()) {
        params["cursor"] = cursor;
    }
    return send_request("resources/list", params).result;
}

json sse_client::read_resource(const std::string& resource_uri) {
    return send_request("resources/read", {
        {"uri", resource_uri}
    }).result;
}

json sse_client::subscribe_to_resource(const std::string& resource_uri) {
    return send_request("resources/subscribe", {
        {"uri", resource_uri}
    }).result;
}

json sse_client::list_resource_templates() {
    return send_request("resources/templates/list").result;
}

void sse_client::open_sse_connection() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        sse_running_ = true;
        sse_exited_ = false;
        msg_endpoint_.clear();
    }
    
    std::string connection_info = "Base URL: " + scheme_host_port_ + ", SSE Endpoint: " + sse_endpoint_;    
    LOG_INFO("Attempting to establish SSE connection: ", connection_info);
    
    sse_thread_ = std::make_unique<std::thread>([this]() { run_sse_loop(); });
}

void sse_client::run_sse_loop() {
    int retry_count = 0;
    const int max_retries = 5;
    const int retry_delay_base = 1000;
    
    while (sse_running_) {
        try {
            LOG_INFO("SSE thread: Attempting to connect to ", sse_endpoint_);
            
            httplib::Headers headers;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                headers = request_headers();
                apply_timeouts(*sse_client_, timeout_seconds_ * 2, timeout_seconds_);
            }

            std::string buffer;
            auto res = sse_client_->Get(sse_endpoint_, headers,
                [&,this](const char *data, size_t data_length) {
                    buffer.append(data, data_length);
                    
                    // Normalize CRLF to LF
                    size_t crlf_pos = buffer.find("\r\n");
                    while (crlf_pos != std::string::npos) {
                        buffer.replace(crlf_pos, 2, "\n");
                        crlf_pos = buffer.find("\r\n", crlf_pos + 1);
                    }
                    
                    // Process complete events in buffer
                    size_t start_pos = 0;
                    while ((start_pos = buffer.find("\n\n", start_pos)) != std::string::npos) {
                        size_t end_pos = start_pos + 2;
                        std::string event = buffer.substr(0, start_pos);
                        buffer.erase(0, end_pos);
                        start_pos = 0;
                        
                        if (!parse_sse_data(event.data(), event.size())) {
                            LOG_ERROR("SSE thread: Failed to parse event");
                        }
                    }
                    
                    return sse_running_.load();
                });
            
            if (!res || res->status / 100 != 2) {
                std::string error_msg = "SSE connection failed: ";
                error_msg += httplib::to_string(res.error());
                throw std::runtime_error(error_msg);
            }
            
            retry_count = 0;
            LOG_INFO("SSE thread: Connection successful");
        } catch (const std::exception& e) {                
            if (!sse_running_) {
                LOG_INFO("SSE connection actively closed, no retry needed");
                break;
            }
            
            if (++retry_count > max_retries) {
                LOG_ERROR("Maximum retry count reached, stopping SSE connection attempts");
                break;
            }

            LOG_ERROR("SSE connection error: ", e.what());
            
            int delay = retry_delay_base * (1 << (retry_count - 1));
            LOG_INFO("Will retry in ", delay, " ms (attempt ", retry_count, "/", max_retries, ")");
            
            {
                std::unique_lock<std::mutex> lock(mutex_);
                endpoint_cv_.wait_for(lock, std::chrono::milliseconds(delay),
                                      [this]() { return !sse_running_; });
            }
            
            if (!sse_running_) {
                LOG_INFO("SSE connection actively closed during retry wait, stopping retry");
                break;
            }
        }
    }
    
    LOG_INFO("SSE thread: Exiting");
    // Nothing can be answered any more, whether we were closed or gave up.
    sse_running_ = false;
    drop_connection_state();
    {
        std::lock_guard<std::mutex> lock(mutex_);
        sse_exited_ = true;
    }
    endpoint_cv_.notify_all();
}

void sse_client::drop_connection_state() {
    // The endpoint goes first: send_jsonrpc() registers a request only while
    // one is set, so none can be added after the sweep below.
    {
        std::lock_guard<std::mutex> lock(mutex_);
        msg_endpoint_.clear();
    }
    endpoint_cv_.notify_all();

    std::lock_guard<std::mutex> lock(response_mutex_);
    for (auto& [id, promise] : pending_requests_) {
        promise.set_exception(std::make_exception_ptr(
            mcp_exception(error_code::internal_error, "SSE connection closed")));
    }
    pending_requests_.clear();
}

void sse_client::forget_request(const json& id) {
    std::lock_guard<std::mutex> lock(response_mutex_);
    pending_requests_.erase(id);
}

bool sse_client::parse_sse_data(const char* data, size_t length) {
    try {
        // Split into lines and process event fields
        std::istringstream stream(std::string(data, length));
        std::string line;
        std::string event_type = "message";
        std::vector<std::string> data_lines;
        
        while (std::getline(stream, line)) {
            // Trim trailing CR if present
            if (!line.empty() && line.back() == '\r') {
                line.pop_back();
            }
            
            if (line.substr(0, 7) == "event: ") {
                event_type = line.substr(7);
            } else if (line.substr(0, 6) == "data: ") {
                data_lines.push_back(line.substr(6));
            } else if (line.empty()) {
                break; // End of event
            }
        }
        
        if (data_lines.empty()) {
            return true;
        }
        
        // Join data lines with newlines
        std::string data_content;
        for (size_t i = 0; i < data_lines.size(); ++i) {
            if (i > 0) data_content += '\n';
            data_content += data_lines[i];
        }
        
        if (event_type == "heartbeat") {
            return true;
        } else if (event_type == "endpoint") {
            std::lock_guard<std::mutex> lock(mutex_);
            msg_endpoint_ = data_content;
            endpoint_cv_.notify_all();
            return true;
        } else if (event_type == "message") {
            try {
                json response = json::parse(data_content);
                
                if (response.contains("method")) {
                    // A request or notification from the server: not supported.
                    LOG_INFO("Ignoring server message: ", response["method"].dump());
                } else if (response.contains("jsonrpc") && response.contains("id") && !response["id"].is_null()) {
                    json id = response["id"];
                    
                    std::lock_guard<std::mutex> lock(response_mutex_);
                    auto it = pending_requests_.find(id);
                    if (it != pending_requests_.end()) {
                        if (response.contains("result")) {
                            it->second.set_value(response["result"]);
                        } else if (response.contains("error")) {
                            json error_result = {
                                {"isError", true},
                                {"error", response["error"]}
                            };
                            it->second.set_value(error_result);
                        } else {
                            it->second.set_value(json::object());
                        }
                        
                        pending_requests_.erase(it);
                    } else {
                        LOG_WARNING("Received response for unknown request ID: ", id);
                    }
                } else {
                    LOG_WARNING("Received invalid JSON-RPC response: ", response.dump());
                }
            } catch (const json::exception& e) {
                LOG_ERROR("Failed to parse JSON-RPC response: ", e.what());
            }
            return true;
        } else {
            LOG_WARNING("Received unknown event type: ", event_type);
            return true;
        }
    } catch (const std::exception& e) {
        LOG_ERROR("Error parsing SSE data: ", e.what());
        return false;
    }
}

void sse_client::close_sse_connection() {
    // Caller holds lifecycle_mutex_.
    if (!sse_thread_) {
        return;
    }

    LOG_INFO("Closing SSE connection...");
    {
        std::unique_lock<std::mutex> lock(mutex_);
        sse_running_ = false;
        endpoint_cv_.notify_all();

        // stop() only aborts a request that has already started, and the thread
        // may be just about to start one, so repeat until it has left its loop.
        while (!sse_exited_) {
            lock.unlock();
            sse_client_->stop();
            lock.lock();
            endpoint_cv_.wait_for(lock, std::chrono::milliseconds(10),
                                  [this]() { return sse_exited_; });
        }
    }

    // Never detach: the thread uses our members.
    sse_thread_->join();
    sse_thread_.reset();
    LOG_INFO("SSE connection closed");
}

json sse_client::send_jsonrpc(const request& req) {
    const std::string req_body = req.to_json().dump();

    std::string endpoint;
    httplib::Headers headers;
    int timeout_seconds = 0;
    std::future<json> response_future;

    // mutex_ is not held over the network: the SSE thread needs it to deliver
    // a new endpoint, and closing the connection needs it to fail this request.
    {
        std::lock_guard<std::mutex> lock(mutex_);

        if (msg_endpoint_.empty()) {
            throw mcp_exception(error_code::internal_error, "Message endpoint not set, SSE connection may not be established");
        }
        endpoint = msg_endpoint_;
        timeout_seconds = timeout_seconds_;

        headers.emplace("Content-Type", "application/json");
        headers.emplace("Accept", "application/json, text/event-stream");
        for (const auto& header : request_headers()) {
            headers.insert(header);
        }

        if (!req.is_notification()) {
            std::lock_guard<std::mutex> response_lock(response_mutex_);
            response_future = pending_requests_[req.id].get_future();
        }
    }

    const auto post = [&]() {
        std::lock_guard<std::mutex> lock(http_mutex_);
        apply_timeouts(*http_client_, timeout_seconds, timeout_seconds);
        return http_client_->Post(endpoint, headers, req_body, "application/json");
    };

    if (req.is_notification()) {
        auto result = post();
        
        if (!result) {
            auto err = result.error();
            std::string error_msg = httplib::to_string(err);
            LOG_ERROR("JSON-RPC request failed: ", error_msg);
            throw mcp_exception(error_code::internal_error, error_msg);
        }
        
        return json::object();
    }
    
    auto result = post();
    
    if (!result) {
        auto err = result.error();
        std::string error_msg = httplib::to_string(err);
        
        forget_request(req.id);
        
        LOG_ERROR("JSON-RPC request failed: ", error_msg);
        throw mcp_exception(error_code::internal_error, error_msg);
    }
    
    if (result->status / 100 != 2) {
        try {
            json res_json = json::parse(result->body);
            
            forget_request(req.id);
            
            if (res_json.contains("error")) {
                int code = res_json["error"]["code"];
                std::string message = res_json["error"]["message"];
                
                throw mcp_exception(static_cast<error_code>(code), message);
            }
            
            if (res_json.contains("result")) {
                return res_json["result"];
            } else {
                return json::object();
            }
        } catch (const json::exception& e) {
            forget_request(req.id);
            
            throw mcp_exception(error_code::parse_error, 
                            "Failed to parse JSON-RPC response: " + std::string(e.what()));
        }
    } else {
        const auto timeout = std::chrono::seconds(timeout_seconds);
        
        auto status = response_future.wait_for(timeout);
        
        if (status == std::future_status::ready) {
            json response = response_future.get();
            
            if (response.contains("isError") && response["isError"].is_boolean() && response["isError"].get<bool>()) {
                if (response.contains("error") && response["error"].is_object()) {
                    const auto& err_obj = response["error"];
                    int code = err_obj.contains("code") ? err_obj["code"].get<int>() : static_cast<int>(error_code::internal_error);
                    std::string message = err_obj.value("message", "");
                    // Handle error
                    throw mcp_exception(static_cast<error_code>(code), message);
                }
            }
            
            return response;
        } else {
            forget_request(req.id);
            
            throw mcp_exception(error_code::internal_error, "Timeout waiting for SSE response");
        }
    }
}

bool sse_client::is_running() const {
    return sse_running_;
}

} // namespace mcp
