/**
 * @file mcp_server_registry.cpp
 * @brief What the application registers: tools, prompts, resources, templates,
 * methods and hooks, and the built-in list, read, get and call handlers.
 */

#include "mcp_server_internal.h"
#include "mcp_mrtr.h"

#include <stdexcept>

namespace mcp {

using namespace detail;

void server::set_server_info(const std::string& name, const std::string& version) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->name = name;
    next->version = version;
    registry_ = std::move(next);
}

void server::set_capabilities(const json& capabilities) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->capabilities = capabilities;
    registry_ = std::move(next);
}

void server::set_instructions(const std::string& instructions) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->instructions = instructions;
    registry_ = std::move(next);
}

void server::register_method(const std::string& method, method_handler handler) {
    register_method(method, adapt_legacy(std::move(handler)));
}

void server::register_method(const std::string& method, context_method_handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    method_handlers_[method] = std::move(handler);
}

void server::register_notification(const std::string& method, notification_handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    notification_handlers_[method] = handler;
}

// Hex digit value for a percent escape; -1 when the character is not hex.
static int uri_hex_digit(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

// Percent-decode a URI capture into out. A '%' that does not start two hex
// digits is a malformed escape and returns false, so the caller can refuse
// the whole match rather than guess. '+' is left alone: this is a URI, not a
// form body, where '+' would mean a space.
static bool percent_decode_capture(const std::string& in, std::string& out) {
    out.clear();
    out.reserve(in.size());
    for (size_t i = 0; i < in.size(); ++i) {
        if (in[i] != '%') {
            out.push_back(in[i]);
            continue;
        }
        if (i + 2 >= in.size()) return false;  // truncated escape at the end
        const int hi = uri_hex_digit(in[i + 1]);
        const int lo = uri_hex_digit(in[i + 2]);
        if (hi < 0 || lo < 0) return false;    // not hex digits
        out.push_back(static_cast<char>((hi << 4) | lo));
        i += 2;
    }
    return true;
}

// True when a decoded capture is safe to hand to a handler. Control
// characters (NUL included) are refused outright, and so is any '..' path
// segment, which a handler mapping captures to files would otherwise turn
// into path traversal. Both '/' and '\' count as segment separators, so the
// backslash spellings are refused too.
static bool capture_is_safe(const std::string& decoded) {
    for (unsigned char c : decoded) {
        if (c < 0x20 || c == 0x7F) return false;
    }
    // The whole capture is a dot segment.
    if (decoded == "..") return false;
    // A leading dot segment.
    if (decoded.find("../") == 0 || decoded.find("..\\") == 0) return false;
    // A trailing dot segment.
    if (decoded.size() >= 3) {
        const std::string tail = decoded.substr(decoded.size() - 3);
        if (tail == "/.." || tail == "\\..") return false;
    }
    // A middle dot segment, in any of the four separator combinations.
    static const std::string middles[] = {"/../", "\\..\\", "/..\\", "\\../"};
    for (const std::string& needle : middles) {
        if (decoded.find(needle) != std::string::npos) return false;
    }
    return true;
}

// Returns "" when the URI template is acceptable, otherwise a message saying
// why it is not. Registration refuses the templates the matcher cannot parse
// unambiguously: two variables in a row, an unclosed '{', or an empty
// variable name.
static std::string uri_template_error(const std::string& tmpl) {
    bool in_var = false;
    bool just_closed_var = false;
    size_t var_start = 0;
    for (size_t i = 0; i < tmpl.size(); ++i) {
        if (tmpl[i] == '{') {
            if (in_var) {
                return "URI template has an unclosed '{': " + tmpl;
            }
            if (just_closed_var) {
                return "URI template has two variables in a row: " + tmpl;
            }
            in_var = true;
            var_start = i + 1;
            just_closed_var = false;
        } else if (tmpl[i] == '}') {
            if (!in_var) {
                // A '}' outside a variable is a literal the matcher accepts.
                just_closed_var = false;
                continue;
            }
            if (i == var_start) {
                return "URI template has an empty variable name: " + tmpl;
            }
            in_var = false;
            just_closed_var = true;
        } else {
            // A literal character between variables.
            just_closed_var = false;
        }
    }
    if (in_var) {
        return "URI template has an unclosed '{': " + tmpl;
    }
    return "";
}

namespace detail {

// Simple URI template matching: extracts {param} segments from a template.
// e.g. "myapp://items/{id}" matches "myapp://items/abc" with params["id"]="abc"
// Captures are percent-decoded; a malformed escape or a capture that is not
// safe (control characters, '..' segments) makes the template not match.
bool match_uri_template(const std::string& tmpl,
                               const std::string& uri,
                               std::map<std::string, std::string>& params)
{
    params.clear();
    size_t ti = 0, ui = 0;
    while (ti < tmpl.size() && ui < uri.size()) {
        if (tmpl[ti] == '{') {
            size_t end = tmpl.find('}', ti);
            if (end == std::string::npos) return false;
            std::string key = tmpl.substr(ti + 1, end - ti - 1);
            ti = end + 1;
            // Consume URI chars until we hit the next literal from the template (or end)
            size_t val_end;
            if (ti < tmpl.size()) {
                val_end = uri.find(tmpl[ti], ui);
                if (val_end == std::string::npos) return false;
            } else {
                val_end = uri.size();
            }
            // Decode the raw capture, then refuse the match if the escape is
            // malformed or the decoded value is not safe to hand on.
            std::string decoded;
            if (!percent_decode_capture(uri.substr(ui, val_end - ui), decoded) ||
                !capture_is_safe(decoded)) {
                return false;
            }
            params[key] = std::move(decoded);
            ui = val_end;
        } else {
            if (tmpl[ti] != uri[ui]) return false;
            ++ti;
            ++ui;
        }
    }
    return ti == tmpl.size() && ui == uri.size();
}

}  // namespace detail

// One copy of the built-in resources/read handler. Both register_resource
// and register_resource_template install it lazily; keeping a single
// factory here means the two install sites cannot drift apart again.
context_method_handler server::make_resources_read_handler() {
    return [this](const json& params, const request_context& ctx) -> json {
        if (!params.contains("uri") || !params["uri"].is_string()) {
            throw mcp_exception(error_code::invalid_params, "Missing or invalid 'uri' parameter");
        }

        std::string uri = params["uri"];

        auto reg = snapshot();

        // Try static resources first
        auto it = reg->resources.find(uri);
        if (it != reg->resources.end()) {
            json contents = json::array();
            contents.push_back(it->second->read_for_request(ctx));
            return json{{"contents", contents}};
        }

        // Try resource templates
        for (const auto& tmpl : reg->resource_templates) {
            std::map<std::string, std::string> uri_params;
            if (match_uri_template(tmpl.uri_template, uri, uri_params)) {
                json result = tmpl.handler(uri, uri_params, ctx);
                json contents = json::array();
                contents.push_back(result);
                return json{{"contents", contents}};
            }
        }

        // Resource not found is -32602 in every era. The retired -32002 (a
        // 2025-11-25 and earlier code) is never emitted by this server.
        throw mcp_exception(error_code::invalid_params, "Resource not found: " + uri);
    };
}

// One copy of the built-in resources/templates/list handler, installed
// lazily by both register_resource and register_resource_template.
context_method_handler server::make_resources_templates_list_handler() {
    return [this](const json& params, const request_context& /*ctx*/) -> json {
        size_t start = 0;
        size_t page_size = 1000;
        if (params.contains("cursor") && params["cursor"].is_string()) {
            try { start = std::stoul(params["cursor"].get<std::string>()); } catch (...) {}
        }

        auto reg = snapshot();
        json templates_json = json::array();
        for (size_t i = start; i < reg->resource_templates.size() && templates_json.size() < page_size; i++) {
            const auto& tmpl = reg->resource_templates[i];
            templates_json.push_back({
                {"uriTemplate", tmpl.uri_template},
                {"name", tmpl.name},
                {"description", tmpl.description},
                {"mimeType", tmpl.mime_type}
            });
        }

        json result = {{"resourceTemplates", templates_json}};
        if (start + page_size < reg->resource_templates.size()) {
            result["nextCursor"] = std::to_string(start + page_size);
        }
        return result;
    };
}

void server::register_resource(const std::string& path, std::shared_ptr<resource> resource) {
    std::unique_lock<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->resources[path] = resource;
    registry_ = std::move(next);

    // Register methods for resource access
    if (method_handlers_.find("resources/read") == method_handlers_.end()) {
        method_handlers_["resources/read"] = make_resources_read_handler();
    }
    
    if (method_handlers_.find("resources/list") == method_handlers_.end()) {
        method_handlers_["resources/list"] = [this](const json& params, const request_context& ctx) -> json {
            // Cursor-based pagination: cursor is the index to start from
            size_t start = 0;
            size_t page_size = 1000;
            if (params.contains("cursor") && params["cursor"].is_string()) {
                try { start = std::stoul(params["cursor"].get<std::string>()); } catch (...) {}
            }

            auto reg = snapshot();
            json resources = json::array();
            size_t idx = 0;
            for (const auto& [uri, res] : reg->resources) {
                if (idx >= start && resources.size() < page_size) {
                    resources.push_back(res->get_metadata());
                }
                idx++;
            }

            json result = {{"resources", resources}};
            if (start + page_size < reg->resources.size()) {
                result["nextCursor"] = std::to_string(start + page_size);
            }
            return result;
        };
    }
    
    if (method_handlers_.find("resources/subscribe") == method_handlers_.end()) {
        method_handlers_["resources/subscribe"] = [this](const json& params, const request_context& ctx) -> json {
            if (!params.contains("uri") || !params["uri"].is_string()) {
                throw mcp_exception(error_code::invalid_params, "Missing or invalid 'uri' parameter");
            }
            
            std::string uri = params["uri"];
            auto reg = snapshot();
            auto it = reg->resources.find(uri);
            if (it == reg->resources.end()) {
                throw mcp_exception(error_code::invalid_params, "Resource not found: " + uri);
            }
            
            return json::object();
        };
    }

    if (method_handlers_.find("resources/unsubscribe") == method_handlers_.end()) {
        method_handlers_["resources/unsubscribe"] = [this](const json& params, const request_context& ctx) -> json {
            if (!params.contains("uri") || !params["uri"].is_string()) {
                throw mcp_exception(error_code::invalid_params, "Missing or invalid 'uri' parameter");
            }
            return json::object();
        };
    }

    if (method_handlers_.find("resources/templates/list") == method_handlers_.end()) {
        method_handlers_["resources/templates/list"] = make_resources_templates_list_handler();
    }

    lock.unlock();
    publish("notifications/resources/list_changed", nullptr,
            [](const subscription& sub) { return sub.resources_changed; });
}

void server::register_resource_template(
    const std::string& uri_template,
    const std::string& name,
    const std::string& mime_type,
    const std::string& description,
    resource_template_handler handler)
{
    // Adapted onto the context form, so one list holds both kinds.
    register_resource_template(
        uri_template, name, mime_type, description,
        context_resource_template_handler(
            [handler = std::move(handler)](
                const std::string& uri,
                const std::map<std::string, std::string>& uri_params,
                const request_context& ctx) -> json {
                return handler(uri, uri_params, ctx.session_id);
            }));
}

void server::register_resource_template(
    const std::string& uri_template,
    const std::string& name,
    const std::string& mime_type,
    const std::string& description,
    context_resource_template_handler handler)
{
    // Refuse a template the matcher cannot parse unambiguously before it is
    // stored: a template that can never match (or match oddly) is a mistake
    // worth reporting at registration, not a silent dead entry.
    const std::string template_error = uri_template_error(uri_template);
    if (!template_error.empty()) {
        throw std::invalid_argument(template_error);
    }

    std::unique_lock<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->resource_templates.push_back(
        {uri_template, name, mime_type, description, std::move(handler)});
    registry_ = std::move(next);

    // Ensure resource read/list/template handlers are registered
    // (they may already exist if register_resource was called first)
    if (method_handlers_.find("resources/read") == method_handlers_.end()) {
        method_handlers_["resources/read"] = make_resources_read_handler();
    }

    if (method_handlers_.find("resources/templates/list") == method_handlers_.end()) {
        method_handlers_["resources/templates/list"] = make_resources_templates_list_handler();
    }

    lock.unlock();
    publish("notifications/resources/list_changed", nullptr,
            [](const subscription& sub) { return sub.resources_changed; });
}

void server::register_tool(const tool& tool, tool_handler handler) {
    register_tool(tool, adapt_legacy(std::move(handler)));
}

void server::register_tool(const tool& tool, context_tool_handler handler) {
    // x-mcp-header annotations are checked before anything is stored, so a
    // bad one leaves the registry exactly as it was.
    std::vector<mirrored_param> mirrored;
    const std::string schema_error = scan_mirrored_params(tool.parameters_schema, mirrored);
    if (!schema_error.empty()) {
        throw std::invalid_argument("tool '" + tool.name + "': " + schema_error);
    }

    std::unique_lock<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->tools[tool.name] = std::make_pair(tool, std::move(handler));
    if (mirrored.empty()) {
        next->tool_headers.erase(tool.name);
    } else {
        next->tool_headers[tool.name] = std::move(mirrored);
    }
    registry_ = std::move(next);
    
    // Register methods for tool listing and calling
    if (method_handlers_.find("tools/list") == method_handlers_.end()) {
        method_handlers_["tools/list"] = [this](const json& params, const request_context& ctx) -> json {
            size_t start = 0;
            size_t page_size = 1000;
            if (params.contains("cursor") && params["cursor"].is_string()) {
                try { start = std::stoul(params["cursor"].get<std::string>()); } catch (...) {}
            }

            auto reg = snapshot();
            json tools_json = json::array();
            size_t idx = 0;
            for (const auto& [name, tool_pair] : reg->tools) {
                if (idx >= start && tools_json.size() < page_size) {
                    tools_json.push_back(tool_pair.first.to_json());
                }
                idx++;
            }

            json result = {{"tools", tools_json}};
            if (start + page_size < reg->tools.size()) {
                result["nextCursor"] = std::to_string(start + page_size);
            }
            return result;
        };
    }
    
    if (method_handlers_.find("tools/call") == method_handlers_.end()) {
        method_handlers_["tools/call"] = [this](const json& params, const request_context& ctx) -> json {
            // Spec 2025-11-25 (SEP-1303): tool input-validation failures are
            // returned as CallToolResult{ isError: true, ... }, not as
            // JSON-RPC -32602 protocol errors, so the model can self-correct.
            auto tool_error = [](const std::string& msg) {
                return json{
                    {"isError", true},
                    {"content", json::array({
                        {{"type", "text"}, {"text", msg}}
                    })}
                };
            };

            // A call without a usable name, or naming no registered tool,
            // is a protocol error (-32602), not a tool result: the tools
            // page lists both under protocol errors. Bad arguments for a
            // known tool stay tool execution errors, below.
            if (!params.contains("name") || !params["name"].is_string()) {
                throw mcp_exception(error_code::invalid_params,
                                    "Missing or invalid 'name' parameter");
            }

            std::string tool_name = params["name"];
            auto reg = snapshot();
            auto it = reg->tools.find(tool_name);
            if (it == reg->tools.end()) {
                throw mcp_exception(error_code::invalid_params,
                                    "Unknown tool: " + tool_name);
            }

            // A modern request belongs to no session: counting it against
            // the transport id (the stdio pseudo-session, or whatever the
            // caller passed) would misattribute the call.
            if (!ctx.modern_request) {
                std::lock_guard<std::mutex> lock(mutex_);
                auto it_session = session_clients_.find(ctx.session_id);
                if (it_session != session_clients_.end()) {
                    ++it_session->second.tool_call_count;
                }
            }

            json tool_args = params.contains("arguments") ? params["arguments"] : json::object();

            // "arguments" is optional in the spec, so an explicit null means the
            // same thing as omitting the key. Clients routinely send it that way
            // for no-argument tools - our own sse_client does, since a default
            // constructed json is null - and schema validation would otherwise
            // reject every such call with "arguments must be of type 'object'".
            if (tool_args.is_null()) {
                tool_args = json::object();
            }

            if (tool_args.is_string()) {
                const auto too_deep = nesting_error(tool_args.get_ref<const std::string&>());
                if (!too_deep.empty()) {
                    return tool_error("Invalid JSON arguments: " + too_deep);
                }
                try {
                    tool_args = json::parse(tool_args.get<std::string>());
                } catch (const json::exception& e) {
                    return tool_error("Invalid JSON arguments: " + std::string(e.what()));
                }
            }

            std::string validation_error;
            if (!validate_tool_arguments(it->second.first.parameters_schema, tool_args, validation_error)) {
                return tool_error("Invalid tool arguments: " + validation_error);
            }

            json tool_result = {{"isError", false}};
            try {
                tool_result["content"] = it->second.second(tool_args, ctx);
            } catch (const input_required&) {
                // Only the modern dispatch can answer this.
                if (ctx.modern_request) {
                    throw;
                }
                LOG_ERROR("Tool ", log_safe(tool_name),
                          " asked for input on a legacy request");
                return tool_error(detail::kInputUnsupportedMessage);
            } catch (const mcp_exception& e) {
                tool_result["isError"] = true;
                tool_result["content"] = json::array({
                    {{"type", "text"},
                     {"text", mcp_exception_message(e, expose_error_details_,
                                                    "Tool execution failed")}}
                });
            } catch (const std::exception& e) {
                LOG_ERROR("Tool handler exception for ", log_safe(tool_name), ": ",
                          log_safe(e.what()));
                tool_result["isError"] = true;
                tool_result["content"] = json::array({
                    {{"type", "text"},
                     {"text", expose_error_details_ ? e.what() : "Tool execution failed"}}
                });
            }
            return tool_result;
        };
    }

    lock.unlock();
    publish("notifications/tools/list_changed", nullptr,
            [](const subscription& sub) { return sub.tools_changed; });
}

void server::register_prompt(const prompt& prompt, prompt_handler handler) {
    register_prompt(prompt, adapt_legacy(std::move(handler)));
}

void server::register_prompt(const prompt& prompt, context_prompt_handler handler) {
    std::unique_lock<std::mutex> lock(mutex_);
    auto next = std::make_shared<registry>(*registry_);
    next->prompts[prompt.name] = std::make_pair(prompt, std::move(handler));
    registry_ = std::move(next);

    if (method_handlers_.find("prompts/list") == method_handlers_.end()) {
        method_handlers_["prompts/list"] = [this](const json& params, const request_context& ctx) -> json {
            size_t start = 0;
            size_t page_size = 1000;
            if (params.contains("cursor") && params["cursor"].is_string()) {
                try { start = std::stoul(params["cursor"].get<std::string>()); } catch (...) {}
            }

            auto reg = snapshot();
            json prompts_json = json::array();
            size_t idx = 0;
            for (const auto& [name, prompt_pair] : reg->prompts) {
                if (idx >= start && prompts_json.size() < page_size) {
                    prompts_json.push_back(prompt_pair.first.to_json());
                }
                idx++;
            }

            json result = {{"prompts", prompts_json}};
            if (start + page_size < reg->prompts.size()) {
                result["nextCursor"] = std::to_string(start + page_size);
            }
            return result;
        };
    }

    if (method_handlers_.find("prompts/get") == method_handlers_.end()) {
        method_handlers_["prompts/get"] = [this](const json& params, const request_context& ctx) -> json {
            if (!params.contains("name") || !params["name"].is_string()) {
                throw mcp_exception(error_code::invalid_params, "Missing or invalid 'name' parameter");
            }

            std::string prompt_name = params["name"];
            auto reg = snapshot();
            auto it = reg->prompts.find(prompt_name);
            if (it == reg->prompts.end()) {
                throw mcp_exception(error_code::invalid_params, "Prompt not found: " + prompt_name);
            }

            json arguments = params.contains("arguments") ? params["arguments"] : json::object();
            json result = it->second.second(arguments, ctx);

            // Ensure the result contains description
            if (!result.contains("description")) {
                result["description"] = it->second.first.description;
            }
            return result;
        };
    }

    lock.unlock();
    publish("notifications/prompts/list_changed", nullptr,
            [](const subscription& sub) { return sub.prompts_changed; });
}

void server::register_session_cleanup(const std::string& key, session_cleanup_handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    session_cleanup_handler_[key] = handler;
}

void server::register_session_open(const std::string& key, session_open_handler handler) {
    // Adapt to the principal-aware form so one map can hold both kinds; the
    // one-argument form simply ignores the principal.
    session_open_principal_handler adapted =
        [handler](const std::string& session_id, const std::string& /*principal*/) {
            if (handler) handler(session_id);
        };
    std::lock_guard<std::mutex> lock(mutex_);
    session_open_handler_[key] = std::move(adapted);
}

void server::register_session_open(const std::string& key,
                                   session_open_principal_handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    session_open_handler_[key] = std::move(handler);
}

std::vector<tool> server::get_tools() const {
    auto reg = snapshot();
    std::vector<tool> tools;

    for (const auto& [name, tool_pair] : reg->tools) {
        tools.push_back(tool_pair.first);
    }

    return tools;
}

std::shared_ptr<const server::registry> server::snapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return registry_;
}

}  // namespace mcp
