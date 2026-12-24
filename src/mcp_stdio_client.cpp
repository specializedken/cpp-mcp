/**
 * @file mcp_stdio_client.cpp
 * @brief Implementation of the MCP stdio client
 * 
 * This file implements the client-side functionality for the Model Context Protocol
 * using standard input/output (stdio) as the transport mechanism.
 * Follows the 2024-11-05 protocol specification.
 */

#include "mcp_stdio_client.h"

#if defined(_WIN32)
#include <windows.h>
#include <io.h>
#else
#include <unistd.h>
#include <cstdlib>
#include <sys/types.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#endif

#include <cstring>
#include <sstream>
#include <iostream>
#include <chrono>
#include <system_error>

namespace mcp {

namespace {

#if !defined(_WIN32)

// How long a blocked read or write waits before looking at the client's state
// again, which bounds how long stopping takes.
constexpr int poll_interval_ms = 100;

// Creates a pipe whose ends are both close-on-exec, so that no other child of
// the host inherits them, and both above the standard descriptors, so that the
// dup2 calls in the child can never be handed their own target (possible when
// the host runs with stdin or stdout closed).
bool make_pipe(int (&fds)[2]) {
#if defined(__linux__) || defined(__FreeBSD__)
    if (pipe2(fds, O_CLOEXEC) == -1) {
        return false;
    }
#else
    // No pipe2 (macOS): a fork on another thread between these calls can
    // still inherit the descriptors.
    if (pipe(fds) == -1) {
        return false;
    }
    fcntl(fds[0], F_SETFD, FD_CLOEXEC);
    fcntl(fds[1], F_SETFD, FD_CLOEXEC);
#endif
    for (int& fd : fds) {
        if (fd > STDERR_FILENO) {
            continue;
        }
        const int moved = fcntl(fd, F_DUPFD_CLOEXEC, STDERR_FILENO + 1);
        if (moved == -1) {
            const int error = errno;
            close(fds[0]);
            close(fds[1]);
            errno = error;
            return false;
        }
        close(fd);
        fd = moved;
    }
    return true;
}

bool set_nonblocking(int fd) {
    const int flags = fcntl(fd, F_GETFL, 0);
    return flags != -1 && fcntl(fd, F_SETFL, flags | O_NONBLOCK) != -1;
}

// Keeps a write to a closed pipe from killing the host. A library must not
// change the process-wide SIGPIPE disposition, so the signal is blocked for
// the calling thread only, and the one our write raised is consumed before the
// previous mask comes back. A SIGPIPE that was already pending is left alone.
//
// macOS raises the signal against the whole process, where a thread's mask
// cannot contain it; there the descriptor is marked F_SETNOSIGPIPE instead and
// this guard is not needed.
class sigpipe_guard {
public:
#if defined(F_SETNOSIGPIPE)
    void raised() {}
#else
    sigpipe_guard() {
        sigemptyset(&sigpipe_);
        sigaddset(&sigpipe_, SIGPIPE);
        was_pending_ = pending();
        pthread_sigmask(SIG_BLOCK, &sigpipe_, &previous_);
    }

    ~sigpipe_guard() {
        // sigwait rather than sigtimedwait, which not every POSIX system has:
        // it returns at once because the signal is known to be pending.
        if (raised_ && !was_pending_ && pending()) {
            int signal_number = 0;
            sigwait(&sigpipe_, &signal_number);
        }
        pthread_sigmask(SIG_SETMASK, &previous_, nullptr);
    }

    sigpipe_guard(const sigpipe_guard&) = delete;
    sigpipe_guard& operator=(const sigpipe_guard&) = delete;

    // Call when a write failed with EPIPE.
    void raised() { raised_ = true; }

private:
    static bool pending() {
        sigset_t set;
        sigemptyset(&set);
        sigpending(&set);
        return sigismember(&set, SIGPIPE) == 1;
    }

    sigset_t sigpipe_;
    sigset_t previous_;
    bool was_pending_ = false;
    bool raised_ = false;
#endif
};

// Reports a failure in the forked child. Only async-signal-safe calls are
// allowed there: the logger's mutex may have been held when the host forked.
void child_error(const char* message) {
    const ssize_t ignored = write(STDERR_FILENO, message, strlen(message));
    static_cast<void>(ignored);
}

#endif

// The error entry a pending request is completed with when the client, rather
// than the server, fails it.
json connection_error(const std::string& message) {
    return {
        {"isError", true},
        {"error", {
            {"code", static_cast<int>(error_code::internal_error)},
            {"message", message}
        }}
    };
}

} // namespace

stdio_client::stdio_client(const std::string& command, const json& env_vars, const json& capabilities)
    : command_(command), capabilities_(capabilities), env_vars_(env_vars) {
    
    LOG_INFO("Creating MCP stdio client for command: ", command);
}

stdio_client::~stdio_client() {
    stop_server_process();
}

bool stdio_client::initialize(const std::string& client_name, const std::string& client_version) {
    LOG_INFO("Initializing MCP stdio client...");
    
    if (!start_server_process()) {
        LOG_ERROR("Failed to start server process");
        return false;
    }
    
    request req = request::create("initialize", {
        {"protocolVersion", MCP_VERSION},
        {"capabilities", capabilities_},
        {"clientInfo", {
            {"name", client_name},
            {"version", client_version}
        }}
    });
    
    try {
        json result = send_jsonrpc(req);
        
        server_capabilities_ = result["capabilities"];
        
        request notification = request::create_notification("initialized");
        send_jsonrpc(notification);
        
        initialized_ = true;
        init_cv_.notify_all();
        
        return true;
    } catch (const std::exception& e) {
        LOG_ERROR("Initialization failed: ", e.what());
        stop_server_process();
        return false;
    }
}

bool stdio_client::ping() {
    if (!running_) {
        return false;
    }
    
    request req = request::create("ping", {});
    
    try {
        json result = send_jsonrpc(req);
        return result.empty();
    } catch (...) {
        return false;
    }
}

void stdio_client::set_capabilities(const json& capabilities) {
    std::lock_guard<std::mutex> lock(mutex_);
    capabilities_ = capabilities;
}

response stdio_client::send_request(const std::string& method, const json& params) {
    if (!running_) {
        throw mcp_exception(error_code::internal_error, "Server process not running");
    }
    
    request req = request::create(method, params);
    json result = send_jsonrpc(req);
    
    response res;
    res.jsonrpc = "2.0";
    res.id = req.id;
    res.result = result;
    
    return res;
}

void stdio_client::send_notification(const std::string& method, const json& params) {
    if (!running_) {
        throw mcp_exception(error_code::internal_error, "Server process not running");
    }
    
    request req = request::create_notification(method, params);
    send_jsonrpc(req);
}

json stdio_client::get_server_capabilities() {
    return server_capabilities_;
}

json stdio_client::call_tool(const std::string& tool_name, const json& arguments) {
    return send_request("tools/call", {
        {"name", tool_name},
        {"arguments", arguments}
    }).result;
}

std::vector<tool> stdio_client::get_tools() {
    json response_json = send_request("tools/list", {}).result;
    std::vector<tool> tools;
    
    json tools_json;
    if (response_json.contains("tools") && response_json["tools"].is_array()) {
        tools_json = response_json["tools"];
    } else if (response_json.is_array()) {
        tools_json = response_json;
    } else {
        return tools;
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
    
    return tools;
}

json stdio_client::get_capabilities() {
    return capabilities_;
}

json stdio_client::list_resources(const std::string& cursor) {
    json params = json::object();
    if (!cursor.empty()) {
        params["cursor"] = cursor;
    }
    return send_request("resources/list", params).result;
}

json stdio_client::read_resource(const std::string& resource_uri) {
    return send_request("resources/read", {
        {"uri", resource_uri}
    }).result;
}

json stdio_client::subscribe_to_resource(const std::string& resource_uri) {
    return send_request("resources/subscribe", {
        {"uri", resource_uri}
    }).result;
}

json stdio_client::list_resource_templates() {
    return send_request("resources/templates/list").result;
}

bool stdio_client::is_running() const {
    if (!running_) {
        return false;
    }
    
    // The pipes can outlive the process (a grandchild may hold them), so ask
    // about the process itself, without reaping it: stopping does that.
#if defined(_WIN32)
    return WaitForSingleObject(process_handle_, 0) == WAIT_TIMEOUT;
#else
    siginfo_t info{};
    if (waitid(P_PID, static_cast<id_t>(process_id_.load()), &info, WEXITED | WNOHANG | WNOWAIT) == -1) {
        // ECHILD: already reaped, as happens when the host ignores SIGCHLD
        return errno != ECHILD;
    }
    return info.si_pid == 0;
#endif
}

void stdio_client::set_environment_variables(const json& env_vars) {
    if (running_) {
        LOG_WARNING("Cannot set environment variables while server is running");
        return;
    }
    env_vars_ = env_vars;
}

bool stdio_client::start_server_process() {
    if (running_) {
        LOG_INFO("Server process already running");
        return true;
    }
    
    // Release what is left of a previous process that exited on its own
    stop_server_process();
    stopping_ = false;
    
    LOG_INFO("Starting server process: ", command_);

    auto convert_to_string = [](const json& value) -> std::string {
        if (value.is_string()) {
            return value.get<std::string>();
        } else if (value.is_number_integer()) {
            return std::to_string(value.get<int>());
        } else if (value.is_number_float()) {
            return std::to_string(value.get<double>());
        } else if (value.is_boolean()) {
            return value.get<bool>() ? "true" : "false";
        }
        throw std::runtime_error("Unsupported type");
    };
    
#if defined(_WIN32)
    // Windows implementation
    SECURITY_ATTRIBUTES sa;
    sa.nLength = sizeof(SECURITY_ATTRIBUTES);
    sa.bInheritHandle = TRUE;
    sa.lpSecurityDescriptor = NULL;
    
    // Create pipes
    HANDLE child_stdin_read = NULL;
    HANDLE child_stdin_write = NULL;
    HANDLE child_stdout_read = NULL;
    HANDLE child_stdout_write = NULL;
    
    if (!CreatePipe(&child_stdin_read, &child_stdin_write, &sa, 0)) {
        LOG_ERROR("Failed to create stdin pipe: ", GetLastError());
        return false;
    }
    
    if (!SetHandleInformation(child_stdin_write, HANDLE_FLAG_INHERIT, 0)) {
        LOG_ERROR("Failed to set stdin pipe properties: ", GetLastError());
        CloseHandle(child_stdin_read);
        CloseHandle(child_stdin_write);
        return false;
    }
    
    if (!CreatePipe(&child_stdout_read, &child_stdout_write, &sa, 0)) {
        LOG_ERROR("Failed to create stdout pipe: ", GetLastError());
        CloseHandle(child_stdin_read);
        CloseHandle(child_stdin_write);
        return false;
    }
    
    if (!SetHandleInformation(child_stdout_read, HANDLE_FLAG_INHERIT, 0)) {
        LOG_ERROR("Failed to set stdout pipe properties: ", GetLastError());
        CloseHandle(child_stdin_read);
        CloseHandle(child_stdin_write);
        CloseHandle(child_stdout_read);
        CloseHandle(child_stdout_write);
        return false;
    }
    
    // Prepare process startup info
    STARTUPINFOA si;
    PROCESS_INFORMATION pi;
    
    ZeroMemory(&si, sizeof(STARTUPINFOA));
    si.cb = sizeof(STARTUPINFOA);
    si.hStdInput = child_stdin_read;
    si.hStdOutput = child_stdout_write;
    si.hStdError = child_stdout_write;
    si.dwFlags |= STARTF_USESTDHANDLES;
    
    ZeroMemory(&pi, sizeof(PROCESS_INFORMATION));
    
    // Add custom environment variables
    if (!env_vars_.empty()) {
        for (const auto& [key, value] : env_vars_.items()) {
            std::string env_var_value = convert_to_string(value);
            SetEnvironmentVariableA(key.c_str(), env_var_value.c_str());
        }
    }

    std::string cmd_line = "cmd.exe /c " + command_;

    char* cmd_line_ptr = _strdup(cmd_line.c_str());
    
    // Create child process
    BOOL success = CreateProcessA(
        NULL,                                                 // Application name
        cmd_line_ptr,                                         // Command line
        NULL,                                                 // Process security attributes
        NULL,                                                 // Thread security attributes
        TRUE,                                                 // Inherit handles
        CREATE_NO_WINDOW,                                     // Creation flags
        NULL,                                                 // Environment variables
        NULL,                                                 // Current directory
        &si,                                                  // Startup info
        &pi                                                   // Process info
    );

    free(cmd_line_ptr);
    
    if (!success) {
        LOG_ERROR("Failed to create process: ", GetLastError());
        CloseHandle(child_stdin_read);
        CloseHandle(child_stdin_write);
        CloseHandle(child_stdout_read);
        CloseHandle(child_stdout_write);
        return false;
    }
    
    // Close unnecessary handles
    CloseHandle(child_stdin_read);
    CloseHandle(child_stdout_write);
    CloseHandle(pi.hThread);
    
    // Save process info
    process_id_ = pi.dwProcessId;
    process_handle_ = pi.hProcess;
    stdin_pipe_[0] = NULL;
    stdin_pipe_[1] = child_stdin_write;
    stdout_pipe_[0] = child_stdout_read;
    stdout_pipe_[1] = NULL;
    
    // Set non-blocking mode
    DWORD mode = PIPE_NOWAIT;
    DWORD timeout = 100; // milliseconds
    SetNamedPipeHandleState(stdout_pipe_[0], &mode, NULL, &timeout);
    
    // Non-blocking writes too, so that a server that stops reading cannot
    // keep the client from stopping
    DWORD write_mode = PIPE_NOWAIT;
    SetNamedPipeHandleState(stdin_pipe_[1], &write_mode, NULL, NULL);
    
#else
    // POSIX implementation
    // Everything the child needs is prepared here: after fork it should not
    // allocate or take locks that another thread may have been holding.
    std::vector<std::pair<std::string, std::string>> environment;
    try {
        for (const auto& [key, value] : env_vars_.items()) {
            environment.emplace_back(key, convert_to_string(value));
        }
    } catch (const std::exception& e) {
        LOG_ERROR("Invalid environment variable: ", e.what());
        return false;
    }
    
    std::vector<std::string> args;
    std::istringstream iss(command_);
    std::string arg;
    while (iss >> arg) {
        args.push_back(arg);
    }
    if (args.empty()) {
        LOG_ERROR("Server command is empty");
        return false;
    }
    
    std::vector<char*> c_args;
    for (auto& a : args) {
        c_args.push_back(const_cast<char*>(a.c_str()));
    }
    c_args.push_back(nullptr);
    
    // Create pipes
    if (!make_pipe(stdin_pipe_)) {
        LOG_ERROR("Failed to create stdin pipe: ", strerror(errno));
        return false;
    }
    
    if (!make_pipe(stdout_pipe_)) {
        LOG_ERROR("Failed to create stdout pipe: ", strerror(errno));
        close(stdin_pipe_[0]);
        close(stdin_pipe_[1]);
        return false;
    }
    
    // Create child process
    process_id_ = fork();
    
    if (process_id_ == -1) {
        LOG_ERROR("Failed to fork process: ", strerror(errno));
        close(stdin_pipe_[0]);
        close(stdin_pipe_[1]);
        close(stdout_pipe_[0]);
        close(stdout_pipe_[1]);
        return false;
    }
    
    if (process_id_ == 0) {
        // Child process. It leaves with _exit, which does not run the host's
        // atexit handlers or flush its stdio buffers a second time.
        
        // Set environment variables
        for (const auto& [key, value] : environment) {
            if (setenv(key.c_str(), value.c_str(), 1) != 0) {
                child_error("Failed to set an environment variable\n");
            }
        }
        
        // Redirect standard input/output. The original descriptors are
        // close-on-exec; the duplicates made here are not.
        if (dup2(stdin_pipe_[0], STDIN_FILENO) == -1 ||
            dup2(stdout_pipe_[1], STDOUT_FILENO) == -1) {
            child_error("Failed to redirect the standard streams\n");
            _exit(EXIT_FAILURE);
        }
        
        execvp(c_args[0], c_args.data());
        
        // If execvp returns, it means an error occurred
        child_error("Failed to execute command: ");
        child_error(c_args[0]);
        child_error("\n");
        _exit(EXIT_FAILURE);
    }
    
    // Parent process
    
    // Close unnecessary pipe ends
    close(stdin_pipe_[0]);  // Close read end
    close(stdout_pipe_[1]); // Close write end
    
    // Both of the parent's ends are non-blocking, so that neither reading
    // nor writing can keep the client from stopping
    if (!set_nonblocking(stdin_pipe_[1]) || !set_nonblocking(stdout_pipe_[0])) {
        LOG_WARNING("Failed to make the pipes non-blocking: ", strerror(errno));
    }
#if defined(F_SETNOSIGPIPE)
    fcntl(stdin_pipe_[1], F_SETNOSIGPIPE, 1);
#endif
    
    // Check if process is still running
    int status;
    pid_t result = waitpid(process_id_, &status, WNOHANG);
    
    if (result == process_id_) {
        LOG_ERROR("Server process exited immediately with status: ", WEXITSTATUS(status));
        close(stdin_pipe_[1]);
        close(stdout_pipe_[0]);
        
        return false;
    } else if (result == -1) {
        LOG_ERROR("Failed to check process status: ", strerror(errno));
        close(stdin_pipe_[1]);
        close(stdout_pipe_[0]);
        
        return false;
    }
#endif
    
    {
        // Under the lock so that a caller who sees running_ sees the pipes too
        std::lock_guard<std::mutex> lock(response_mutex_);
        running_ = true;
    }
    
    // Start read thread
    read_thread_ = std::make_unique<std::thread>(&stdio_client::read_thread_func, this);
    
    // Wait for a while to ensure process starts
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
#if defined(_WIN32)
    // Check if process is still running
    DWORD exit_code;
    if (GetExitCodeProcess(process_handle_, &exit_code) && exit_code != STILL_ACTIVE) {
        LOG_ERROR("Server process exited immediately with status: ", exit_code);
        stop_server_process();
        return false;
    }
#endif
    
    LOG_INFO("Server process started successfully, PID: ", process_id_.load());
    return true;
}

void stdio_client::stop_server_process() {
    // The read thread exists exactly as long as there is something to release,
    // whether or not the server is still there.
    if (!read_thread_) {
        return;
    }
    
    LOG_INFO("Stopping server process...");
    
    // Abort the calls in flight on other threads and wait until they have left:
    // writers notice running_, waiting requests are completed here. Only then
    // is it safe to close the pipes and, from the destructor, to go away.
    {
        std::unique_lock<std::mutex> lock(response_mutex_);
        stopping_ = true;
        running_ = false;
        fail_pending_requests("Client is stopping");
        senders_cv_.wait(lock, [this] { return active_senders_ == 0; });
    }
    
    // Closing stdin is the server's cue to exit
#if defined(_WIN32)
    CloseHandle(stdin_pipe_[1]);
    stdin_pipe_[1] = NULL;
#else
    close(stdin_pipe_[1]);
    stdin_pipe_[1] = -1;
#endif
    
    // The read thread notices stopping_; its pipe is closed only once it is gone
    read_thread_->join();
    read_thread_.reset();
    
#if defined(_WIN32)
    // Windows implementation
    CloseHandle(stdout_pipe_[0]);
    stdout_pipe_[0] = NULL;
    
    // Terminate process
    if (process_handle_ != NULL) {
        LOG_INFO("Terminating process: ", process_id_.load());
        TerminateProcess(process_handle_, 0);
        
        // Wait for process to finish
        WaitForSingleObject(process_handle_, 2000);
        
        DWORD exit_code;
        if (GetExitCodeProcess(process_handle_, &exit_code) && exit_code == STILL_ACTIVE) {
            // Process is still running, force termination
            LOG_WARNING("Process did not terminate, forcing termination");
            TerminateProcess(process_handle_, 1);
            WaitForSingleObject(process_handle_, 1000);
        }
        
        CloseHandle(process_handle_);
        process_handle_ = NULL;
        process_id_ = -1;
    }
#else
    // POSIX implementation
    close(stdout_pipe_[0]);
    stdout_pipe_[0] = -1;
    
    // Terminate process. Reap first: a process that is already gone needs no
    // signal.
    const pid_t pid = process_id_;
    if (pid > 0) {
        int status;
        if (waitpid(pid, &status, WNOHANG) == 0) {
            LOG_INFO("Sending SIGTERM to process: ", pid);
            kill(pid, SIGTERM);
            
            // Give it two seconds to finish
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
            pid_t result = 0;
            while ((result = waitpid(pid, &status, WNOHANG)) == 0 &&
                   std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            
            if (result == 0) {
                // Process is still running, force termination
                LOG_WARNING("Process did not terminate, sending SIGKILL");
                kill(pid, SIGKILL);
                waitpid(pid, &status, 0);
            }
        }
        
        process_id_ = -1;
    }
#endif
    
    LOG_INFO("Server process stopped");
}

void stdio_client::read_thread_func() {
    LOG_INFO("Read thread started");
    
    const int buffer_size = 4096;
    char buffer[buffer_size];
    std::string data_buffer;
    
#if defined(_WIN32)
    // Windows implementation
    DWORD bytes_read;
    int retry_count = 0;
    
    // Give the process some startup time (similar to UNIX implementation)
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    
    while (!stopping_) {
        // Read data
        BOOL success = ReadFile(stdout_pipe_[0], buffer, buffer_size - 1, &bytes_read, NULL);
        
        if (success && bytes_read > 0) {
            // Successfully read data
            retry_count = 0;  // Reset retry count
            buffer[bytes_read] = '\0';
            data_buffer.append(buffer, bytes_read);
            
            // Process complete JSON-RPC message
            size_t pos = 0;
            while ((pos = data_buffer.find('\n')) != std::string::npos) {
                std::string line = data_buffer.substr(0, pos);
                data_buffer.erase(0, pos + 1);
                
                if (!line.empty()) {
                    try {
                        json message = json::parse(line);
                        
                        if (message.contains("jsonrpc") && message["jsonrpc"] == "2.0") {
                            if (message.contains("id") && !message["id"].is_null() && !message.contains("method")) {
                                // This is a response
                                json id = message["id"];
                                
                                std::lock_guard<std::mutex> lock(response_mutex_);
                                auto it = pending_requests_.find(id);
                                
                                if (it != pending_requests_.end()) {
                                    if (message.contains("result")) {
                                        it->second.set_value(message["result"]);
                                    } else if (message.contains("error")) {
                                        json error_result = {
                                            {"isError", true},
                                            {"error", message["error"]}
                                        };
                                        it->second.set_value(error_result);
                                    } else {
                                        it->second.set_value(json::object());
                                    }
                                    
                                    pending_requests_.erase(it);
                                } else {
                                    LOG_WARNING("Received response for unknown request ID: ", id);
                                }
                            } else if (message.contains("method")) {
                                // This is a request or notification
                                LOG_INFO("Received request/notification: ", message["method"]);
                                // Currently not handling requests from the server
                            }
                        }
                    } catch (const json::exception& e) {
                        LOG_INFO("message: ", line);
                    }
                }
            }
        } else if (!success) {
            DWORD error = GetLastError();
            
            if (error == ERROR_BROKEN_PIPE) {
                // The pipe is closed - check if the process is still running
                DWORD exit_code;
                if (GetExitCodeProcess(process_handle_, &exit_code) && exit_code != STILL_ACTIVE) {
                    LOG_WARNING("Service process exited, exit code: ", exit_code);
                    break;
                }
                
                // The pipe is closed but the process is still running - it might be a temporary state
                retry_count++;
                if (retry_count > 5) {
                    LOG_ERROR("The pipe is closed but the process is still running, retry count has reached the limit");
                    break;
                }
                
                // Retry after a short delay
                std::this_thread::sleep_for(std::chrono::milliseconds(50 * retry_count));
            } else if (error == ERROR_NO_DATA) {
                // Simulate UNIX's EAGAIN/EWOULDBLOCK behavior
                // The pipe is temporarily empty - this is normal for non-blocking mode
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            } else if (error != ERROR_IO_PENDING) {
                // Other errors, log and retry
                LOG_ERROR("Error reading from pipe: ", error);
                retry_count++;
                
                if (retry_count > 10) {
                    LOG_ERROR("Read error retry count has reached the limit, exiting read loop");
                    break;
                }
                
                std::this_thread::sleep_for(std::chrono::milliseconds(20 * retry_count));
            } else {
                // IO_PENDING is the normal state for asynchronous IO
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        } else {
            // ReadFile successfully but no data - similar to reading 0 bytes but not EOF on UNIX
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        
        // Periodically check if the process is still running (similar to UNIX's waitpid check)
        if (retry_count > 3) {
            DWORD exit_code;
            if (GetExitCodeProcess(process_handle_, &exit_code) && exit_code != STILL_ACTIVE) {
                LOG_WARNING("Service process exited, exit code: ", exit_code);
                break;
            }
        }
    }
#else
    // POSIX implementation
    // Not tied to running_: a failed write clears that, while replies the
    // server sent before going away may still be waiting in the pipe.
    while (!stopping_) {
        pollfd readable{stdout_pipe_[0], POLLIN, 0};
        const int ready = poll(&readable, 1, poll_interval_ms);
        if (ready == 0 || (ready == -1 && errno == EINTR)) {
            continue;
        }
        if (ready == -1) {
            LOG_ERROR("Error waiting on pipe: ", strerror(errno));
            break;
        }
        
        // Read data
        ssize_t bytes_read = read(stdout_pipe_[0], buffer, buffer_size - 1);
        
        if (bytes_read > 0) {
            buffer[bytes_read] = '\0';
            data_buffer.append(buffer, bytes_read);
            
            // Process complete JSON-RPC message
            size_t pos = 0;
            while ((pos = data_buffer.find('\n')) != std::string::npos) {
                std::string line = data_buffer.substr(0, pos);
                data_buffer.erase(0, pos + 1);
                
                if (!line.empty()) {
                    try {
                        json message = json::parse(line);
                        
                        if (message.contains("jsonrpc") && message["jsonrpc"] == "2.0") {
                            if (message.contains("id") && !message["id"].is_null() && !message.contains("method")) {
                                // This is a response
                                json id = message["id"];
                                
                                std::lock_guard<std::mutex> lock(response_mutex_);
                                auto it = pending_requests_.find(id);
                                
                                if (it != pending_requests_.end()) {
                                    if (message.contains("result")) {
                                        it->second.set_value(message["result"]);
                                    } else if (message.contains("error")) {
                                        json error_result = {
                                            {"isError", true},
                                            {"error", message["error"]}
                                        };
                                        it->second.set_value(error_result);
                                    } else {
                                        it->second.set_value(json::object());
                                    }
                                    
                                    pending_requests_.erase(it);
                                } else {
                                    LOG_WARNING("Received response for unknown request ID: ", id);
                                }
                            } else if (message.contains("method")) {
                                // This is a request or notification
                                LOG_INFO("Received request/notification: ", message["method"]);
                                // Currently not handling requests from the server
                            }
                        }
                    } catch (const json::exception& e) {
                        LOG_INFO("message: ", line);
                    }
                }
            }
        } else if (bytes_read == 0) {
            // Pipe is closed
            LOG_WARNING("Pipe closed by server");
            break;
        } else if (bytes_read == -1) {
            if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                LOG_ERROR("Error reading from pipe: ", strerror(errno));
                break;
            }
        }
    }
#endif
    
    // Nothing can answer the requests still waiting, and none may be added
    {
        std::lock_guard<std::mutex> lock(response_mutex_);
        running_ = false;
        fail_pending_requests("Server process closed the connection");
    }
    
    LOG_INFO("Read thread stopped");
}

void stdio_client::fail_pending_requests(const std::string& reason) {
    for (auto& [id, promise] : pending_requests_) {
        promise.set_value(connection_error(reason));
    }
    pending_requests_.clear();
}

std::string stdio_client::write_frame(const std::string& frame) {
    // One frame at a time: a large one takes several writes. response_mutex_
    // is not held here, so replies are still delivered while a write waits for
    // the server to make room.
    std::lock_guard<std::mutex> lock(write_mutex_);
    
#if !defined(_WIN32)
    sigpipe_guard sigpipe;
#endif
    std::string error;
    size_t written = 0;
    
    while (written < frame.size()) {
        // Set when the server goes away, the client stops, or an earlier
        // write failed and left the stream in the middle of a frame
        if (!running_) {
            return "connection closed";
        }
        
#if defined(_WIN32)
        // Small chunks: a non-blocking write may take nothing at all if it
        // does not fit in the pipe's buffer
        const size_t remaining = frame.size() - written;
        const DWORD chunk = static_cast<DWORD>(remaining < 4096 ? remaining : 4096);
        DWORD bytes_written = 0;
        if (!WriteFile(stdin_pipe_[1], frame.data() + written, chunk, &bytes_written, NULL)) {
            error = std::system_category().message(static_cast<int>(GetLastError()));
            break;
        }
        if (bytes_written == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        written += bytes_written;
#else
        const ssize_t bytes_written = write(stdin_pipe_[1], frame.data() + written, frame.size() - written);
        if (bytes_written >= 0) {
            written += static_cast<size_t>(bytes_written);
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            pollfd writable{stdin_pipe_[1], POLLOUT, 0};
            poll(&writable, 1, poll_interval_ms);
        } else if (errno != EINTR) {
            if (errno == EPIPE) {
                sigpipe.raised();
            }
            error = std::system_category().message(errno);
            break;
        }
#endif
    }
    
    if (!error.empty()) {
        running_ = false;
    }
    return error;
}

json stdio_client::send_jsonrpc(const request& req) {
    const std::string frame = req.to_json().dump() + "\n";
    
    // Registered before the write: the reply can arrive before it returns
    std::future<json> response_future;
    {
        std::lock_guard<std::mutex> lock(response_mutex_);
        if (!running_) {
            throw mcp_exception(error_code::internal_error, "Server process not running");
        }
        if (!req.is_notification()) {
            response_future = pending_requests_[req.id].get_future();
        }
        ++active_senders_;
    }
    
    // Whichever way the call ends, forget the request and let a waiting stop
    // proceed
    struct call_scope {
        stdio_client& self;
        const json& id;
        
        ~call_scope() {
            std::lock_guard<std::mutex> lock(self.response_mutex_);
            if (!id.is_null()) {
                self.pending_requests_.erase(id);
            }
            if (--self.active_senders_ == 0) {
                self.senders_cv_.notify_all();
            }
        }
    } scope{*this, req.id};
    
    const std::string write_error = write_frame(frame);
    if (!write_error.empty()) {
        LOG_ERROR("Failed to write request: ", write_error);
        throw mcp_exception(error_code::internal_error, "Failed to write to pipe: " + write_error);
    }
    
    // If this is a notification, no need to wait for a response
    if (req.is_notification()) {
        return json::object();
    }
    
    // Wait for response, set timeout
    const auto timeout = std::chrono::seconds(60);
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
        throw mcp_exception(error_code::internal_error, "Timeout waiting for response");
    }
}

} // namespace mcp 
