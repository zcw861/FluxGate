//ManagementServer.cpp 负责本机指标、存活检查和就绪检查。
#include "fluxgate/ManagementServer.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <poll.h>
#include <sstream>
#include <system_error>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include "fluxgate/AdmissionBackoff.h"
#include "fluxgate/BackendPool.h"
#include "fluxgate/ConnectionBudget.h"
#include "fluxgate/Logger.h"
#include "fluxgate/Metrics.h"
#include "fluxgate/Net.h"
#include "fluxgate/Worker.h"

namespace fluxgate {
namespace {

constexpr int requestTimeoutMs = 500;
constexpr std::size_t maxHeaderBytes = 4096;

std::string getPath(const std::string& header) {
    const std::string line = header.substr(0, header.find("\r\n"));
    if (line.compare(0, 4, "GET ") != 0) {
        return {};
    }
    const auto separator = line.find(' ', 4);
    if (separator == std::string::npos) {
        return {};
    }
    const auto version = line.substr(separator + 1);
    if (version != "HTTP/1.0" && version != "HTTP/1.1") {
        return {};
    }
    return line.substr(4, separator - 4);
}

std::string escapeLabel(const std::string& value) {
    std::string escaped;
    escaped.reserve(value.size());
    for (const char ch : value) {
        if (ch == '\n') {
            escaped += "\\n";
        } else {
            if (ch == '"' || ch == '\\') {
                escaped += '\\';
            }
            escaped += ch;
        }
    }
    return escaped;
}

}

ManagementServer::ManagementServer(std::uint16_t port, const Metrics& metrics, const BackendPool& backends,
                                   const ConnectionBudget& budget, const AdmissionBackoff& backoff,
                                   const std::vector<std::unique_ptr<Worker> >& workers)
    : metrics_(metrics),
      backends_(backends),
      budget_(budget),
      backoff_(backoff),
      workers_(workers),
      listener_(createListenSocket("127.0.0.1", port, 16)),
      cancel_(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)),
      state_(State::Serving) {
    if (!cancel_.valid()) {
        throw std::system_error(errno, std::generic_category(), "management eventfd failed");
    }
    thread_ = std::thread(&ManagementServer::run, this);
}

ManagementServer::~ManagementServer() {
    state_.store(State::Stopping, std::memory_order_relaxed);
    if (!notifyEventFd(cancel_.get())) {
        FG_LOG_WARN("management eventfd write failed: %s", std::strerror(errno));
    }
    thread_.join();
}

void ManagementServer::beginDrain() noexcept {
    state_.store(State::Draining, std::memory_order_relaxed);
}

//就绪表示仍可接入新会话。排空中的进程仍可提供存活检查。
bool ManagementServer::ready(const BackendRouting& routing) const {
    if (state_.load(std::memory_order_relaxed) != State::Serving ||
        budget_.inUse() >= budget_.limit() || backoff_.active()) {
        return false;
    }
    return backends_.hasHealthyBackend(routing) &&
        std::any_of(workers_.begin(), workers_.end(), [](const std::unique_ptr<Worker>& worker) {
            return worker->accepting();
        });
}

std::string ManagementServer::renderMetrics() const {
    std::ostringstream stream;
    //本次输出的路由代次、后端指标和就绪状态共用同一份路由视图。
    const auto routing = backends_.routing();
    metrics_.writePrometheus(stream);

    std::size_t pending = 0;
    if (metrics_.latencyEnabled()) {
        stream << "# TYPE fluxgate_worker_pending_connections gauge\n";
    }
    for (std::size_t i = 0; i < workers_.size(); ++i) {
        //总量和分项使用同一次队列快照。
        const auto count = workers_[i]->pendingConnections();
        pending += count;
        if (metrics_.latencyEnabled()) {
            stream << "fluxgate_worker_pending_connections{worker=\"" << i << "\"} " << count << '\n';
        }
    }
    stream << "# TYPE fluxgate_connection_limit gauge\n"
           << "fluxgate_connection_limit " << budget_.limit() << '\n'
           << "# TYPE fluxgate_connections_in_use gauge\n"
           << "fluxgate_connections_in_use " << budget_.inUse() << '\n'
           << "# TYPE fluxgate_pending_connections gauge\n"
           << "fluxgate_pending_connections " << pending << '\n'
           << "# TYPE fluxgate_admission_backoff gauge\n"
           << "fluxgate_admission_backoff " << (backoff_.active() ? 1 : 0) << '\n'
           << "# TYPE fluxgate_routing_generation gauge\n"
           << "fluxgate_routing_generation " << routing->generation << '\n'
           << "# TYPE fluxgate_ready gauge\n"
           << "fluxgate_ready " << (ready(*routing) ? 1 : 0) << '\n'
           << "# TYPE fluxgate_backend_healthy gauge\n";
    for (const auto& route : routing->backends) {
        const auto& backend = route.backend;
        stream << "fluxgate_backend_healthy{backend=\"" << escapeLabel(backend->name()) << "\"} "
               << (backend->healthy() ? 1 : 0) << '\n';
    }
    stream << "# TYPE fluxgate_backend_draining gauge\n";
    for (const auto& route : routing->backends) {
        stream << "fluxgate_backend_draining{backend=\"" << escapeLabel(route.backend->name()) << "\"} "
               << (route.draining ? 1 : 0) << '\n';
    }
    stream << "# TYPE fluxgate_backend_weight gauge\n";
    for (const auto& route : routing->backends) {
        stream << "fluxgate_backend_weight{backend=\"" << escapeLabel(route.backend->name()) << "\"} "
               << route.weight << '\n';
    }
    stream << "# TYPE fluxgate_backend_passive_ejections_total counter\n";
    for (const auto& route : routing->backends) {
        const auto& backend = route.backend;
        stream << "fluxgate_backend_passive_ejections_total{backend=\"" << escapeLabel(backend->name()) << "\"} "
               << backend->passiveEjections() << '\n';
    }
    stream << "# TYPE fluxgate_backend_active_connections gauge\n";
    for (const auto& route : routing->backends) {
        const auto& backend = route.backend;
        stream << "fluxgate_backend_active_connections{backend=\"" << escapeLabel(backend->name()) << "\"} "
               << backend->activeConnections() << '\n';
    }
    return stream.str();
}

bool ManagementServer::waitFor(int fd, short events, Clock::time_point deadline) const {
    pollfd descriptors[] = {{cancel_.get(), POLLIN, 0}, {fd, events, 0}};
    const bool waitingForClient = deadline == Clock::time_point::max();
    while (state_.load(std::memory_order_relaxed) != State::Stopping) {
        const int timeout = waitingForClient ? 1000 : pollTimeoutUntil(deadline, requestTimeoutMs);
        if (timeout == 0) {
            return false;
        }
        const int count = ::poll(descriptors, 2, timeout);
        if (count > 0) {
            return descriptors[0].revents == 0 && (descriptors[1].revents & events) != 0;
        }
        if (count < 0 && errno != EINTR) {
            return false;
        }
    }
    return false;
}

void ManagementServer::serve(int fd) {
    //一个管理连接只服务一次请求，读取请求头和发送响应共享时间预算。
    const auto deadline = Clock::now() + std::chrono::milliseconds(requestTimeoutMs);
    std::array<char, maxHeaderBytes> buffer;
    std::size_t used = 0;
    std::string path;
    const char headerEnd[] = "\r\n\r\n";
    while (used < buffer.size() && waitFor(fd, POLLIN, deadline)) {
        const auto count = ::recv(fd, buffer.data() + used, buffer.size() - used, 0);
        if (count <= 0) {
            if (count < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
                continue;
            }
            return;
        }
        //保留三字节重叠，处理头部结束标记跨越两次 recv 的情况。
        const auto searchFrom = used > 3 ? used - 3 : 0;
        used += static_cast<std::size_t>(count);
        const auto end = buffer.data() + used;
        const auto delimiter = std::search(buffer.data() + searchFrom, end, headerEnd, headerEnd + 4);
        if (delimiter != end) {
            path = getPath(std::string(buffer.data(), delimiter + 2));
            break;
        }
    }
    if (path.empty()) {
        return;
    }

    const char* status = "200 OK";
    const char* contentType = "text/plain; charset=utf-8";
    std::string body;
    if (path == "/metrics") {
        contentType = "text/plain; version=0.0.4; charset=utf-8";
        body = renderMetrics();
    } else if (path == "/livez") {
        body = "ok\n";
    } else if (path == "/readyz") {
        if (ready(*backends_.routing())) {
            body = "ready\n";
        } else {
            status = "503 Service Unavailable";
            body = "not ready\n";
        }
    } else {
        status = "404 Not Found";
        body = "not found\n";
    }
    const std::string response = std::string("HTTP/1.1 ") + status + "\r\nContent-Type: " + contentType +
        "\r\nContent-Length: " + std::to_string(body.size()) + "\r\nConnection: close\r\n\r\n" + body;
    std::size_t sent = 0;
    while (sent < response.size() && waitFor(fd, POLLOUT, deadline)) {
        const auto count = ::send(fd, response.data() + sent, response.size() - sent, MSG_NOSIGNAL);
        if (count > 0) {
            sent += static_cast<std::size_t>(count);
        } else if (count == 0 || (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK)) {
            return;
        }
    }
}

void ManagementServer::run() {
    while (waitFor(listener_.get(), POLLIN, Clock::time_point::max())) {
        UniqueFd client(::accept4(listener_.get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
        if (!client.valid()) {
            const int error = errno;
            if (error != EINTR && error != EAGAIN && error != EWOULDBLOCK) {
                FG_LOG_WARN("management accept4 failed: %s", std::strerror(error));
                pollfd cancel = {cancel_.get(), POLLIN, 0};
                ::poll(&cancel, 1, 100);
            }
            continue;
        }
        try {
            serve(client.get());
        } catch (const std::exception& error) {
            FG_LOG_WARN("management request failed: %s", error.what());
        }
    }
}

}
