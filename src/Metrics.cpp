//Metrics.cpp：实现无锁原子计数和日志文本快照。
#include "fluxgate/Metrics.h"

#include <sstream>
#include <stdexcept>

namespace fluxgate {
namespace {

constexpr const char* rejectReasons[] = {
    "budget", "pending_queue", "socket_setup", "no_healthy_backend", "connect",
    "resource_exhaustion", "resource_backoff", "session_setup", "shutdown"
};
constexpr const char* closeReasons[] = {
    "end_of_stream", "io_error", "connect_error", "resource_exhaustion", "connect_timeout",
    "idle_timeout", "epoll_error", "drain_deadline", "worker_stopping"
};
static_assert(sizeof(rejectReasons) / sizeof(rejectReasons[0]) == static_cast<std::size_t>(RejectReason::Count),
              "every rejection reason must have a name");
static_assert(sizeof(closeReasons) / sizeof(closeReasons[0]) == static_cast<std::size_t>(SessionResult::Count),
              "every close reason must have a name");

}

const char* sessionCloseReason(SessionResult result) noexcept {
    return closeReasons[static_cast<std::size_t>(result)];
}

Metrics::Metrics(std::size_t workers)
    : accepted_(0),
      active_(0),
      connecting_(0),
      connectFailures_(0),
      acceptResourceExhaustion_(0),
      workerCount_(workers),
      forwardingCounters_(new ForwardingCounters[workers]) {
    for (auto& counter : rejectedByReason_) {
        std::atomic_init(&counter, std::uint64_t{0});
    }
    for (auto& counter : closedByReason_) {
        std::atomic_init(&counter, std::uint64_t{0});
    }
}

//指标只计数，连接的生命周期由 Worker 和 SPSC 队列同步。
void Metrics::onAccepted() { accepted_.fetch_add(1, std::memory_order_relaxed); }
void Metrics::onOpened(bool connecting) {
    active_.fetch_add(1, std::memory_order_relaxed);
    if (connecting) {
        connecting_.fetch_add(1, std::memory_order_relaxed);
    }
}
void Metrics::onConnected() {
    connecting_.fetch_sub(1, std::memory_order_relaxed);
}
void Metrics::onClosed(SessionResult reason, bool connecting) {
    //还在建连的会话关闭时，要同时清理建连和活动两个计数。
    if (connecting) {
        onConnected();
    }
    active_.fetch_sub(1, std::memory_order_relaxed);
    closedByReason_[static_cast<std::size_t>(reason)].fetch_add(1, std::memory_order_relaxed);
}
void Metrics::onRejected(RejectReason reason) {
    rejectedByReason_[static_cast<std::size_t>(reason)].fetch_add(1, std::memory_order_relaxed);
}
void Metrics::onConnectFailure() { connectFailures_.fetch_add(1, std::memory_order_relaxed); }
void Metrics::onConnectRetry() { connectRetries_.fetch_add(1, std::memory_order_relaxed); }
void Metrics::onConnectRetrySuccess() { connectRetrySuccesses_.fetch_add(1, std::memory_order_relaxed); }
void Metrics::onAcceptResourceExhaustion() { acceptResourceExhaustion_.fetch_add(1, std::memory_order_relaxed); }
ForwardingCounters& Metrics::forwardingCounters(std::size_t worker) {
    if (worker >= workerCount_) {
        throw std::out_of_range("missing forwarding counters for worker");
    }
    return forwardingCounters_[worker];
}

Metrics::ForwardedBytes Metrics::forwardedBytes() const noexcept {
    ForwardedBytes total{0, 0};
    for (std::size_t index = 0; index < workerCount_; ++index) {
        const auto& counters = forwardingCounters_[index];
        total.clientToBackend += counters.clientToBackend.load(std::memory_order_relaxed);
        total.backendToClient += counters.backendToClient.load(std::memory_order_relaxed);
    }
    return total;
}

//读取各原子计数生成近似一致的观测快照，不阻塞业务线程。
std::string Metrics::snapshot() const {
    const auto forwarded = forwardedBytes();
    std::array<std::uint64_t, static_cast<std::size_t>(RejectReason::Count)> reasons;
    std::uint64_t rejected = 0;
    for (std::size_t index = 0; index < reasons.size(); ++index) {
        reasons[index] = rejectedByReason_[index].load(std::memory_order_relaxed);
        rejected += reasons[index];
    }
    std::ostringstream stream;
    stream << "accepted=" << accepted_.load(std::memory_order_relaxed)
           << " active=" << active_.load(std::memory_order_relaxed)
           << " rejected=" << rejected
           << " connect_failures=" << connectFailures_.load(std::memory_order_relaxed)
           << " connect_retries=" << connectRetries_.load(std::memory_order_relaxed)
           << " connect_retry_successes=" << connectRetrySuccesses_.load(std::memory_order_relaxed)
           << " accept_resource_exhaustion=" << acceptResourceExhaustion_.load(std::memory_order_relaxed)
           << " c2b_bytes=" << forwarded.clientToBackend
           << " b2c_bytes=" << forwarded.backendToClient
           << " connecting=" << connecting_.load(std::memory_order_relaxed);
    for (std::size_t index = 0; index < reasons.size(); ++index) {
        stream << " rejected_" << rejectReasons[index] << '=' << reasons[index];
    }
    for (std::size_t index = 0; index < closedByReason_.size(); ++index) {
        stream << " closed_" << closeReasons[index] << '=' << closedByReason_[index].load(std::memory_order_relaxed);
    }
    return stream.str();
}

void Metrics::writePrometheus(std::ostream& stream) const {
    const auto forwarded = forwardedBytes();
    const auto connecting = connecting_.load(std::memory_order_relaxed);
    const auto active = active_.load(std::memory_order_relaxed);
    const auto forwarding = active > connecting ? active - connecting : 0;
    stream << "# TYPE fluxgate_connections_accepted_total counter\n"
           << "fluxgate_connections_accepted_total " << accepted_.load(std::memory_order_relaxed) << '\n'
           << "# TYPE fluxgate_upstream_connect_failures_total counter\n"
           << "fluxgate_upstream_connect_failures_total " << connectFailures_.load(std::memory_order_relaxed) << '\n'
           << "# TYPE fluxgate_upstream_connect_retries_total counter\n"
           << "fluxgate_upstream_connect_retries_total " << connectRetries_.load(std::memory_order_relaxed) << '\n'
           << "# TYPE fluxgate_upstream_connect_retry_successes_total counter\n"
           << "fluxgate_upstream_connect_retry_successes_total " << connectRetrySuccesses_.load(std::memory_order_relaxed)
           << '\n'
           << "# TYPE fluxgate_accept_resource_exhaustion_total counter\n"
           << "fluxgate_accept_resource_exhaustion_total " << acceptResourceExhaustion_.load(std::memory_order_relaxed)
           << '\n'
           << "# TYPE fluxgate_sessions gauge\n"
           << "fluxgate_sessions{state=\"connecting\"} " << connecting << '\n'
           << "fluxgate_sessions{state=\"forwarding\"} " << forwarding << '\n'
           << "# TYPE fluxgate_forwarded_bytes_total counter\n"
           << "fluxgate_forwarded_bytes_total{direction=\"client_to_backend\"} "
           << forwarded.clientToBackend << '\n'
           << "fluxgate_forwarded_bytes_total{direction=\"backend_to_client\"} "
           << forwarded.backendToClient << '\n'
           << "# TYPE fluxgate_connections_rejected_total counter\n";
    for (std::size_t index = 0; index < rejectedByReason_.size(); ++index) {
        stream << "fluxgate_connections_rejected_total{reason=\"" << rejectReasons[index] << "\"} "
               << rejectedByReason_[index].load(std::memory_order_relaxed) << '\n';
    }
    stream << "# TYPE fluxgate_session_closures_total counter\n";
    for (std::size_t index = 0; index < closedByReason_.size(); ++index) {
        stream << "fluxgate_session_closures_total{reason=\"" << closeReasons[index] << "\"} "
               << closedByReason_[index].load(std::memory_order_relaxed) << '\n';
    }
}

}
