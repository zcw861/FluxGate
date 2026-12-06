//Metrics.cpp：实现无锁原子计数和日志文本快照。
#include "fluxgate/Metrics.h"

#include <sstream>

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

Metrics::Metrics()
    : accepted_(0),
      active_(0),
      connecting_(0),
      connectFailures_(0),
      acceptResourceExhaustion_(0),
      clientToBackendBytes_(0),
      backendToClientBytes_(0) {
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
void Metrics::onAcceptResourceExhaustion() { acceptResourceExhaustion_.fetch_add(1, std::memory_order_relaxed); }
void Metrics::addClientToBackend(std::size_t bytes) { clientToBackendBytes_.fetch_add(bytes, std::memory_order_relaxed); }
void Metrics::addBackendToClient(std::size_t bytes) { backendToClientBytes_.fetch_add(bytes, std::memory_order_relaxed); }

//读取各原子计数生成近似一致的观测快照，不阻塞业务线程。
std::string Metrics::snapshot() const {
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
           << " accept_resource_exhaustion=" << acceptResourceExhaustion_.load(std::memory_order_relaxed)
           << " c2b_bytes=" << clientToBackendBytes_.load(std::memory_order_relaxed)
           << " b2c_bytes=" << backendToClientBytes_.load(std::memory_order_relaxed)
           << " connecting=" << connecting_.load(std::memory_order_relaxed);
    for (std::size_t index = 0; index < reasons.size(); ++index) {
        stream << " rejected_" << rejectReasons[index] << '=' << reasons[index];
    }
    for (std::size_t index = 0; index < closedByReason_.size(); ++index) {
        stream << " closed_" << closeReasons[index] << '=' << closedByReason_[index].load(std::memory_order_relaxed);
    }
    return stream.str();
}

}
