//Metrics.cpp：实现无锁原子计数和日志文本快照。
#include "fluxgate/Metrics.h"

#include <sstream>

namespace fluxgate {
namespace {

constexpr const char* rejectReasons[] = {
    "budget", "pending_queue", "socket_setup", "no_healthy_backend", "connect",
    "resource_exhaustion", "resource_backoff", "session_setup", "shutdown"
};
static_assert(sizeof(rejectReasons) / sizeof(rejectReasons[0]) == static_cast<std::size_t>(RejectReason::Count),
              "every rejection reason must have a name");

}

Metrics::Metrics()
    : accepted_(0),
      active_(0),
      connectFailures_(0),
      acceptResourceExhaustion_(0),
      clientToBackendBytes_(0),
      backendToClientBytes_(0) {
    for (auto& counter : rejectedByReason_) {
        std::atomic_init(&counter, std::uint64_t{0});
    }
}

//每个更新函数只执行原子操作，避免在高频I/O路径中使用互斥锁。
void Metrics::onAccepted() { accepted_.fetch_add(1); }
void Metrics::onOpened() { active_.fetch_add(1); }
void Metrics::onClosed() {
    const std::uint64_t current = active_.load();
    if (current > 0) active_.fetch_sub(1);
}
void Metrics::onRejected(RejectReason reason) {
    rejectedByReason_[static_cast<std::size_t>(reason)].fetch_add(1, std::memory_order_relaxed);
}
void Metrics::onConnectFailure() { connectFailures_.fetch_add(1); }
void Metrics::onAcceptResourceExhaustion() { acceptResourceExhaustion_.fetch_add(1, std::memory_order_relaxed); }
void Metrics::addClientToBackend(std::size_t bytes) { clientToBackendBytes_.fetch_add(bytes); }
void Metrics::addBackendToClient(std::size_t bytes) { backendToClientBytes_.fetch_add(bytes); }

//读取各原子计数生成近似一致的观测快照，不阻塞业务线程。
std::string Metrics::snapshot() const {
    std::array<std::uint64_t, static_cast<std::size_t>(RejectReason::Count)> reasons;
    std::uint64_t rejected = 0;
    for (std::size_t index = 0; index < reasons.size(); ++index) {
        reasons[index] = rejectedByReason_[index].load(std::memory_order_relaxed);
        rejected += reasons[index];
    }
    std::ostringstream stream;
    stream << "accepted=" << accepted_.load()
           << " active=" << active_.load()
           << " rejected=" << rejected
           << " connect_failures=" << connectFailures_.load()
           << " accept_resource_exhaustion=" << acceptResourceExhaustion_.load(std::memory_order_relaxed)
           << " c2b_bytes=" << clientToBackendBytes_.load()
           << " b2c_bytes=" << backendToClientBytes_.load();
    for (std::size_t index = 0; index < reasons.size(); ++index) {
        stream << " rejected_" << rejectReasons[index] << '=' << reasons[index];
    }
    return stream.str();
}

}
