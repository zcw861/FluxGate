//HealthChecker.cpp：在独立线程中周期探测后端，并通过连续成功/失败阈值更新健康状态。
#include "fluxgate/HealthChecker.h"

#include <cerrno>
#include <chrono>
#include <cstring>
#include <stdexcept>
#include <sys/eventfd.h>
#include <unistd.h>
#include "fluxgate/Logger.h"
#include "fluxgate/Net.h"

namespace fluxgate {

HealthChecker::HealthChecker(BackendPool& pool,
                             int intervalMs,
                             int timeoutMs,
                             std::size_t failureThreshold,
                             std::size_t successThreshold)
    : pool_(pool),
      intervalMs_(intervalMs),
      timeoutMs_(timeoutMs),
      failureThreshold_(failureThreshold),
      successThreshold_(successThreshold),
      running_(false),
      cancelFd_(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)) {
    if (!cancelFd_.valid()) {
        throw std::runtime_error(std::string("health checker eventfd failed: ") + std::strerror(errno));
    }
}

HealthChecker::~HealthChecker() {
    stop();
    join();
}

void HealthChecker::start() {
    if (thread_.joinable()) {
        return;
    }
    std::uint64_t value = 0;
    while (::read(cancelFd_.get(), &value, sizeof(value)) < 0 && errno == EINTR) {}
    running_.store(true);
    try {
        thread_ = std::thread(&HealthChecker::run, this);
    } catch (...) {
        running_.store(false);
        throw;
    }
}

//在条件变量使用的锁内更新谓词，避免线程进入等待前错过停止通知。
void HealthChecker::stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_.exchange(false)) {
            return;
        }
    }
    if (!notifyEventFd(cancelFd_.get())) {
        FG_LOG_ERROR("health checker cancellation failed: %s", std::strerror(errno));
    }
    condition_.notify_one();
}

void HealthChecker::join() {
    if (thread_.joinable()) {
        thread_.join();
    }
}

//启动后立即检查一次；之后使用可中断条件变量等待下一周期。
void HealthChecker::run() {
    checkOnce();
    std::unique_lock<std::mutex> lock(mutex_);
    while (running_.load()) {
        condition_.wait_for(lock, std::chrono::milliseconds(intervalMs_), [this]() { return !running_.load(); });
        if (!running_.load()) {
            break;
        }
        lock.unlock();
        checkOnce();
        lock.lock();
    }
}

//每个后端一次独立 TCP 探测。状态只有跨过阈值时才改变，以降低抖动。
void HealthChecker::checkOnce() {
    const std::vector<std::shared_ptr<Backend> >& backends = pool_.all();
    for (std::size_t i = 0; i < backends.size() && running_.load(); ++i) {
        const std::shared_ptr<Backend>& backend = backends[i];
        ProbeState& state = probeStates_[backend.get()];
        const auto result = waitForConnect(backend->endpoint(), timeoutMs_, cancelFd_.get());
        if (!running_.load()) {
            return;
        }
        if (result == ProbeResult::LocalResourceExhaustion) {
            continue;
        }
        const bool reachable = result == ProbeResult::Reachable;
        const bool previous = backend->healthy();

        if (reachable) {
            state.consecutiveFailures = 0;
            ++state.consecutiveSuccesses;
            if (!previous && state.consecutiveSuccesses >= successThreshold_) {
                backend->setHealthy(true);
            }
        } else {
            state.consecutiveSuccesses = 0;
            ++state.consecutiveFailures;
            if (previous && state.consecutiveFailures >= failureThreshold_) {
                backend->setHealthy(false);
            }
        }

        const bool current = backend->healthy();
        if (current != previous) {
            FG_LOG_WARN("backend %s (%s) changed state to %s after %zu consecutive %s probe(s)",
                        backend->name().c_str(),
                        backend->endpoint().text.c_str(),
                        current ? "HEALTHY" : "UNHEALTHY",
                        current ? state.consecutiveSuccesses : state.consecutiveFailures,
                        current ? "successful" : "failed");
        }
    }
}

}
