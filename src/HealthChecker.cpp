//HealthChecker.cpp：在独立线程中周期探测后端，并通过连续成功/失败阈值更新健康状态。
#include "fluxgate/HealthChecker.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <new>
#include <poll.h>
#include <stdexcept>
#include <system_error>
#include <sys/eventfd.h>
#include <unistd.h>
#include <utility>
#include <vector>
#include "fluxgate/Logger.h"
#include "fluxgate/Net.h"

namespace fluxgate {
namespace {

struct Probe {
    Backend* backend;
    UniqueFd fd;
    std::chrono::steady_clock::time_point deadline;
    std::uint64_t generation;
};

int connectResult(int fd) {
    int error = 0;
    socklen_t length = sizeof(error);
    return ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &length) == 0 ? error : errno;
}

}

HealthChecker::HealthChecker(BackendPool& pool, const AppConfig& config)
    : pool_(pool),
      intervalMs_(config.healthCheckIntervalMs),
      timeoutMs_(config.healthCheckTimeoutMs),
      maxInFlight_(config.healthCheckMaxInFlight),
      failureThreshold_(config.healthCheckFailureThreshold),
      successThreshold_(config.healthCheckSuccessThreshold),
      nextBackend_(0),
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

//每轮以开始时刻加探测周期为截止时间。提前完成时可取消地等待下一轮。
void HealthChecker::run() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (running_.load()) {
        const auto deadline = Clock::now() + std::chrono::milliseconds(intervalMs_);
        lock.unlock();
        try {
            checkOnce(deadline);
        } catch (const std::bad_alloc&) {
            FG_LOG_WARN("health checker skipped the remainder of the round after allocation failed");
        }
        lock.lock();
        condition_.wait_until(lock, deadline, [this]() { return !running_.load(); });
    }
}

void HealthChecker::checkOnce(Clock::time_point roundDeadline) {
    //整轮保留路由所有权，探测完成时旧节点仍然有效。
    const auto routing = pool_.routing();
    const auto& backends = routing->backends;
    nextBackend_ %= backends.size();
    const auto timeout = std::chrono::milliseconds(timeoutMs_);
    const auto capacity = std::min(maxInFlight_, backends.size());
    std::vector<Probe> probes;
    std::vector<pollfd> descriptors;
    probes.reserve(capacity);
    descriptors.reserve(capacity + 1);
    std::size_t started = 0;

    while (running_.load()) {
        while (started < backends.size() && probes.size() < capacity && running_.load()) {
            const auto deadline = Clock::now() + timeout;
            if (deadline > roundDeadline) {
                break;
            }
            auto& backend = *backends[nextBackend_].backend;
            const auto generation = backend.probeGeneration_.load();
            nextBackend_ = (nextBackend_ + 1) % backends.size();
            ++started;
            try {
                const auto result = connectNonBlocking(backend.endpoint());
                UniqueFd fd(result.fd);
                if (result.connecting) {
                    probes.push_back({&backend, std::move(fd), deadline, generation});
                } else {
                    applyProbe(backend, generation, 0);
                }
            } catch (const std::system_error& error) {
                applyProbe(backend, generation, error.code().value());
            }
        }
        if (probes.empty() || !running_.load()) {
            return;
        }

        auto nextDeadline = roundDeadline;
        descriptors.clear();
        descriptors.push_back({cancelFd_.get(), POLLIN, 0});
        for (const auto& probe : probes) {
            descriptors.push_back({probe.fd.get(), POLLOUT, 0});
            nextDeadline = std::min(nextDeadline, probe.deadline);
        }
        const int ready = ::poll(descriptors.data(), descriptors.size(), pollTimeoutUntil(nextDeadline, timeoutMs_));
        if (ready < 0) {
            if (errno == EINTR) {
                continue;
            }
            FG_LOG_WARN("health checker poll failed: %s", std::strerror(errno));
            return;
        }
        if (descriptors.front().revents != 0 || !running_.load()) {
            return;
        }

        const auto now = Clock::now();
        //从尾部回收已完成的探测，保留尚未处理的 pollfd 下标。
        for (std::size_t remaining = probes.size(); remaining > 0; --remaining) {
            const std::size_t index = remaining - 1;
            auto& probe = probes[index];
            const short events = descriptors[index + 1].revents;
            if (events == 0 && now < probe.deadline) {
                continue;
            }
            if ((events & POLLNVAL) == 0) {
                applyProbe(*probe.backend, probe.generation, events == 0 ? ETIMEDOUT : connectResult(probe.fd.get()));
            }
            probes.erase(probes.begin() + static_cast<std::ptrdiff_t>(index));
        }
    }
}

//本机资源不足的结果跳过，健康状态只由有效的连续探测结果驱动。
void HealthChecker::applyProbe(Backend& backend, std::uint64_t generation, int connectError) {
    if (!running_.load() || isConnectResourceError(connectError)) {
        return;
    }
    using State = Backend::ProbeState;
    std::unique_lock<std::mutex> lock(backend.healthMutex_);
    //摘除前已经开始的探测不计入摘除后的恢复阈值。
    if (generation != backend.probeGeneration_.load()) {
        return;
    }
    const auto previous = backend.probeState_.load();
    auto current = previous;
    if (connectError == 0) {
        backend.consecutiveProbeFailures_ = 0;
        ++backend.consecutiveProbeSuccesses_;
        if (previous == State::AwaitingFirstProbe || backend.consecutiveProbeSuccesses_ >= successThreshold_) {
            current = State::Healthy;
        }
    } else {
        backend.consecutiveProbeSuccesses_ = 0;
        ++backend.consecutiveProbeFailures_;
        if (backend.consecutiveProbeFailures_ >= failureThreshold_) {
            current = State::Unhealthy;
        }
    }

    if (current == previous) {
        return;
    }
    backend.probeState_.store(current);
    const bool healthy = current == State::Healthy;
    const auto consecutive = healthy ? backend.consecutiveProbeSuccesses_ : backend.consecutiveProbeFailures_;
    if (healthy && previous == State::Unhealthy) {
        backend.passiveFailures_ = 0;
        backend.passiveWindowEnd_ = {};
    }
    lock.unlock();
    if (previous != State::AwaitingFirstProbe || !healthy) {
        FG_LOG_WARN("backend %s (%s) changed state to %s after %zu consecutive %s probe(s)",
                    backend.name().c_str(), backend.endpoint().text.c_str(),
                    healthy ? "HEALTHY" : "UNHEALTHY",
                    consecutive, healthy ? "successful" : "failed");
    }
}

}
