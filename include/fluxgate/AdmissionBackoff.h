#ifndef FLUXGATE_ADMISSIONBACKOFF_H
#define FLUXGATE_ADMISSIONBACKOFF_H

#include <atomic>
#include <chrono>
#include "fluxgate/NonCopyable.h"

namespace fluxgate {

//Acceptor 和各 Worker 共享一个单调时钟退避截止时间，只暂停新接入。
class AdmissionBackoff : private NonCopyable {
public:
    using Clock = std::chrono::steady_clock;

    AdmissionBackoff() noexcept : retryAt_(Clock::duration::min().count()) {}

    //并发的失败可以延长等待时间。仅首次进入本轮退避的调用方输出日志。
    bool pause() noexcept {
        const auto now = Clock::now();
        const auto until = (now + std::chrono::milliseconds(100)).time_since_epoch().count();
        auto previous = retryAt_.load(std::memory_order_relaxed);
        while (previous < until) {
            if (retryAt_.compare_exchange_weak(previous, until, std::memory_order_relaxed)) {
                return previous <= now.time_since_epoch().count();
            }
        }
        return false;
    }

    Clock::time_point deadline() const noexcept {
        return Clock::time_point(Clock::duration(retryAt_.load(std::memory_order_relaxed)));
    }

    bool active() const noexcept {
        const auto retry = deadline();
        return retry != Clock::time_point::min() && Clock::now() < retry;
    }

private:
    std::atomic<Clock::duration::rep> retryAt_;
};

}

#endif
