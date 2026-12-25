#ifndef FLUXGATE_ADMISSIONBACKOFF_H
#define FLUXGATE_ADMISSIONBACKOFF_H

#include <atomic>
#include <chrono>
#include "base/NonCopyable.h"

namespace fluxgate {

//Acceptor 和各 Worker 共享一个单调时钟退避截止时间，只暂停新接入。
class AdmissionBackoff : private NonCopyable {
public:
    using Clock = std::chrono::steady_clock;

    AdmissionBackoff() noexcept : retryAt_(Clock::duration::min().count()) {}

    //并发的失败可以延长等待时间。仅首次进入本轮退避的调用方输出日志。
    bool pause(Clock::time_point now = Clock::now()) noexcept {
        const auto until = (now + std::chrono::milliseconds(100)).time_since_epoch().count();
        auto previous = retryAt_.load(std::memory_order_relaxed);
        while (previous < until) {
            if (retryAt_.compare_exchange_weak(previous, until, std::memory_order_relaxed)) {
                return previous <= now.time_since_epoch().count();
            }
        }
        return false;
    }

    //正常接入不需要读钟。先取截止值，再按需读取单调时钟，避免误判刚刚到期的退避。
    template<class ReadClock>
    Clock::time_point deadline(ReadClock readClock) const noexcept {
        const auto idle = Clock::duration::min().count();
        auto observed = retryAt_.load(std::memory_order_relaxed);
        while (observed != idle) {
            const auto retry = Clock::time_point(Clock::duration(observed));
            if (readClock() < retry) {
                return retry;
            }
            //只清除本次看见的旧值。失败时observed已更新，重新检查并发延长或清除的结果。
            if (retryAt_.compare_exchange_strong(observed, idle, std::memory_order_relaxed)) {
                break;
            }
        }
        return Clock::time_point::min();
    }

    Clock::time_point deadline() const noexcept {
        return deadline([] { return Clock::now(); });
    }

    bool active() const noexcept {
        return deadline() != Clock::time_point::min();
    }

private:
    //只保存一个独立的截止时间。查询线程也可以清除已失效的值，不发布其他对象状态。
    mutable std::atomic<Clock::duration::rep> retryAt_;
};

}

#endif
