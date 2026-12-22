#ifndef FLUXGATE_CONNECTIONBUDGET_H
#define FLUXGATE_CONNECTIONBUDGET_H

#include <atomic>
#include <cstddef>
#include <memory>
#include "fluxgate/NonCopyable.h"

namespace fluxgate {

//进程持有预算，接入队列和会话通过移动令牌转移一份额度。
class ConnectionBudget : private NonCopyable {
    struct ReleasePermit {
        void operator()(ConnectionBudget* budget) const noexcept {
            //来源表可能在最后一份令牌归还后销毁该预算。
            budget->inUse_.fetch_sub(1, std::memory_order_release);
        }
    };

public:
    using Permit = std::unique_ptr<ConnectionBudget, ReleasePermit>;

    explicit ConnectionBudget(std::size_t limit) noexcept : limit_(limit), inUse_(0) {}

    //观察模式也跟踪超额占用。取旧值和加一必须是同一次操作，避免多个Worker同时低估。
    Permit acquireObserved(bool& exceeded) noexcept {
        exceeded = inUse_.fetch_add(1, std::memory_order_relaxed) >= limit_;
        return Permit(this);
    }

    Permit tryAcquire() noexcept {
        auto current = inUse();
        //计数只约束额度。连接所有权由队列的 release/acquire 发布。
        while (current < limit_) {
            if (inUse_.compare_exchange_weak(current, current + 1, std::memory_order_relaxed)) {
                return Permit(this);
            }
        }
        return Permit();
    }

    std::size_t inUse() const noexcept { return inUse_.load(std::memory_order_relaxed); }
    bool unused() const noexcept { return inUse_.load(std::memory_order_acquire) == 0; }
    std::size_t limit() const noexcept { return limit_; }

private:
    const std::size_t limit_;
    std::atomic<std::size_t> inUse_;
};

}

#endif
