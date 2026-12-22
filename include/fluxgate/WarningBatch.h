#ifndef FLUXGATE_WARNINGBATCH_H
#define FLUXGATE_WARNINGBATCH_H

#include <chrono>
#include <cstdint>

namespace fluxgate {

//同一Worker按原因独占计数。仅首条和到达报告间隔的事件进入日志格式化与输出锁。
class WarningBatch {
public:
    using Clock = std::chrono::steady_clock;

    explicit WarningBatch(int intervalMs) : interval_(intervalMs) {}

    bool record(Clock::time_point now) noexcept {
        ++total_;
        last_ = now;
        if (total_ == 1 || now >= nextReport_) {
            nextReport_ = now + interval_;
            return true;
        }
        ++suppressed_;
        return false;
    }

    bool active() const noexcept { return total_ != 0; }
    bool quiet(Clock::time_point now) const noexcept { return now - last_ >= interval_; }
    std::uint64_t total() const noexcept { return total_; }
    std::uint64_t suppressed() const noexcept { return suppressed_; }
    void clear() noexcept {
        total_ = 0;
        suppressed_ = 0;
    }

private:
    const std::chrono::milliseconds interval_;
    Clock::time_point nextReport_{};
    Clock::time_point last_{};
    std::uint64_t total_ = 0;
    std::uint64_t suppressed_ = 0;
};

}

#endif
