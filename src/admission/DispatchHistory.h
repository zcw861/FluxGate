#ifndef FLUXGATE_DISPATCHHISTORY_H
#define FLUXGATE_DISPATCHHISTORY_H

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>

namespace fluxgate {

//只由Acceptor维护。队列中对象的所有权已移交给消费者，不能从生产者探读队头。
class DispatchHistory {
public:
    using Clock = std::chrono::steady_clock;

    void record(Clock::time_point dispatched) noexcept {
        times_[next_] = dispatched;
        next_ = (next_ + 1) % times_.size();
    }

    //FIFO中仍排队的是最后depth次成功投递。超过窗口时只取可见等待时间的下界。
    Clock::duration wait(std::size_t depth, Clock::time_point now) const noexcept {
        if (!depth) {
            return Clock::duration::zero();
        }
        const auto count = std::min(depth, times_.size());
        return now - times_[(next_ + times_.size() - count) % times_.size()];
    }

    bool preferNext(std::size_t depth, const DispatchHistory& other, std::size_t otherDepth,
                    Clock::time_point now, Clock::duration threshold) const noexcept {
        //下界足以确认原队列已超阈，但不能证明候选队列未超阈。候选队头必须仍在窗口内。
        return otherDepth < depth && otherDepth <= other.times_.size() &&
               wait(depth, now) >= threshold && other.wait(otherDepth, now) < threshold;
    }

private:
    std::array<Clock::time_point, 64> times_{};
    std::size_t next_ = 0;
};

}

#endif
