#ifndef FLUXGATE_TOKENBUCKET_H
#define FLUXGATE_TOKENBUCKET_H

#include <chrono>
#include <cstdint>

namespace fluxgate {

//只有Acceptor消费和补充令牌，不需要跨线程同步。一个令牌用十亿份表示，保留不足一枚的余量。
class TokenBucket {
public:
    using Clock = std::chrono::steady_clock;

    TokenBucket(std::uint64_t rate, std::uint64_t burst) noexcept
        : rate_(rate), capacity_((burst ? burst : rate) * unit), credit_(capacity_) {}

    bool take(Clock::time_point now) noexcept {
        if (!rate_) {
            return true;
        }
        if (now > last_) {
            const auto delta = std::chrono::duration_cast<std::chrono::nanoseconds>(now - last_);
            const auto elapsed = static_cast<std::uint64_t>(delta.count());
            const auto missing = capacity_ - credit_;
            //先判断能否补满，避免长时间空闲后elapsed乘以速率溢出。
            credit_ = elapsed > missing / rate_ ? capacity_ : credit_ + elapsed * rate_;
            last_ = now;
        }
        if (credit_ < unit) {
            return false;
        }
        credit_ -= unit;
        return true;
    }

private:
    static constexpr std::uint64_t unit = 1000000000ULL;
    const std::uint64_t rate_;
    const std::uint64_t capacity_;
    std::uint64_t credit_;
    Clock::time_point last_{};
};

}

#endif
