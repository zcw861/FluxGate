#ifndef FLUXGATE_BUFFERBUDGET_H
#define FLUXGATE_BUFFERBUDGET_H

#include <atomic>
#include <cstddef>
#include "fluxgate/NonCopyable.h"

namespace fluxgate {

//进程级上限只约束双向缓冲的有效容量和替换时暂存的新块，不包含内核和分配器开销。
class BufferBudget : private NonCopyable {
public:
    explicit BufferBudget(std::size_t limit) noexcept : limit_(limit) {}
    std::size_t inUse() const noexcept { return used_.load(std::memory_order_relaxed); }

    //一条会话只在所属Worker内调整额度。先预留两个方向，释放完两块存储后统一归还。
    class Reservation {
    public:
        Reservation() noexcept = default;
        explicit Reservation(BufferBudget& budget) noexcept : budget_(budget.limit_ ? &budget : nullptr) {}
        Reservation(Reservation&& other) noexcept : budget_(other.budget_), bytes_(other.bytes_) {
            other.budget_ = nullptr;
            other.bytes_ = 0;
        }
        ~Reservation() { release(bytes_); }

        bool acquire(std::size_t amount) noexcept {
            if (!budget_) {
                return true;
            }
            //CAS只保护数值上限，不用于跨线程发布数据。先做减法以避免加法回绕。
            auto current = budget_->inUse();
            while (amount <= budget_->limit_ - current) {
                if (budget_->used_.compare_exchange_weak(current, current + amount, std::memory_order_relaxed)) {
                    bytes_ += amount;
                    return true;
                }
            }
            return false;
        }

        void release(std::size_t amount) noexcept {
            if (budget_ && amount) {
                bytes_ -= amount;
                budget_->used_.fetch_sub(amount, std::memory_order_relaxed);
            }
        }

    private:
        BufferBudget* budget_ = nullptr;
        std::size_t bytes_ = 0;
    };

private:
    const std::size_t limit_;
    std::atomic<std::size_t> used_{0};
};

}

#endif
