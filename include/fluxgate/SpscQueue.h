#ifndef FLUXGATE_SPSCQUEUE_H
#define FLUXGATE_SPSCQUEUE_H

#include <atomic>
#include <cstddef>
#include <limits>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

namespace fluxgate {

//有界环形队列。一个生产者写 writeIndex_，一个消费者写 readIndex_。
template<typename T>
class SpscQueue {
    static_assert(std::is_nothrow_move_assignable<T>::value, "queue entries must move without throwing");

public:
    explicit SpscQueue(std::size_t capacity) : slots_(slotCount(capacity)), readIndex_(0), writeIndex_(0) {}

    bool tryPush(T&& value) noexcept {
        const std::size_t write = writeIndex_.load(std::memory_order_relaxed);
        const std::size_t next = nextIndex(write);
        //消费者发布槽位已释放后，生产者才可再次写入。
        if (next == readIndex_.load(std::memory_order_acquire)) {
            return false;
        }
        slots_[write] = std::move(value);
        writeIndex_.store(next, std::memory_order_release);
        return true;
    }

    bool tryPop(T& value) noexcept {
        const std::size_t read = readIndex_.load(std::memory_order_relaxed);
        //看到生产者发布的写下标后，即可读取此前写入的槽位。
        if (read == writeIndex_.load(std::memory_order_acquire)) {
            return false;
        }
        value = std::move(slots_[read]);
        readIndex_.store(nextIndex(read), std::memory_order_release);
        return true;
    }

    //由消费者查询，生产者完成发布后可用于判断排空。
    bool empty() const noexcept {
        return readIndex_.load(std::memory_order_relaxed) == writeIndex_.load(std::memory_order_acquire);
    }

    //观测线程读取两个下标的近似快照，无需在入队和出队时额外更新计数。
    std::size_t sizeEstimate() const noexcept {
        const auto read = readIndex_.load(std::memory_order_relaxed);
        const auto write = writeIndex_.load(std::memory_order_relaxed);
        return write >= read ? write - read : slots_.size() - read + write;
    }

private:
    static std::size_t slotCount(std::size_t capacity) {
        if (capacity == 0 || capacity == std::numeric_limits<std::size_t>::max()) {
            throw std::invalid_argument("invalid SPSC queue capacity");
        }
        return capacity + 1; //保留一个槽位区分满队列和空队列。
    }

    std::size_t nextIndex(std::size_t index) const noexcept {
        const std::size_t next = index + 1;
        return next == slots_.size() ? 0 : next;
    }

    std::vector<T> slots_;
    std::atomic<std::size_t> readIndex_;
    std::atomic<std::size_t> writeIndex_;
};

}

#endif
