#ifndef FLUXGATE_SESSIONMEMORY_H
#define FLUXGATE_SESSIONMEMORY_H

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace fluxgate {

//每个Worker只有一个写者。管理线程仅读取，计数不承担对象或数据的发布。
struct MemoryCounters {
    using Counter = std::atomic<std::uint64_t>;
    Counter sessionAllocations{0};
    Counter sessionReuses{0};
    Counter cachedSessions{0};
    Counter bufferAllocations{0};
    Counter resizeDenied{0};
    Counter bufferBytes{0};

    static void add(Counter& value, std::uint64_t amount = 1) noexcept {
        value.store(value.load(std::memory_order_relaxed) + amount, std::memory_order_relaxed);
    }

    void allocated(std::size_t capacity, std::size_t previous = 0) noexcept {
        add(bufferAllocations);
        bufferBytes.store(bufferBytes.load(std::memory_order_relaxed) - previous + capacity, std::memory_order_relaxed);
    }

    void released(std::size_t capacity) noexcept {
        bufferBytes.store(bufferBytes.load(std::memory_order_relaxed) - capacity, std::memory_order_relaxed);
    }
};

}

#endif
