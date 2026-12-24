#ifndef FLUXGATE_LATENCY_H
#define FLUXGATE_LATENCY_H

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <random>

namespace fluxgate {

//采样器由一个线程独占。每组随机换一个位置，避免与Acceptor的固定派发批次同频。
class LatencySampler {
public:
    //只在稀疏采样器初始化时读钟，减少进程反复启动时首组总抽中同一位置的偏差。
    explicit LatencySampler(std::size_t interval)
        : LatencySampler(interval, interval > 1
            ? static_cast<unsigned>(std::chrono::steady_clock::now().time_since_epoch().count())
            : 1U) {}

    //显式种子用于复现采样序列。随机数仅供统计抽样使用。
    LatencySampler(std::size_t interval, unsigned seed) : interval_(interval), random_(seed) {}

    bool next() noexcept {
        if (interval_ <= 1) {
            return interval_ == 1;
        }
        if (position_ == 0) {
            selected_ = std::uniform_int_distribution<std::size_t>(0, interval_ - 1)(random_);
        }
        const bool sample = position_ == selected_;
        if (++position_ == interval_) {
            position_ = 0;
        }
        return sample;
    }

private:
    const std::size_t interval_;
    std::minstd_rand random_;
    std::size_t position_ = 0;
    std::size_t selected_ = 0;
};

//每个直方图只有所属Worker写入。管理线程只读，计数不承担发布会话状态的职责。
class LatencyHistogram {
public:
    //微秒级区分选路和排队，另保留短连接验收线与秒级建连区间。最后一个桶无上限。
    static constexpr std::size_t finiteBuckets = 20;
    static const std::array<std::uint64_t, finiteBuckets>& boundsNs() noexcept {
        static constexpr std::array<std::uint64_t, finiteBuckets> limits{{
            500, 1000, 2000, 5000, 10000, 20000, 50000, 100000, 200000, 500000,
            1000000, 2000000, 5000000, 10000000, 20000000, 30000000, 80000000,
            200000000, 1000000000, 3000000000
        }};
        return limits;
    }

    struct Snapshot {
        std::array<std::uint64_t, finiteBuckets + 1> cumulative;
        double sumNs;
    };

    LatencyHistogram() noexcept {
        for (auto& bucket : buckets_) {
            std::atomic_init(&bucket, std::uint64_t{0});
        }
    }

    void observe(std::chrono::nanoseconds duration) noexcept {
        const auto ns = static_cast<std::uint64_t>(duration.count());
        const auto& bounds = boundsNs();
        const auto index = static_cast<std::size_t>(std::lower_bound(bounds.begin(), bounds.end(), ns) - bounds.begin());
        //单写者只更新命中的桶，等于上界时归入当前桶。读取方负责累加。
        auto& bucket = buckets_[index];
        bucket.store(bucket.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
        //并行连接的耗时会叠加，整数纳秒总和可能回绕。单写者保留本次舍入误差。
        const double previous = sumNs_.load(std::memory_order_relaxed);
        const double increment = static_cast<double>(ns) - roundingError_;
        const double total = previous + increment;
        roundingError_ = (total - previous) - increment;
        sumNs_.store(total, std::memory_order_relaxed);
    }

    Snapshot snapshot() const noexcept {
        Snapshot result{};
        std::uint64_t total = 0;
        for (std::size_t i = 0; i < buckets_.size(); ++i) {
            total += buckets_[i].load(std::memory_order_relaxed);
            result.cumulative[i] = total;
        }
        result.sumNs = sumNs_.load(std::memory_order_relaxed);
        return result;
    }

private:
    std::array<std::atomic<std::uint64_t>, finiteBuckets + 1> buckets_;
    std::atomic<double> sumNs_{0.0};
    double roundingError_ = 0.0; //只由所属Worker访问，快照只读原子累计值。
};

}

#endif
