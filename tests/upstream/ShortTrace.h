#ifndef FLUXGATE_TEST_SHORT_TRACE_H
#define FLUXGATE_TEST_SHORT_TRACE_H

#include <cerrno>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <system_error>
#include <time.h>
#include <vector>

namespace fixture {

//短连接计时只供同一内核上的隔离实验。与Python的time.monotonic_ns使用相同的时钟。
class ShortTrace {
public:
    explicit ShortTrace(const char* output) : output_(output) {
        if (output_) {
            records_.reserve(limit);
        }
    }

    bool enabled() const { return output_ != nullptr; }

    static long long now() {
        timespec value{};
        if (::clock_gettime(CLOCK_MONOTONIC, &value) != 0) {
            throw std::system_error(errno, std::generic_category(), "clock_gettime");
        }
        return value.tv_sec * 1000000000LL + value.tv_nsec;
    }

    void record(const std::string& path, unsigned port, long long received) {
        const auto prepared = now();
        const auto pos = path.find('/', 7);
        if (records_.size() >= limit || pos == std::string::npos || !port) {
            throw std::runtime_error("incomplete short request trace");
        }
        const auto shard = part(path.substr(7, pos - 7));
        const auto sequence = part(path.substr(pos + 1));
        records_.push_back({shard, sequence, port, received, prepared});
    }

    void save() const {
        if (!enabled()) {
            return;
        }
        //只在驱动要求进程退出后写一次。禁止覆盖之前的结果，任何写入失败都使本轮无效。
        auto* out = std::fopen(output_, "wx");
        if (!out) {
            throw std::system_error(errno, std::generic_category(), "create trace");
        }
        std::fputs("{\"requests\":[", out);
        const char* comma = "";
        for (const auto& row : records_) {
            std::fprintf(out, "%s[%u,%u,%lld,%lld]", comma, row.shard, row.sequence, row.received, row.prepared);
            comma = ",";
        }
        std::fputs("],\"gc_ns\":[],\"ports\":{", out);
        comma = "";
        for (const auto& row : records_) {
            std::fprintf(out, "%s\"/short/%u/%u\":%u", comma, row.shard, row.sequence, row.port);
            comma = ",";
        }
        std::fputs("}}\n", out);
        const bool failed = std::ferror(out) != 0;
        if (std::fclose(out) != 0 || failed) {
            throw std::runtime_error("failed to save short request trace");
        }
    }

private:
    //隔离负载上限为每秒256条、20秒。所有短请求落到同一服务时也不能丢样本。
    enum : unsigned { limit = 256 * 20 };
    struct Row {
        unsigned shard;
        unsigned sequence;
        unsigned port;
        long long received;
        long long prepared;
    };
    static unsigned part(const std::string& text) {
        if (text.empty() || text.size() > 6 || text.find_first_not_of("0123456789") != std::string::npos) {
            throw std::invalid_argument("expected a numeric request index");
        }
        return static_cast<unsigned>(std::stoul(text));
    }

    const char* output_;
    std::vector<Row> records_;
};

}

#endif
