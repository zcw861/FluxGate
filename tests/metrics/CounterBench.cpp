//只测指标更新，不建立网络连接。各线程准备完成后统一开始，计时内不做输出或全局汇总。
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <sched.h>
#include <stdexcept>
#include <string>
#include <system_error>
#include <time.h>
#include <vector>
#include "metrics/Metrics.h"

namespace {
using Clock = std::chrono::steady_clock;
using Value = std::atomic<std::uint64_t>;
using fluxgate::Metrics;
constexpr std::size_t maxWorkers = 12;
constexpr std::size_t operations = 150000;
constexpr std::size_t updates = operations * 6;
enum Mode { Shared, PerWorker, Adjacent, Padded, SingleWriter, ModeCount };
const char* const names[] = {"shared", "per_worker", "adjacent", "padded", "single_writer"};

//只在栈上准备对照数组，不依赖C++11的动态分配支持额外对齐。
struct alignas(64) Separated {
    Value count{0};
};

struct Sample {
    Clock::time_point end;
    std::int64_t cpu;
};

std::int64_t cpuTime() {
    timespec value{};
    if (::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &value) != 0) {
        throw std::system_error(errno, std::generic_category(), "clock_gettime");
    }
    return static_cast<std::int64_t>(value.tv_sec) * 1000000000 + value.tv_nsec;
}

void exercise(Mode mode, Metrics& metrics, Value& counter) {
    if (mode == Shared || mode == PerWorker) {
        //一次生命周期按当前网关的实现涉及6次原子加减，正常关闭时已经完成建连。
        for (std::size_t n = 0; n < operations; ++n) {
            metrics.onAccepted();
            metrics.onOpened(true);
            metrics.onConnected();
            metrics.onClosed(fluxgate::SessionResult::EndOfStream, false);
        }
    } else if (mode == SingleWriter) {
        //只有这个线程写自己的值，才可以使用项目中的单写者累加方式。
        for (std::size_t n = 0; n < updates; ++n) {
            fluxgate::MemoryCounters::add(counter);
        }
    } else {
        for (std::size_t n = 0; n < updates; ++n) {
            counter.fetch_add(1, std::memory_order_relaxed);
        }
    }
}

void check(const Metrics& metrics, std::size_t expected) {
    const auto text = " " + metrics.snapshot() + " ";
    const auto total = std::to_string(expected);
    if (text.find(" accepted=" + total + " ") == std::string::npos ||
        text.find(" closed_end_of_stream=" + total + " ") == std::string::npos ||
        text.find(" active=0 ") == std::string::npos || text.find(" connecting=0 ") == std::string::npos) {
        throw std::runtime_error("incomplete lifecycle counters");
    }
}

void measure(const std::vector<unsigned>& cpus, std::size_t workers, Mode mode, unsigned round) {
    Metrics shared(workers);
    //每个Metrics只被一个线程更新。用指针数组避免移动内部原子成员。
    std::vector<std::unique_ptr<Metrics>> local;
    local.reserve(workers);
    alignas(64) Value adjacent[maxWorkers];
    Separated padded[maxWorkers];
    for (std::size_t i = 0; i < workers; ++i) {
        local.emplace_back(new Metrics(1));
        adjacent[i].store(0, std::memory_order_relaxed);
    }

    std::promise<int> ready[maxWorkers];
    std::vector<std::future<Sample>> jobs;
    jobs.reserve(workers); //启动后避免扩容失败时临时future等待尚未打开的开始信号。
    //start在jobs之前析构。若线程创建或绑定失败，等待中的get会收到异常并退出。
    std::promise<void> start;
    const auto gate = start.get_future().share();
    for (std::size_t i = 0; i < workers; ++i) {
        jobs.emplace_back(std::async(std::launch::async, [&, i, gate] {
            cpu_set_t mask;
            CPU_ZERO(&mask);
            CPU_SET(cpus[i], &mask);
            const int error = ::sched_setaffinity(0, sizeof(mask), &mask) == 0 ? 0 : errno;
            ready[i].set_value(error);
            auto& metrics = mode == Shared ? shared : *local[i];
            auto& counter = mode == Adjacent ? adjacent[i] : padded[i].count;
            gate.get();
            const auto before = cpuTime();
            exercise(mode, metrics, counter);
            return Sample{Clock::now(), cpuTime() - before};
        }));
    }
    for (std::size_t i = 0; i < workers; ++i) {
        const int error = ready[i].get_future().get();
        if (error) {
            throw std::system_error(error, std::generic_category(), "sched_setaffinity");
        }
    }
    const auto begin = Clock::now();
    start.set_value();
    auto end = begin;
    std::int64_t cpu = 0;
    for (auto& job : jobs) {
        const auto sample = job.get();
        end = std::max(end, sample.end);
        cpu += sample.cpu;
    }
    if (mode == Shared) {
        check(shared, operations * workers);
    } else {
        for (std::size_t i = 0; i < workers; ++i) {
            if (mode == PerWorker) {
                check(*local[i], operations);
            } else if ((mode == Adjacent ? adjacent[i] : padded[i].count).load(std::memory_order_relaxed) != updates) {
                throw std::runtime_error("incomplete local counter");
            }
        }
    }
    const auto wall = std::chrono::duration_cast<std::chrono::nanoseconds>(end - begin).count();
    std::cout << round << ',' << workers << ',' << names[mode] << ',' << operations * workers
              << ',' << wall << ',' << cpu << std::endl;
}

std::vector<unsigned> cpuList(int argc, char** argv) {
    if (argc < 2 || argc > static_cast<int>(maxWorkers) + 1) {
        throw std::invalid_argument("expected 1 to 12 distinct available CPU numbers in placement order");
    }
    cpu_set_t allowed;
    if (::sched_getaffinity(0, sizeof(allowed), &allowed) != 0) {
        throw std::system_error(errno, std::generic_category(), "sched_getaffinity");
    }
    std::vector<unsigned> cpus;
    for (int i = 1; i < argc; ++i) {
        const std::string value(argv[i]);
        if (value.empty() || value.find_first_not_of("0123456789") != std::string::npos) {
            throw std::invalid_argument("invalid CPU number");
        }
        const auto cpu = std::stoul(value);
        if (cpu >= CPU_SETSIZE || !CPU_ISSET(cpu, &allowed)) {
            throw std::invalid_argument("duplicate or unavailable CPU");
        }
        CPU_CLR(cpu, &allowed);
        cpus.push_back(static_cast<unsigned>(cpu));
    }
    return cpus;
}
}

int main(int argc, char** argv) {
    try {
        const auto cpus = cpuList(argc, argv);
        std::vector<std::size_t> counts{1, 2, 4, 6, 8, 12};
        counts.erase(std::upper_bound(counts.begin(), counts.end(), cpus.size()), counts.end());
        std::cout << "round,workers,mode,operations,wall_ns,cpu_ns\n";
        //轮换线程档位和模式的测试顺序。每档使用CPU列表的前N个，便于控制同核与跨核。
        for (unsigned turn = 0; turn < 6; ++turn) {
            for (const auto workers : counts) {
                for (unsigned i = 0; i < ModeCount; ++i) {
                    measure(cpus, workers, static_cast<Mode>((turn + i) % ModeCount), turn + 1);
                }
            }
            std::rotate(counts.begin(), counts.begin() + 1, counts.end());
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
