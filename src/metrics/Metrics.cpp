//Metrics.cpp：实现无锁原子计数和日志文本快照。
#include "metrics/Metrics.h"

#include <iomanip>
#include <sstream>
#include <stdexcept>

namespace fluxgate {
namespace {

constexpr const char* rejectReasons[] = {
    "budget", "pending_queue", "socket_setup", "no_healthy_backend", "connect",
    "resource_exhaustion", "resource_backoff", "session_setup", "shutdown", "buffer_budget", "global_rate",
    "source_rate", "source_table",
    "source_limit",
    "connecting_limit",
    "queue_timeout"
};
constexpr const char* closeReasons[] = {
    "end_of_stream", "io_error", "connect_error", "resource_exhaustion", "connect_timeout",
    "idle_timeout", "epoll_error", "drain_deadline", "worker_stopping"
};
static_assert(sizeof(rejectReasons) / sizeof(rejectReasons[0]) == static_cast<std::size_t>(RejectReason::Count),
              "every rejection reason must have a name");
static_assert(sizeof(closeReasons) / sizeof(closeReasons[0]) == static_cast<std::size_t>(SessionResult::Count),
              "every close reason must have a name");

//仅管理线程格式化秒数。+Inf和_count使用同一快照的最后一个累计值，避免并发抓取时两者不一致。
void writeHistogram(std::ostream& stream, const char* name, const LatencyHistogram::Snapshot& snapshot,
                    const std::string& label = {}) {
    const auto& bounds = LatencyHistogram::boundsNs();
    const auto prefix = label.empty() ? "{" : "{" + label + ",";
    const auto suffix = label.empty() ? "" : "{" + label + "}";
    for (std::size_t i = 0; i < bounds.size(); ++i) {
        stream << name << "_bucket" << prefix << "le=\"" << static_cast<double>(bounds[i]) / 1e9
               << "\"} " << snapshot.cumulative[i] << '\n';
    }
    stream << name << "_bucket" << prefix << "le=\"+Inf\"} " << snapshot.cumulative.back() << '\n'
           << name << "_sum" << suffix << ' ' << static_cast<double>(snapshot.sumNs) / 1e9 << '\n'
           << name << "_count" << suffix << ' ' << snapshot.cumulative.back() << '\n';
}

}

const char* sessionCloseReason(SessionResult result) noexcept {
    return closeReasons[static_cast<std::size_t>(result)];
}

Metrics::Metrics(std::size_t workers, std::size_t latencySampleInterval)
    : accepted_(0),
      active_(0),
      connecting_(0),
      connectFailures_(0),
      acceptResourceExhaustion_(0),
      workerCount_(workers),
      latencySampleInterval_(latencySampleInterval),
      forwardingCounters_(new ForwardingCounters[workers]) {
    for (auto& counter : rejectedByReason_) {
        std::atomic_init(&counter, std::uint64_t{0});
    }
    for (auto& counter : observedByReason_) {
        std::atomic_init(&counter, std::uint64_t{0});
    }
    for (auto& counter : closedByReason_) {
        std::atomic_init(&counter, std::uint64_t{0});
    }
}

//指标只计数，连接的生命周期由 Worker 和 SPSC 队列同步。
void Metrics::onAccepted() { accepted_.fetch_add(1, std::memory_order_relaxed); }
void Metrics::onOpened(bool connecting) {
    active_.fetch_add(1, std::memory_order_relaxed);
    if (connecting) {
        connecting_.fetch_add(1, std::memory_order_relaxed);
    }
}
void Metrics::onDispatchShift() {
    //唯一Acceptor写入，管理线程读取。
    dispatchShifts_.store(dispatchShifts_.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
}

void Metrics::onConnected() {
    connecting_.fetch_sub(1, std::memory_order_relaxed);
}
void Metrics::onClosed(SessionResult reason, bool connecting) {
    //还在建连的会话关闭时，要同时清理建连和活动两个计数。
    if (connecting) {
        onConnected();
    }
    active_.fetch_sub(1, std::memory_order_relaxed);
    closedByReason_[static_cast<std::size_t>(reason)].fetch_add(1, std::memory_order_relaxed);
}
void Metrics::onRejected(RejectReason reason) {
    rejectedByReason_[static_cast<std::size_t>(reason)].fetch_add(1, std::memory_order_relaxed);
}
//观察模式下可以命中多项策略，但不增加实际拒绝总数。
bool Metrics::rejectLimit(RejectReason reason, bool observeOnly) {
    if (observeOnly) {
        observedByReason_[static_cast<std::size_t>(reason)].fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    onRejected(reason);
    return true;
}

void Metrics::onConnectFailure() { connectFailures_.fetch_add(1, std::memory_order_relaxed); }
void Metrics::onConnectRetry() { connectRetries_.fetch_add(1, std::memory_order_relaxed); }
void Metrics::onConnectRetrySuccess() { connectRetrySuccesses_.fetch_add(1, std::memory_order_relaxed); }
void Metrics::onAcceptResourceExhaustion() { acceptResourceExhaustion_.fetch_add(1, std::memory_order_relaxed); }
ForwardingCounters& Metrics::forwardingCounters(std::size_t worker) {
    if (worker >= workerCount_) {
        throw std::out_of_range("missing forwarding counters for worker");
    }
    return forwardingCounters_[worker];
}

Metrics::ForwardedBytes Metrics::forwardedBytes() const noexcept {
    ForwardedBytes total{0, 0};
    for (std::size_t index = 0; index < workerCount_; ++index) {
        const auto& counters = forwardingCounters_[index];
        total.clientToBackend += counters.clientToBackend.load(std::memory_order_relaxed);
        total.backendToClient += counters.backendToClient.load(std::memory_order_relaxed);
    }
    return total;
}

//读取各原子计数生成近似一致的观测快照，不阻塞业务线程。
std::string Metrics::snapshot() const {
    const auto forwarded = forwardedBytes();
    std::array<std::uint64_t, static_cast<std::size_t>(RejectReason::Count)> reasons;
    std::uint64_t rejected = 0;
    for (std::size_t index = 0; index < reasons.size(); ++index) {
        reasons[index] = rejectedByReason_[index].load(std::memory_order_relaxed);
        rejected += reasons[index];
    }
    std::ostringstream stream;
    stream << "accepted=" << accepted_.load(std::memory_order_relaxed)
           << " active=" << active_.load(std::memory_order_relaxed)
           << " rejected=" << rejected
           << " connect_failures=" << connectFailures_.load(std::memory_order_relaxed)
           << " connect_retries=" << connectRetries_.load(std::memory_order_relaxed)
           << " connect_retry_successes=" << connectRetrySuccesses_.load(std::memory_order_relaxed)
           << " accept_resource_exhaustion=" << acceptResourceExhaustion_.load(std::memory_order_relaxed)
           << " c2b_bytes=" << forwarded.clientToBackend
           << " b2c_bytes=" << forwarded.backendToClient
           << " connecting=" << connecting_.load(std::memory_order_relaxed);
    for (std::size_t index = 0; index < reasons.size(); ++index) {
        stream << " rejected_" << rejectReasons[index] << '=' << reasons[index];
    }
    for (std::size_t index = 0; index < closedByReason_.size(); ++index) {
        stream << " closed_" << closeReasons[index] << '=' << closedByReason_[index].load(std::memory_order_relaxed);
    }
    for (std::size_t i = static_cast<std::size_t>(RejectReason::GlobalRate); i < observedByReason_.size(); ++i) {
        stream << " observed_" << rejectReasons[i] << '=' << observedByReason_[i].load(std::memory_order_relaxed);
    }
    return stream.str();
}

std::uint64_t Metrics::memoryTotal(MemoryCounters::Counter MemoryCounters::*field) const noexcept {
    std::uint64_t total = 0;
    for (std::size_t i = 0; i < workerCount_; ++i) {
        total += (forwardingCounters_[i].memory.*field).load(std::memory_order_relaxed);
    }
    return total;
}

void Metrics::writePrometheus(std::ostream& stream) const {
    const auto forwarded = forwardedBytes();
    const auto connecting = connecting_.load(std::memory_order_relaxed);
    const auto active = active_.load(std::memory_order_relaxed);
    const auto forwarding = active > connecting ? active - connecting : 0;
    stream << "# TYPE fluxgate_connections_accepted_total counter\n"
           << "fluxgate_connections_accepted_total " << accepted_.load(std::memory_order_relaxed) << '\n'
           << "# TYPE fluxgate_upstream_connect_failures_total counter\n"
           << "fluxgate_upstream_connect_failures_total " << connectFailures_.load(std::memory_order_relaxed) << '\n'
           << "# TYPE fluxgate_upstream_connect_retries_total counter\n"
           << "fluxgate_upstream_connect_retries_total " << connectRetries_.load(std::memory_order_relaxed) << '\n'
           << "# TYPE fluxgate_upstream_connect_retry_successes_total counter\n"
           << "fluxgate_upstream_connect_retry_successes_total " << connectRetrySuccesses_.load(std::memory_order_relaxed)
           << '\n'
           << "# TYPE fluxgate_accept_resource_exhaustion_total counter\n"
           << "fluxgate_accept_resource_exhaustion_total " << acceptResourceExhaustion_.load(std::memory_order_relaxed)
           << '\n'
           << "# TYPE fluxgate_session_allocations_total counter\n"
           << "fluxgate_session_allocations_total " << memoryTotal(&MemoryCounters::sessionAllocations) << '\n'
           << "# TYPE fluxgate_session_reuses_total counter\n"
           << "fluxgate_session_reuses_total " << memoryTotal(&MemoryCounters::sessionReuses) << '\n'
           << "# TYPE fluxgate_session_cached gauge\n"
           << "fluxgate_session_cached " << memoryTotal(&MemoryCounters::cachedSessions) << '\n'
           << "# TYPE fluxgate_buffer_allocations_total counter\n"
           << "fluxgate_buffer_allocations_total " << memoryTotal(&MemoryCounters::bufferAllocations) << '\n'
           << "# TYPE fluxgate_buffer_resize_denied_total counter\n"
           << "fluxgate_buffer_resize_denied_total " << memoryTotal(&MemoryCounters::resizeDenied) << '\n'
           << "# TYPE fluxgate_buffer_bytes gauge\n"
           << "fluxgate_buffer_bytes " << memoryTotal(&MemoryCounters::bufferBytes) << '\n'
           << "# TYPE fluxgate_sessions gauge\n"
           << "fluxgate_sessions{state=\"connecting\"} " << connecting << '\n'
           << "fluxgate_sessions{state=\"forwarding\"} " << forwarding << '\n'
           << "# TYPE fluxgate_forwarded_bytes_total counter\n"
           << "fluxgate_forwarded_bytes_total{direction=\"client_to_backend\"} "
           << forwarded.clientToBackend << '\n'
           << "fluxgate_forwarded_bytes_total{direction=\"backend_to_client\"} "
           << forwarded.backendToClient << '\n'
           << "# TYPE fluxgate_connections_rejected_total counter\n";
    for (std::size_t index = 0; index < rejectedByReason_.size(); ++index) {
        stream << "fluxgate_connections_rejected_total{reason=\"" << rejectReasons[index] << "\"} "
               << rejectedByReason_[index].load(std::memory_order_relaxed) << '\n';
    }
    stream << "# TYPE fluxgate_admission_observed_total counter\n";
    for (std::size_t i = static_cast<std::size_t>(RejectReason::GlobalRate); i < observedByReason_.size(); ++i) {
        stream << "fluxgate_admission_observed_total{reason=\"" << rejectReasons[i] << "\"} "
               << observedByReason_[i].load(std::memory_order_relaxed) << '\n';
    }
    stream << "# TYPE fluxgate_session_closures_total counter\n";
    for (std::size_t index = 0; index < closedByReason_.size(); ++index) {
        stream << "fluxgate_session_closures_total{reason=\"" << closeReasons[index] << "\"} "
               << closedByReason_[index].load(std::memory_order_relaxed) << '\n';
    }
    if (!latencyEnabled()) {
        return;
    }

    stream << "# TYPE fluxgate_dispatch_shifts_total counter\n"
           << "fluxgate_dispatch_shifts_total " << dispatchShifts_.load(std::memory_order_relaxed) << '\n';
    const auto workerCounter = [&](const char* name, std::atomic<std::uint64_t> ForwardingCounters::*member) {
        stream << "# TYPE " << name << " counter\n";
        for (std::size_t i = 0; i < workerCount_; ++i) {
            stream << name << "{worker=\"" << i << "\"} "
                   << (forwardingCounters_[i].*member).load(std::memory_order_relaxed) << '\n';
        }
    };
    workerCounter("fluxgate_worker_admitted_total", &ForwardingCounters::admitted);
    workerCounter("fluxgate_worker_listener_batches_total", &ForwardingCounters::listenerBatches);
    workerCounter("fluxgate_worker_listener_attempts_total", &ForwardingCounters::listenerAttempts);
    workerCounter("fluxgate_worker_listener_full_batches_total", &ForwardingCounters::listenerFullBatches);
    workerCounter("fluxgate_worker_batch_yields_total", &ForwardingCounters::batchYields);
    workerCounter("fluxgate_worker_wakeups_total", &ForwardingCounters::wakeups);
    workerCounter("fluxgate_worker_wake_signals_total", &ForwardingCounters::wakeSignals);
    workerCounter("fluxgate_worker_timeout_examined_total", &ForwardingCounters::timeoutExamined);
    workerCounter("fluxgate_worker_timeout_expired_total", &ForwardingCounters::timeoutExpired);

    //连接阶段按进程合并，避免为每个后端或来源地址生成时间序列。
    const auto precision = stream.precision();
    stream << std::setprecision(15)
           << "# TYPE fluxgate_latency_sample_interval gauge\n"
           << "fluxgate_latency_sample_interval " << latencySampleInterval_ << '\n';
    const auto writeStage = [&](const char* name, LatencyHistogram ForwardingCounters::*member) {
        LatencyHistogram::Snapshot total{};
        for (std::size_t i = 0; i < workerCount_; ++i) {
            const auto sample = (forwardingCounters_[i].*member).snapshot();
            total.sumNs += sample.sumNs;
            for (std::size_t bucket = 0; bucket < total.cumulative.size(); ++bucket) {
                total.cumulative[bucket] += sample.cumulative[bucket];
            }
        }
        stream << "# TYPE " << name << " histogram\n";
        writeHistogram(stream, name, total);
    };
    writeStage("fluxgate_queue_wait_seconds", &ForwardingCounters::queueWait);
    writeStage("fluxgate_backend_select_seconds", &ForwardingCounters::backendSelect);
    writeStage("fluxgate_upstream_connect_seconds", &ForwardingCounters::upstreamConnect);
    writeStage("fluxgate_first_response_seconds", &ForwardingCounters::firstResponse);
    writeStage("fluxgate_first_upstream_write_seconds", &ForwardingCounters::firstUpstreamWrite);
    writeStage("fluxgate_forward_to_response_seconds", &ForwardingCounters::forwardToResponse);
    writeStage("fluxgate_ready_io_seconds", &ForwardingCounters::readyIo);
    writeStage("fluxgate_listener_delay_seconds", &ForwardingCounters::listenerDelay);
    writeStage("fluxgate_listener_work_seconds", &ForwardingCounters::listenerWork);
    const auto writeWorkerStage = [&](const char* name, LatencyHistogram ForwardingCounters::*member) {
        stream << "# TYPE " << name << " histogram\n";
        for (std::size_t i = 0; i < workerCount_; ++i) {
            writeHistogram(stream, name, (forwardingCounters_[i].*member).snapshot(),
                           "worker=\"" + std::to_string(i) + "\"");
        }
    };
    writeWorkerStage("fluxgate_worker_loop_seconds", &ForwardingCounters::loopWork);
    writeWorkerStage("fluxgate_worker_timeout_seconds", &ForwardingCounters::timeoutWork);
    stream.precision(precision);
}

}
