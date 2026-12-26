#ifndef FLUXGATE_METRICS_H
#define FLUXGATE_METRICS_H

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <memory>
#include <string>
#include "metrics/Latency.h"
#include "metrics/SessionMemory.h"

namespace fluxgate {

enum class RejectReason {
    ConnectionBudget,
    PendingQueue,
    SocketSetup,
    NoHealthyBackend,
    Connect,
    ResourceExhaustion,
    ResourceBackoff,
    SessionSetup,
    Shutdown,
    BufferBudget,
    GlobalRate,
    SourceRate,
    SourceTable,
    SourceLimit,
    ConnectingLimit,
    QueueTimeout,
    Count
};

enum class SessionResult {
    EndOfStream,
    IoError,
    ConnectError,
    ResourceExhaustion,
    ConnectTimeout,
    IdleTimeout,
    EpollError,
    DrainDeadline,
    WorkerStopping,
    Count,
    Open
};

const char* sessionCloseReason(SessionResult result) noexcept;

//每个 Worker 独占写入一个分片，观测线程读取。分隔相邻分片的写入字段。
struct ForwardingCounters {
    std::atomic<std::uint64_t> clientToBackend{0};
    std::atomic<std::uint64_t> backendToClient{0};
    LatencyHistogram queueWait;
    LatencyHistogram backendSelect;
    LatencyHistogram upstreamConnect;
    LatencyHistogram firstResponse;
    LatencyHistogram firstUpstreamWrite;
    LatencyHistogram forwardToResponse;
    LatencyHistogram loopWork;
    //超时处理整批计量。examined含重新核对后仍然有效的会话，expired只含本批真正关闭的会话。
    LatencyHistogram timeoutWork;
    std::atomic<std::uint64_t> timeoutExamined{0};
    std::atomic<std::uint64_t> timeoutExpired{0};
    //多监听下的事件处理与接入。记录线程实际看到就绪事件之后的用时。
    LatencyHistogram readyIo;
    LatencyHistogram listenerDelay;
    LatencyHistogram listenerWork;
    std::atomic<std::uint64_t> listenerBatches{0};
    std::atomic<std::uint64_t> listenerAttempts{0};
    std::atomic<std::uint64_t> listenerFullBatches{0};
    //与循环采样共用开关，开启后按整批计数，不按采样间隔缩放。
    std::atomic<std::uint64_t> admitted{0};
    std::atomic<std::uint64_t> batchYields{0};
    std::atomic<std::uint64_t> wakeups{0};
    std::atomic<std::uint64_t> wakeSignals{0};
    MemoryCounters memory;
    std::array<char, 64> padding{};
};

/**
 * @brief 保存跨线程共享的轻量运行指标。
 *
 * 指标只使用原子加减，不在 I/O 热路径中引入互斥锁；snapshot() 生成适合日志输出的文本快照。
 */
class Metrics {
public:
    explicit Metrics(std::size_t workers = 1, std::size_t latencySampleInterval = 0);
    bool latencyEnabled() const noexcept { return latencySampleInterval_ != 0; }

    void onAccepted();                          //Acceptor 成功 accept 一个客户端。
    void onDispatchShift();                     //按等待时间改投，且候选Worker已接管本批首条。
    void onOpened(bool connecting);             //Worker 已注册一个代理会话。
    void onConnected();                         //会话从非阻塞建连转入转发。
    void onClosed(SessionResult reason, bool connecting);
    void onRejected(RejectReason reason);       //记录每条拒绝连接的唯一原因。
    bool rejectLimit(RejectReason reason, bool observeOnly);
    void onConnectFailure();                    //业务连接后端失败或超时。
    void onConnectRetry();
    void onConnectRetrySuccess();
    void onAcceptResourceExhaustion();          //accept 未获得 fd，单独统计。
    ForwardingCounters& forwardingCounters(std::size_t worker);

    /** @brief 返回当前全部指标的单行文本。 */
    std::string snapshot() const;
    void writePrometheus(std::ostream& stream) const;

private:
    struct ForwardedBytes {
        std::uint64_t clientToBackend;
        std::uint64_t backendToClient;
    };

    ForwardedBytes forwardedBytes() const noexcept;
    std::uint64_t memoryTotal(MemoryCounters::Counter MemoryCounters::*field) const noexcept;

    std::atomic<std::uint64_t> accepted_;
    std::atomic<std::uint64_t> dispatchShifts_{0};
    std::atomic<std::uint64_t> active_;
    std::atomic<std::uint64_t> connecting_;
    std::array<std::atomic<std::uint64_t>, static_cast<std::size_t>(RejectReason::Count)> rejectedByReason_;
    std::array<std::atomic<std::uint64_t>, static_cast<std::size_t>(RejectReason::Count)> observedByReason_;
    std::array<std::atomic<std::uint64_t>, static_cast<std::size_t>(SessionResult::Count)> closedByReason_;
    std::atomic<std::uint64_t> connectFailures_;
    std::atomic<std::uint64_t> connectRetries_{0};
    std::atomic<std::uint64_t> connectRetrySuccesses_{0};
    std::atomic<std::uint64_t> acceptResourceExhaustion_;
    const std::size_t workerCount_;
    const std::size_t latencySampleInterval_;
    std::unique_ptr<ForwardingCounters[]> forwardingCounters_;
};

}

#endif
