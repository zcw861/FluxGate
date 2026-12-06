#ifndef FLUXGATE_METRICS_H
#define FLUXGATE_METRICS_H

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <string>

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

/**
 * @brief 保存跨线程共享的轻量运行指标。
 *
 * 指标只使用原子加减，不在 I/O 热路径中引入互斥锁；snapshot() 生成适合日志输出的文本快照。
 */
class Metrics {
public:
    Metrics();

    void onAccepted();                          //Acceptor 成功 accept 一个客户端。
    void onOpened(bool connecting);             //Worker 已注册一个代理会话。
    void onConnected();                         //会话从非阻塞建连转入转发。
    void onClosed(SessionResult reason, bool connecting);
    void onRejected(RejectReason reason);       //记录每条拒绝连接的唯一原因。
    void onConnectFailure();                    //业务连接后端失败或超时。
    void onAcceptResourceExhaustion();          //accept 未获得 fd，单独统计。
    void addClientToBackend(std::size_t bytes); //累计成功写入后端 socket 的字节。
    void addBackendToClient(std::size_t bytes); //累计成功写入客户端 socket 的字节。

    /** @brief 返回当前全部指标的单行文本。 */
    std::string snapshot() const;
    void writePrometheus(std::ostream& stream) const;

private:
    std::atomic<std::uint64_t> accepted_;
    std::atomic<std::uint64_t> active_;
    std::atomic<std::uint64_t> connecting_;
    std::array<std::atomic<std::uint64_t>, static_cast<std::size_t>(RejectReason::Count)> rejectedByReason_;
    std::array<std::atomic<std::uint64_t>, static_cast<std::size_t>(SessionResult::Count)> closedByReason_;
    std::atomic<std::uint64_t> connectFailures_;
    std::atomic<std::uint64_t> acceptResourceExhaustion_;
    std::atomic<std::uint64_t> clientToBackendBytes_;
    std::atomic<std::uint64_t> backendToClientBytes_;
};

}

#endif
