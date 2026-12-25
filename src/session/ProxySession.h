#ifndef FLUXGATE_PROXYSESSION_H
#define FLUXGATE_PROXYSESSION_H

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include "admission/ClientConnection.h"
#include "admission/ConnectionBudget.h"
#include "backend/BackendPool.h"
#include "base/NonCopyable.h"
#include "base/UniqueFd.h"
#include "metrics/Metrics.h"
#include "session/ByteBuffer.h"

namespace fluxgate {

/**
 * @brief 管理一条“客户端 Socket <-> 后端 Socket”的完整代理会话。
 *
 * ProxySession 不创建线程，只由所属 Worker 的 epoll 线程访问。它负责：
 * 1. 完成非阻塞后端连接；
 * 2. 在两个方向读取、缓存和发送数据；
 * 3. 根据缓冲区容量动态生成 epoll 关注事件，实现背压；
 * 4. 正确处理 TCP 半关闭、连接超时和空闲超时；
 * 5. 在析构时通过 UniqueFd 和 BackendLease 自动释放资源。
 */
class ProxySession : private NonCopyable {
public:
    ProxySession(std::uint64_t id,
                 ClientConnection client,
                 UniqueFd upstreamFd,
                 bool upstreamConnecting,
                 BackendLease backend,
                 std::size_t bufferSize,
                 std::chrono::steady_clock::time_point startedAt = std::chrono::steady_clock::now(),
                 bool retried = false,
                 ConnectionBudget::Permit connectingPermit = {},
                 MemoryCounters* memory = nullptr,
                 std::size_t initialSize = 0,
                 BufferBudget::Reservation buffers = {});
    ~ProxySession();

    std::uint64_t id() const { return id_; }
    int clientFd() const { return client_.fd.get(); }
    int upstreamFd() const { return upstreamFd_.get(); }
    const std::string& clientAddress() const { return client_.address; }
    Backend& backend() { return *backend_; }
    const Backend& backend() const { return *backend_; }
    bool connecting() const { return upstreamConnecting_; }
    bool retried() const { return retried_; }
    int connectError() const { return connectError_; }
    SessionResult replaceConnectingUpstream(UniqueFd fd, bool connecting, BackendLease backend,
                                            LatencyHistogram& latency);

    /**
     * @brief 处理某个 Socket 的一组 epoll 事件。
     * @param fd 触发事件的客户端或后端文件描述符。
     * @param events epoll 返回的事件位集合。
     * @param metrics 用于记录上游建连结果。
     * @param forwarding 所属 Worker 独占写入的双向字节计数。
     * @param connectTimeout 首次建连和备用节点共用的总时限。
     * @return Open 表示继续转发，其他返回值说明回收原因。
     */
    SessionResult handleEvent(int fd, std::uint32_t events, Metrics& metrics, ForwardingCounters& forwarding,
                              std::chrono::milliseconds connectTimeout);

    /** @brief 根据缓冲区和半关闭状态计算客户端 Socket 当前应关注的 epoll 事件。 */
    std::uint32_t clientEvents() const;

    /** @brief 根据连接阶段和缓冲区状态计算后端 Socket 当前应关注的 epoll 事件。 */
    std::uint32_t upstreamEvents() const;

    std::chrono::steady_clock::time_point deadline(std::chrono::milliseconds connectTimeout,
                                                  std::chrono::seconds idleTimeout) const;
    bool connectTimedOut(std::chrono::milliseconds timeout, std::chrono::steady_clock::time_point now) const;

private:
    enum class ReadResult {
        Open, //已读完当前可用数据，或缓冲区已满。
        Eof,
        Error
    };

    SessionResult finishUpstreamConnect(Metrics& metrics, LatencyHistogram& latency,
                                        std::chrono::milliseconds connectTimeout);
    void onConnected(LatencyHistogram& latency, std::chrono::steady_clock::time_point now);
    ReadResult readInto(int fd, ByteBuffer& buffer);
    bool writeFrom(int fd, ByteBuffer& buffer, ForwardingCounters& forwarding);
    bool updateHalfClose(); //在一侧读 EOF 且缓存排空后，关闭另一侧写方向。
    bool completed() const; //双向均已读到 EOF，用户态数据全部交给目标 Socket。
    void touch();           //更新最近一次成功I/O时间。

    std::uint64_t id_;                 //Worker 内唯一会话编号，用于日志和映射索引。
    ClientConnection client_;          //析构时在后端 fd 回收之后归还全局额度。
    ConnectionBudget::Permit connectingPermit_; //异步成功即归还，失败时先关闭上游再归还。
    UniqueFd upstreamFd_;              //选中后端的连接，析构时自动关闭。
    bool upstreamConnecting_;          //后端 connect 是否仍处于 EINPROGRESS 阶段。
    bool sampledForward_ = false;     //已在首次写回前成功向后端写入过数据。
    bool retried_;                     //同一会话至多切换一次后端。
    BackendLease backend_;             //被选中节点的 RAII 活动连接计数令牌。
    BufferBudget::Reservation buffers_; //在两个ByteBuffer之后析构，覆盖所有构造失败路径。
    ByteBuffer clientToUpstream_;      //客户端已读、尚未写入后端的数据。
    ByteBuffer upstreamToClient_;      //后端已读、尚未写回客户端的数据。
    bool clientReadClosed_;            //客户端是否已发送 FIN/EOF。
    bool upstreamReadClosed_;          //后端是否已发送 FIN/EOF。
    bool clientWriteShutdown_;         //是否已对客户端执行 shutdown(SHUT_WR)。
    bool upstreamWriteShutdown_;       //是否已对后端执行 shutdown(SHUT_WR)。
    int connectError_ = 0;             //上游建连阶段的错误码。
    //建连时保存首次尝试起点。连接成功后不再检查建连超时，可复用该字段记录首次转发时刻。
    std::chrono::steady_clock::time_point phaseStartedAt_;
    std::chrono::steady_clock::time_point lastActivity_; //用于清理空闲连接。
};

}
#endif
