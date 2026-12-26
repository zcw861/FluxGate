#ifndef FLUXGATE_WORKER_H
#define FLUXGATE_WORKER_H

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include "admission/AdmissionBackoff.h"
#include "backend/BackendPool.h"
#include "base/NonCopyable.h"
#include "base/UniqueFd.h"
#include "base/WarningBatch.h"
#include "config/Config.h"
#include "metrics/Metrics.h"
#include "session/ProxySession.h"
#include "session/SessionPool.h"
#include "worker/DeadlineHeap.h"
#include "worker/SpscQueue.h"

namespace fluxgate {

class ClientAcceptor;

/**
 * @brief 一个独立的 Worker Reactor。
 *
 * 每个 Worker 拥有一个线程、一个 epoll、一个 eventfd 和自己的全部 ProxySession。
 * 单监听模式由主线程通过SPSC投递，多监听模式由Worker直接接收。会话始终由所属Worker独占。
 */
class Worker : private NonCopyable {
public:
    Worker(std::size_t index, const AppConfig& config, BackendPool& backendPool, Metrics& metrics,
           AdmissionBackoff& backoff, ConnectionBudget& connectingBudget, BufferBudget& bufferBudget,
           UniqueFd listener = UniqueFd(), ClientAcceptor* acceptor = nullptr);
    ~Worker();

    void start(); //启动事件循环线程。
    void drainUntil(std::chrono::steady_clock::time_point deadline); //停止接入，限时处理已接管连接。
    void stop();  //立即停止事件循环并回收连接。
    void join();  //等待线程完整清理队列和活动会话后退出。

    /**
     * @brief 尝试投递客户端连接，入队后由队列接管。
     * @return 成功入队返回 true。失败时调用者仍可投递到其他 Worker。
     */
    bool tryEnqueue(ClientConnection& client);
    bool accepting() const noexcept;
    void wake(); //通知事件循环处理已发布的接入任务或停止状态。
    std::size_t pendingConnections() const noexcept { return queue_.sizeEstimate(); }

private:
    struct RegisteredSession {
        SessionPool::Handle session;
        //缓存内核中已注册的事件掩码，状态不变时无需再次调用 epoll_ctl。
        std::uint32_t clientInterest;
        std::uint32_t upstreamInterest;
        std::uint64_t healthGeneration; //本次上游尝试所属的健康代次，切换后跟随新节点。
        std::size_t timerIndex; //会话在所属线程最小堆中的位置，仅在注册成功后使用。
    };

    using Sessions = std::unordered_map<std::uint64_t, RegisteredSession>;
    using Clock = std::chrono::steady_clock;
    struct UpstreamAttempt {
        UniqueFd fd;
        bool connecting;
        SessionResult result;
        std::uint64_t healthGeneration;
    };

    void run(); //epoll事件循环和退出清理流程。
    Clock::time_point drainDeadline() const;
    bool drainExpired() const;
    bool updateListener(Clock::time_point& waitUntil);
    std::size_t acceptClients(std::size_t limit, LatencySampler& samples);
    std::size_t drainQueue(std::size_t limit); //返回本轮实际接管数，用满限额时立即处理下一轮。
    void createSession(ClientConnection client); //选择后端、发起连接并注册两个Socket。
    UpstreamAttempt openUpstream(Backend& backend, Clock::time_point deadline);
    void finishWarnings(WarningBatch& batch, const char* reason, const char* state);
    void recordBackendFailure(Backend& backend, int error, std::uint64_t generation);
    BackendLease retryBackend(const Backend& failed, Clock::time_point deadline);
    SessionResult retryUpstream(RegisteredSession& entry);
    void updateInterests(RegisteredSession& entry); //根据会话状态修改 epoll 注册。
    void closeSession(Sessions::iterator entry, SessionResult reason);
    std::size_t expireSessions(Clock::time_point now); //安排下一次唤醒，返回实际核对过期限的会话数。
    Clock::time_point sessionDeadline(const ProxySession& session) const;
    void setFdEvents(int fd, int operation, std::uint32_t events, std::uint64_t key);
    void updateFdInterest(int fd, std::uint32_t events, std::uint64_t key, std::uint32_t& installed);

    std::size_t index_;                  //Worker 编号，用于日志定位。
    AppConfig config_;                   //Worker 使用的配置快照，运行期间不修改。
    BackendPool& backendPool_;           //全局后端池，仅新建会话时执行短临界区选择。
    Metrics& metrics_;                   //全局原子指标。
    ForwardingCounters& forwardingCounters_; //本 Worker 独占写入的字节统计。
    AdmissionBackoff& backoff_;          //本地资源耗尽时暂停接入。
    ConnectionBudget& connectingBudget_; //业务建连额度由所有Worker共享，独立于健康检查。
    BufferBudget& bufferBudget_;
    WarningBatch unavailableWarnings_;
    WarningBatch connectWarnings_;
    UniqueFd epollFd_;                   //本 Worker 独占的 epoll 实例。
    UniqueFd wakeFd_;                    //主线程通知新连接或停止事件的 eventfd。
    UniqueFd listener_;                   //只在直接接管模式有效。线程结束前不释放或替换fd。
    ClientAcceptor* acceptor_;            //由主线程持有，生命周期覆盖整个Worker组。
    std::uint32_t listenerInterest_;      //仅本Worker修改，资源退避时临时移除。
    std::atomic<bool> running_;
    std::atomic<bool> draining_;
    Clock::time_point drainDeadline_;   //仅由主线程写一次，随后发布 draining_。
    std::thread thread_;
    SpscQueue<ClientConnection> queue_;
    SessionPool sessionPool_; //必须先构造，保证sessions_中的删除器始终能归还存储。
    Sessions sessions_; //以会话编号索引，事件不依赖可能复用的 fd 数字。
    std::uint64_t nextSessionId_;        //仅由 Worker 线程访问，无需原子变量。
    DeadlineHeap<RegisteredSession, &RegisteredSession::timerIndex> deadlines_;
};

}

#endif
