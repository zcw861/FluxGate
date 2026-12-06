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
#include "fluxgate/BackendPool.h"
#include "fluxgate/Config.h"
#include "fluxgate/Metrics.h"
#include "fluxgate/NonCopyable.h"
#include "fluxgate/ProxySession.h"
#include "fluxgate/SpscQueue.h"
#include "fluxgate/UniqueFd.h"

namespace fluxgate {

/**
 * @brief 一个独立的 Worker Reactor。
 *
 * 每个 Worker 拥有一个线程、一个 epoll、一个 eventfd 和自己的全部 ProxySession。
 * 主线程通过 SPSC 队列投递新连接，再写 eventfd 唤醒 Worker。会话状态由所属 Worker
 * 独占。主线程负责 start、enqueue、drainUntil、stop 和 join。
 */
class Worker : private NonCopyable {
public:
    Worker(std::size_t index, const AppConfig& config, BackendPool& backendPool, Metrics& metrics);
    ~Worker();

    void start(); //启动事件循环线程。
    void drainUntil(std::chrono::steady_clock::time_point deadline); //停止接入，限时处理已接管连接。
    void stop();  //立即停止事件循环并回收连接。
    void join();  //等待线程完整清理队列和活动会话后退出。

    /**
     * @brief 接管客户端连接。队列满、排空或停止时关闭连接。
     * @return 是否成功入队。
     */
    bool enqueue(UniqueFd clientFd, std::string address);

    /** @brief 返回当前活动会话数，供 Acceptor 选择负载较低的 Worker。 */
    std::size_t activeSessions() const { return activeSessions_.load(std::memory_order_relaxed); }

private:
    struct AcceptedClient {
        UniqueFd fd;
        std::string address;
    };

    struct RegisteredSession {
        std::unique_ptr<ProxySession> session;
        std::uint32_t clientInterest;
        std::uint32_t upstreamInterest;
    };

    using Sessions = std::unordered_map<std::uint64_t, RegisteredSession>;
    using Clock = std::chrono::steady_clock;

    void wake(); //通过 eventfd 通知事件循环。
    void run(); //epoll事件循环和退出清理流程。
    Clock::time_point drainDeadline() const;
    bool drainExpired() const;
    bool drainQueue(); //处理一批接入任务，达到批次上限时请求立即处理下一轮。
    void createSession(AcceptedClient client); //选择后端、发起连接并注册两个Socket。
    void updateInterests(RegisteredSession& entry); //根据会话状态修改 epoll 注册。
    void closeSession(std::uint64_t id, const char* reason);
    void expireSessions(Clock::time_point now); //检查到期会话并安排下一次唤醒。
    Clock::time_point sessionDeadline(const ProxySession& session) const;
    void setFdEvents(int fd, int operation, std::uint32_t events, std::uint64_t key);
    void updateFdInterest(int fd, std::uint32_t events, std::uint64_t key, std::uint32_t& installed);
    void removeSessionInterests(const RegisteredSession& entry);

    std::size_t index_;                  //Worker 编号，用于日志定位。
    AppConfig config_;                   //Worker 使用的配置快照，运行期间不修改。
    BackendPool& backendPool_;           //全局后端池，仅新建会话时执行短临界区选择。
    Metrics& metrics_;                   //全局原子指标。
    UniqueFd epollFd_;                   //本 Worker 独占的 epoll 实例。
    UniqueFd wakeFd_;                    //主线程通知新连接或停止事件的 eventfd。
    std::atomic<bool> running_;
    std::atomic<bool> draining_;
    Clock::time_point drainDeadline_;   //仅由主线程写一次，随后发布 draining_。
    std::thread thread_;
    SpscQueue<AcceptedClient> queue_;
    Sessions sessions_; //以会话编号索引，事件不依赖可能复用的 fd 数字。
    std::atomic<std::size_t> activeSessions_;
    std::uint64_t nextSessionId_;        //仅由 Worker 线程访问，无需原子变量。
    Clock::time_point nextSessionDeadline_;
};

}

#endif
