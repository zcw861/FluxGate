//Worker.cpp：实现独立epoll Reactor、跨线程连接投递和会话生命周期管理。
#include "fluxgate/Worker.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#include <utility>
#include "fluxgate/Logger.h"
#include "fluxgate/Net.h"

namespace fluxgate {
namespace {

//为epoll/eventfd 系统调用附加errno描述。
std::runtime_error epollError(const std::string& action) {
    return std::runtime_error(action + ": " + std::strerror(errno));
}

}

//每个Worker 创建独立epoll和eventfd，避免多个线程并发操作同一个事件循环。
Worker::Worker(std::size_t index, const AppConfig& config, BackendPool& backendPool, Metrics& metrics)
    : index_(index),
      config_(config),
      backendPool_(backendPool),
      metrics_(metrics),
      epollFd_(::epoll_create1(EPOLL_CLOEXEC)),
      wakeFd_(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)),
      running_(false),
      draining_(false),
      drainDeadline_(Clock::time_point::max()),
      queue_(static_cast<std::size_t>(config.backlog) * 4U),
      activeSessions_(0),
      nextSessionId_(1),
      nextSessionDeadline_(Clock::time_point::max()) {
    if (!epollFd_.valid()) {
        throw epollError("epoll_create1 failed");
    }
    if (!wakeFd_.valid()) {
        throw epollError("eventfd failed");
    }
    setFdEvents(wakeFd_.get(), EPOLL_CTL_ADD, EPOLLIN, 0);
}

Worker::~Worker() {
    stop();
    join();
}

void Worker::start() {
    if (thread_.joinable()) {
        return;
    }
    draining_.store(false, std::memory_order_relaxed);
    running_.store(true);
    try {
        thread_ = std::thread(&Worker::run, this);
    } catch (...) {
        running_.store(false);
        throw;
    }
}

void Worker::drainUntil(Clock::time_point deadline) {
    if (!running_.load() || draining_.load(std::memory_order_relaxed)) {
        return;
    }
    //主线程先结束入队，再向 Worker 发布截止时间和此前的接入任务。
    drainDeadline_ = deadline;
    draining_.store(true, std::memory_order_release);
    wake();
}

void Worker::stop() {
    if (running_.exchange(false)) {
        wake();
    }
}

void Worker::join() {
    if (thread_.joinable()) {
        thread_.join();
    }
    //事件循环退出后由主线程回收剩余入队连接。
    AcceptedClient client;
    std::size_t discarded = 0;
    while (queue_.tryPop(client)) {
        client.fd.reset();
        metrics_.onRejected();
        ++discarded;
    }
    if (discarded > 0) {
        FG_LOG_INFO("worker=%zu shutdown discarded_pending=%zu", index_, discarded);
    }
}

void Worker::wake() {
    if (!notifyEventFd(wakeFd_.get())) {
        FG_LOG_ERROR("worker=%zu eventfd write failed: %s", index_, std::strerror(errno));
    }
}

//成功发布后队列持有 fd，唤醒结果独立于所有权转移。
bool Worker::enqueue(UniqueFd clientFd, std::string address) {
    if (!running_.load() || draining_.load(std::memory_order_relaxed)) {
        return false;
    }
    AcceptedClient client = { std::move(clientFd), std::move(address) };
    if (!queue_.tryPush(std::move(client))) {
        return false;
    }
    wake();
    return true;
}

Worker::Clock::time_point Worker::drainDeadline() const {
    return draining_.load(std::memory_order_acquire) ? drainDeadline_ : Clock::time_point::max();
}

bool Worker::drainExpired() const {
    const auto deadline = drainDeadline();
    return deadline != Clock::time_point::max() && Clock::now() >= deadline;
}

//Worker 在 I/O 就绪或最近截止时间到达时继续执行。
void Worker::run() {
    FG_LOG_INFO("worker=%zu started", index_);
    std::vector<epoll_event> events(config_.maxEvents);
    nextSessionDeadline_ = Clock::time_point::max();
    bool moreAdmissions = false;
    bool deadlineReached = false;

    while (running_.load()) {
        const auto deadline = drainDeadline();
        if (deadline != Clock::time_point::max() && sessions_.empty() && queue_.empty()) {
            break;
        }
        const int count = ::epoll_wait(epollFd_.get(), events.data(), static_cast<int>(events.size()),
                                       moreAdmissions ? 0 : pollTimeoutUntil(std::min(nextSessionDeadline_, deadline), 1000));
        if (count < 0) {
            if (errno == EINTR) {
                continue;
            }
            FG_LOG_ERROR("worker=%zu epoll_wait failed: %s", index_, std::strerror(errno));
            break;
        }

        const auto now = Clock::now();
        deadlineReached = now >= drainDeadline();
        if (deadlineReached || !running_.load()) {
            break;
        }
        if (now >= nextSessionDeadline_) {
            expireSessions(now);
        }

        for (int i = 0; i < count; ++i) {
            if (drainExpired()) {
                break;
            }
            const epoll_event& event = events[static_cast<std::size_t>(i)];
            const std::uint64_t key = event.data.u64;
            if (key == 0) {
                std::uint64_t value = 0;
                while (::read(wakeFd_.get(), &value, sizeof(value)) < 0 && errno == EINTR) {}
                continue;
            }

            const auto found = sessions_.find(key >> 1U);
            if (found == sessions_.end() || found->second.session->closing()) {
                continue;
            }

            auto& entry = found->second;
            auto& session = *entry.session;
            const bool upstream = (key & 1U) != 0U;
            const auto installed = upstream ? entry.upstreamInterest : entry.clientInterest;
            if (installed == 0U) {
                continue;
            }
            const int fd = upstream ? session.upstreamFd() : session.clientFd();
            if (!session.handleEvent(fd, event.events, metrics_)) {
                session.markClosing();
            } else {
                try {
                    updateInterests(entry);
                } catch (const std::exception& error) {
                    FG_LOG_WARN("worker=%zu session=%llu epoll update failed: %s",
                                index_, static_cast<unsigned long long>(session.id()), error.what());
                    session.markClosing();
                }
            }
        }

        //先收集closing会话，再统一删除，避免同一epoll批次中的另一个fd事件访问已释放对象。
        std::vector<std::uint64_t> closing;
        for (const auto& entry : sessions_) {
            if (entry.second.session->closing()) {
                closing.push_back(entry.first);
            }
        }
        for (std::size_t i = 0; i < closing.size(); ++i) {
            closeSession(closing[i], "connection completed or failed");
        }

        moreAdmissions = drainQueue();
    }

    running_.store(false);

    if (deadlineReached) {
        FG_LOG_INFO("worker=%zu drain deadline reached forced_sessions=%zu", index_, sessions_.size());
    }
    while (!sessions_.empty()) {
        closeSession(sessions_.begin()->first, deadlineReached ? "drain deadline" : "worker stopping");
    }
    FG_LOG_INFO("worker=%zu stopped", index_);
}

//每次最多处理 maxEvents 条接入任务，让已建立会话也能及时获得 I/O 处理。
bool Worker::drainQueue() {
    AcceptedClient client;
    for (std::size_t handled = 0; handled < config_.maxEvents; ++handled) {
        if (!running_.load() || drainExpired() || !queue_.tryPop(client)) {
            return false;
        }
        createSession(std::move(client));
    }
    return true;
}

//会话构造、索引和 epoll 注册使用同一条异常回收路径。
void Worker::createSession(AcceptedClient client) {
    BackendLease backend = backendPool_.acquire();
    if (!backend.valid()) {
        FG_LOG_WARN("worker=%zu rejected client=%s because no backend is healthy", index_, client.address.c_str());
        metrics_.onRejected();
        return;
    }

    ConnectResult result;
    try {
        result = connectNonBlocking(backend->endpoint());
    } catch (const std::exception& error) {
        // 业务连接失败只计入指标，不直接修改后端健康状态。
        // 后端摘除由主动健康检查负责，防止瞬时资源压力导致整个节点被误判为故障。
        backend->recordConnectFailure();
        metrics_.onConnectFailure();
        metrics_.onRejected();
        FG_LOG_WARN("worker=%zu backend=%s connect failed: %s", index_, backend->name().c_str(), error.what());
        return;
    }

    UniqueFd upstreamFd(result.fd);
    const std::uint64_t sessionId = nextSessionId_;
    nextSessionId_ = sessionId == (std::numeric_limits<std::uint64_t>::max() >> 1U) ? 1U : sessionId + 1;
    auto created = sessions_.end();
    try {
        std::unique_ptr<ProxySession> session(new ProxySession(
            sessionId, std::move(client.fd), std::move(upstreamFd), result.connecting,
            std::move(backend), config_.bufferSize, std::move(client.address)));
        const auto inserted = sessions_.emplace(sessionId, RegisteredSession{std::move(session), 0, 0});
        if (!inserted.second) {
            throw std::runtime_error("session id still in use");
        }
        created = inserted.first;
        updateInterests(created->second);
    } catch (const std::exception& error) {
        if (created != sessions_.end()) {
            removeSessionInterests(created->second);
            sessions_.erase(created);
        }
        metrics_.onRejected();
        FG_LOG_ERROR("worker=%zu cannot create session=%llu: %s",
                     index_, static_cast<unsigned long long>(sessionId), error.what());
        return;
    }

    activeSessions_.fetch_add(1, std::memory_order_relaxed);
    metrics_.onOpened();

    const auto& session = *created->second.session;
    nextSessionDeadline_ = std::min(nextSessionDeadline_, sessionDeadline(session));
    FG_LOG_DEBUG("worker=%zu session=%llu client=%s backend=%s(%s)",
                 index_, static_cast<unsigned long long>(sessionId), session.clientAddress().c_str(),
                 session.backend().name().c_str(), session.backend().endpoint().text.c_str());
}

void Worker::updateInterests(RegisteredSession& entry) {
    const auto& session = *entry.session;
    const std::uint64_t key = session.id() << 1U;
    updateFdInterest(session.clientFd(), session.clientEvents(), key, entry.clientInterest);
    updateFdInterest(session.upstreamFd(), session.upstreamEvents(), key | 1U, entry.upstreamInterest);
}

//先移除 epoll 注册，再释放会话持有的 fd 和租约。
void Worker::closeSession(std::uint64_t id, const char* reason) {
    const auto found = sessions_.find(id);
    if (found == sessions_.end()) {
        return;
    }

    removeSessionInterests(found->second);
    sessions_.erase(found);
    activeSessions_.fetch_sub(1, std::memory_order_relaxed);
    metrics_.onClosed();

    FG_LOG_DEBUG("worker=%zu session=%llu closed: %s", index_, static_cast<unsigned long long>(id), reason);
}

Worker::Clock::time_point Worker::sessionDeadline(const ProxySession& session) const {
    return session.deadline(std::chrono::milliseconds(config_.connectTimeoutMs),
                            std::chrono::seconds(config_.idleTimeoutSeconds));
}

//有 I/O 活动时空闲截止时间只会后移，到点后再核对实际活动时间。
void Worker::expireSessions(Clock::time_point now) {
    nextSessionDeadline_ = Clock::time_point::max();
    for (auto it = sessions_.begin(); it != sessions_.end();) {
        auto& session = *it->second.session;
        const auto deadline = sessionDeadline(session);
        const auto id = it->first;
        ++it;
        if (deadline > now) {
            nextSessionDeadline_ = std::min(nextSessionDeadline_, deadline);
            continue;
        }
        if (session.connectTimedOut(std::chrono::milliseconds(config_.connectTimeoutMs), now)) {
            //单次建连超时归入数据面指标，由主动探测独立决定后端状态。
            session.backend().recordConnectFailure();
            metrics_.onConnectFailure();
            closeSession(id, "connect timeout");
        } else {
            closeSession(id, "idle timeout");
        }
    }
}

void Worker::setFdEvents(int fd, int operation, std::uint32_t events, std::uint64_t key) {
    epoll_event event{};
    event.data.u64 = key;
    event.events = events;
    if (::epoll_ctl(epollFd_.get(), operation, fd, operation == EPOLL_CTL_DEL ? nullptr : &event) < 0) {
        throw epollError("epoll_ctl failed");
    }
}

void Worker::updateFdInterest(int fd, std::uint32_t events, std::uint64_t key, std::uint32_t& installed) {
    if (events == installed) {
        return;
    }

    int operation = EPOLL_CTL_MOD;
    if (events == 0U) {
        // 暂停无读写任务的端点，避免持续上报 HUP。
        operation = EPOLL_CTL_DEL;
    } else if (installed == 0U) {
        operation = EPOLL_CTL_ADD;
    }
    setFdEvents(fd, operation, events, key);
    installed = events;
}

void Worker::removeSessionInterests(const RegisteredSession& entry) {
    if (entry.clientInterest != 0U) {
        ::epoll_ctl(epollFd_.get(), EPOLL_CTL_DEL, entry.session->clientFd(), nullptr);
    }
    if (entry.upstreamInterest != 0U) {
        ::epoll_ctl(epollFd_.get(), EPOLL_CTL_DEL, entry.session->upstreamFd(), nullptr);
    }
}

}
