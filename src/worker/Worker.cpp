//Worker.cpp：实现独立epoll Reactor、跨线程连接投递和会话生命周期管理。
#include "worker/Worker.h"

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <limits>
#include <new>
#include <pthread.h>
#include <stdexcept>
#include <system_error>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#include <utility>
#include "admission/ClientAcceptor.h"
#include "base/Logger.h"
#include "net/Net.h"
#include "worker/AdmissionBatch.h"

namespace fluxgate {
namespace {

//会话编号从1开始，编码后的最小事件键为2。0留给eventfd，1留给监听。
constexpr std::uint64_t listenerKey = 1;

//会话内存或内核事件槽耗尽时继续拨后端只会反复失败。只在异常路径判断，不影响正常收发。
bool pauseOnSetupExhaustion(const std::exception& error, AdmissionBackoff& backoff, std::size_t worker) {
    const auto* cause = dynamic_cast<const std::system_error*>(&error);
    const bool epollFull = cause && (cause->code().value() == ENOMEM || cause->code().value() == ENOSPC);
    if (!epollFull && !dynamic_cast<const std::bad_alloc*>(&error)) {
        return false;
    }
    if (backoff.pause()) {
        FG_LOG_WARN("worker=%zu admission deferred after local resource exhaustion: %s", worker, error.what());
    }
    return true;
}

//为epoll/eventfd 系统调用附加errno描述。
std::runtime_error epollError(const std::string& action) {
    return std::runtime_error(action + ": " + std::strerror(errno));
}

}

//每个Worker 创建独立epoll和eventfd，避免多个线程并发操作同一个事件循环。
Worker::Worker(std::size_t index, const AppConfig& config, BackendPool& backendPool, Metrics& metrics,
               AdmissionBackoff& backoff, ConnectionBudget& connectingBudget, BufferBudget& bufferBudget,
               UniqueFd listener, ClientAcceptor* acceptor)
    : index_(index),
      config_(config),
      backendPool_(backendPool),
      metrics_(metrics),
      forwardingCounters_(metrics.forwardingCounters(index)),
      backoff_(backoff),
      connectingBudget_(connectingBudget),
      bufferBudget_(bufferBudget),
      unavailableWarnings_(config.warningIntervalMs),
      connectWarnings_(config.warningIntervalMs),
      epollFd_(::epoll_create1(EPOLL_CLOEXEC)),
      wakeFd_(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)),
      listener_(std::move(listener)),
      acceptor_(acceptor),
      listenerInterest_(0),
      running_(false),
      draining_(false),
      drainDeadline_(Clock::time_point::max()),
      queue_(listener_.valid() ? 1 : std::min(config.pendingPerWorker, config.maxConnections)),
      sessionPool_(std::min(config.sessionCachePerWorker, config.maxConnections), forwardingCounters_.memory),
      nextSessionId_(1) {
    if (!epollFd_.valid()) {
        throw epollError("epoll_create1 failed");
    }
    if (!wakeFd_.valid()) {
        throw epollError("eventfd failed");
    }
    if (listener_.valid() != (acceptor_ != nullptr)) {
        throw std::invalid_argument("worker listener and acceptor must be provided together");
    }
    setFdEvents(wakeFd_.get(), EPOLL_CTL_ADD, EPOLLIN, 0);
    if (listener_.valid()) {
        updateFdInterest(listener_.get(), EPOLLIN, listenerKey, listenerInterest_);
    }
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
    if (listener_.valid()) {
        //先发布排空，再让内核停止接入。保留fd到线程结束，防止并发close导致编号复用。
        ::shutdown(listener_.get(), SHUT_RDWR);
    }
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
    ClientConnection client;
    std::size_t discarded = 0;
    while (queue_.tryPop(client)) {
        client = ClientConnection();
        metrics_.onRejected(RejectReason::Shutdown);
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
bool Worker::tryEnqueue(ClientConnection& client) {
    return !listener_.valid() && accepting() && queue_.tryPush(std::move(client));
}

bool Worker::accepting() const noexcept {
    return running_.load(std::memory_order_relaxed) && !draining_.load(std::memory_order_relaxed);
}

Worker::Clock::time_point Worker::drainDeadline() const {
    return draining_.load(std::memory_order_acquire) ? drainDeadline_ : Clock::time_point::max();
}

bool Worker::drainExpired() const {
    const auto deadline = drainDeadline();
    return deadline != Clock::time_point::max() && Clock::now() >= deadline;
}

//水平触发监听在积压时会持续就绪。退避期间完整摘下，等待重试时间或更早的会话截止。
bool Worker::updateListener(Clock::time_point& waitUntil) {
    bool enabled = accepting();
    if (enabled) {
        const auto retry = backoff_.deadline();
        if (retry != Clock::time_point::min()) {
            waitUntil = std::min(waitUntil, retry);
            enabled = false;
        }
    }
    try {
        updateFdInterest(listener_.get(), enabled ? EPOLLIN : 0U, listenerKey, listenerInterest_);
        return true;
    } catch (const std::exception& error) {
        //重新挂回监听时，连构造系统错误信息也可能缺少内存。继续退避，原有会话仍能收发。
        if (enabled && listenerInterest_ == 0 && pauseOnSetupExhaustion(error, backoff_, index_)) {
            waitUntil = std::min(waitUntil, backoff_.deadline());
            return true;
        }
        FG_LOG_ERROR("worker=%zu listener epoll update failed: %s", index_, error.what());
        return false;
    }
}

//Worker 在 I/O 就绪或最近截止时间到达时继续执行。
void Worker::run() {
    //只在所属线程启动时命名。编号与日志及管理指标一致，诊断工具无需猜测线程创建顺序。
    //配置最多128个Worker，最长名称fg-worker-127可放入Linux的15字节名称限制。
    char name[32];
    std::snprintf(name, sizeof(name), "fg-worker-%zu", index_);
    const int nameError = ::pthread_setname_np(::pthread_self(), name);
    if (nameError != 0) {
        FG_LOG_WARN("worker=%zu cannot set thread name, error=%d", index_, nameError);
    }
    FG_LOG_INFO("worker=%zu started", index_);
    std::vector<epoll_event> events(config_.maxEvents);
    bool moreAdmissions = false;
    const auto fixedLimit = std::min<std::size_t>(16, config_.maxEvents);
    bool deadlineReached = false;
    //循环采样与接入抽样独立，避免繁忙连接多的Worker缺少事件处理样本。
    LatencySampler loopSamples(config_.latencySampleInterval);
    const auto directInterval = listener_.valid() ? config_.latencySampleInterval : 0;
    LatencySampler admissionSamples(directInterval);
    //按实际监听批次独立抽样，避免繁忙的已有连接占用全部接入样本。
    LatencySampler listenerSamples(directInterval);
    LatencySampler ioSamples(directInterval);

    while (running_.load()) {
        const auto deadline = drainDeadline();
        if (deadline != Clock::time_point::max() && sessions_.empty() && queue_.empty()) {
            break;
        }
        const auto sessionWake = deadlines_.next();
        auto waitUntil = std::min(sessionWake, deadline);
        if (listener_.valid() && !updateListener(waitUntil)) {
            break;
        }
        const int count = ::epoll_wait(epollFd_.get(), events.data(), static_cast<int>(events.size()),
                                       moreAdmissions ? 0 : pollTimeoutUntil(waitUntil, 1000));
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
        const bool deadlineDue = now >= sessionWake;
        if (deadlineDue) {
            //超时处理不接管新连接，前后数量之差就是本批关闭数。单写者每批发布一次，
            //避免逐会话原子操作。关闭观测时沿用epoll返回后的时刻，不再读钟。
            const auto before = sessions_.size();
            const auto examined = expireSessions(now);
            if (metrics_.latencyEnabled()) {
                auto& counters = forwardingCounters_;
                counters.timeoutWork.observe(Clock::now() - now);
                auto& checked = counters.timeoutExamined;
                auto& expired = counters.timeoutExpired;
                checked.store(checked.load(std::memory_order_relaxed) + examined, std::memory_order_relaxed);
                expired.store(expired.load(std::memory_order_relaxed) + (before - sessions_.size()),
                              std::memory_order_relaxed);
            }
        }

        //通常复用epoll返回后的时刻。超时清理单独排除在读写用时之外。
        const bool sampleIo = directInterval && count > 0 && ioSamples.next();
        const auto ioStart = sampleIo && deadlineDue ? Clock::now() : now;
        bool listenerReady = false;
        auto ready = static_cast<std::size_t>(count);
        for (int i = 0; i < count; ++i) {
            if (drainExpired()) {
                break;
            }
            const epoll_event& event = events[static_cast<std::size_t>(i)];
            const std::uint64_t key = event.data.u64;
            if (key == listenerKey) {
                //先处理整批存量I/O，随后再限量接入。监听本身不参与自适应缩批。
                --ready;
                listenerReady = true;
                continue;
            }
            if (key == 0) {
                --ready; //队列通知本身不计入业务I/O压力。
                std::uint64_t value = 0;
                ssize_t result;
                do {
                    result = ::read(wakeFd_.get(), &value, sizeof(value));
                } while (result < 0 && errno == EINTR);
                if (metrics_.latencyEnabled() && result == static_cast<ssize_t>(sizeof(value))) {
                    //一次读取可能合并多个生产者通知。计数只由本Worker发布。
                    auto& counters = forwardingCounters_;
                    counters.wakeups.store(counters.wakeups.load(std::memory_order_relaxed) + 1,
                                           std::memory_order_relaxed);
                    counters.wakeSignals.store(counters.wakeSignals.load(std::memory_order_relaxed) + value,
                                               std::memory_order_relaxed);
                }
                continue;
            }

            //事件键的高位是会话编号，最低位区分客户端和上游。会话回收后的旧事件会查找失败。
            const auto found = sessions_.find(key >> 1U);
            if (found == sessions_.end()) {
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
            const bool wasConnecting = session.connecting();
            auto result = session.handleEvent(fd, event.events, metrics_, forwardingCounters_,
                                              std::chrono::milliseconds(config_.connectTimeoutMs));
            if (result != SessionResult::Open) {
                if (result == SessionResult::ConnectTimeout) {
                    recordBackendFailure(session.backend(), ETIMEDOUT, entry.healthGeneration);
                    metrics_.onConnectFailure();
                } else if (result == SessionResult::ConnectError) {
                    recordBackendFailure(session.backend(), session.connectError(), entry.healthGeneration);
                    if (!session.retried()) {
                        result = retryUpstream(entry);
                    }
                }
                if (result != SessionResult::Open) {
                    if (result == SessionResult::ResourceExhaustion && backoff_.pause()) {
                        FG_LOG_WARN("worker=%zu local resource exhaustion while completing upstream connect", index_);
                    }
                    closeSession(found, result);
                    continue;
                }
            }
            //只以新建连确认恢复。混合好坏节点时要求本Worker先经历一个无失败窗口。
            if (wasConnecting && !session.connecting() && connectWarnings_.active() && connectWarnings_.quiet(now)) {
                finishWarnings(connectWarnings_, "connect", "recovered");
            }
            try {
                updateInterests(entry);
            } catch (const std::exception& error) {
                if (!pauseOnSetupExhaustion(error, backoff_, index_)) {
                    FG_LOG_WARN("worker=%zu session=%llu epoll update failed: %s",
                                index_, static_cast<unsigned long long>(session.id()), error.what());
                }
                closeSession(found, SessionResult::EpollError);
            }
        }

        const auto admissionLimit = config_.adaptiveBatch
            ? admissionBatch(config_.maxEvents, ready, ready ? 0 : queue_.sizeEstimate())
            : fixedLimit;
        //从epoll返回开始计时，无法观测内核此前的等待。读写和接入共享分界时刻。
        const bool sampleBatch = listenerReady && listenerSamples.next();
        const bool recordIo = sampleIo && ready > 0;
        const auto batchStart = sampleBatch || recordIo ? Clock::now() : now;
        const auto admitted = listener_.valid()
            ? (listenerReady ? acceptClients(admissionLimit, admissionSamples) : 0)
            : drainQueue(admissionLimit);
        if (sampleBatch) {
            const auto finished = Clock::now();
            forwardingCounters_.listenerDelay.observe(batchStart - now);
            forwardingCounters_.listenerWork.observe(finished - batchStart);
        }
        if (recordIo) {
            forwardingCounters_.readyIo.observe(batchStart - ioStart);
        }
        //队列用满额度时主动再轮询。直接接入由水平触发的内核队列负责再次通知。
        moreAdmissions = !listener_.valid() && admitted == admissionLimit;
        if (metrics_.latencyEnabled() && admitted) {
            auto& counters = forwardingCounters_;
            counters.admitted.store(counters.admitted.load(std::memory_order_relaxed) + admitted,
                                    std::memory_order_relaxed);
            if (moreAdmissions && !queue_.empty()) {
                counters.batchYields.store(counters.batchYields.load(std::memory_order_relaxed) + 1,
                                           std::memory_order_relaxed);
            }
        }
        //上一批用满只决定是否立即轮询。按本轮实际接管数统计，覆盖通知失败后超时接管的情况。
        if ((count > 0 || admitted > 0 || deadlineDue) && loopSamples.next()) {
            forwardingCounters_.loopWork.observe(Clock::now() - now);
        }
    }

    running_.store(false);
    if (listener_.valid() && !draining_.load(std::memory_order_acquire)) {
        //异常退出也必须退出复用组，避免内核继续把新连接交给已停止的Worker。
        ::shutdown(listener_.get(), SHUT_RDWR);
    }

    if (deadlineReached) {
        FG_LOG_INFO("worker=%zu drain deadline reached forced_sessions=%zu", index_, sessions_.size());
    }
    while (!sessions_.empty()) {
        closeSession(sessions_.begin(), deadlineReached ? SessionResult::DrainDeadline : SessionResult::WorkerStopping);
    }
    finishWarnings(unavailableWarnings_, "no_healthy_backend", "stopped");
    finishWarnings(connectWarnings_, "connect", "stopped");
    FG_LOG_INFO("worker=%zu stopped", index_);
}

std::size_t Worker::acceptClients(std::size_t limit, LatencySampler& samples) {
    std::size_t admitted = 0;
    std::size_t attempted = 0;
    while (attempted < limit && accepting() && !backoff_.active()) {
        ClientConnection client;
        const auto result = acceptor_->acceptOne(listener_.get(), client);
        if (result == AcceptResult::Stop) {
            break;
        }
        //沿用原有批次额度，跳过或被策略拒绝也占一次。读空队列和资源退避不占用。
        ++attempted;
        if (result == AcceptResult::Skip) {
            continue;
        }
        if (!accepting()) {
            metrics_.onRejected(RejectReason::Shutdown);
            break;
        }
        client.latencySampled = samples.next();
        if (client.sampled()) {
            //直接接管没有用户态排队。仍需为首次写回保留时间起点。
            client.dispatchedAt = Clock::now();
        }
        createSession(std::move(client));
        ++admitted;
    }
    if (metrics_.latencyEnabled()) {
        //本线程是分片的唯一写者，管理端只读。每批一次发布，无需逐连接做原子加。
        auto& counters = forwardingCounters_;
        counters.listenerBatches.store(counters.listenerBatches.load(std::memory_order_relaxed) + 1,
                                       std::memory_order_relaxed);
        counters.listenerAttempts.store(counters.listenerAttempts.load(std::memory_order_relaxed) + attempted,
                                        std::memory_order_relaxed);
        if (attempted == limit) {
            counters.listenerFullBatches.store(counters.listenerFullBatches.load(std::memory_order_relaxed) + 1,
                                               std::memory_order_relaxed);
        }
    }
    return admitted;
}

//接入突发时分小批建连，让已注册的 Socket 可以穿插处理就绪 I/O。
std::size_t Worker::drainQueue(std::size_t limit) {
    ClientConnection client;
    for (std::size_t handled = 0; handled < limit; ++handled) {
        if (!running_.load() || drainExpired() || !queue_.tryPop(client)) {
            return handled;
        }
        createSession(std::move(client));
    }
    return limit;
}

//会话构造、索引和 epoll 注册使用同一条异常回收路径。
void Worker::createSession(ClientConnection client) {
    if (!listener_.valid() && (config_.queueTimeoutMs || client.sampled())) {
        const auto waited = Clock::now() - client.dispatchedAt;
        if (client.sampled()) {
            forwardingCounters_.queueWait.observe(waited);
        }
        //迟到的连接不再占用后端租约、建连额度和双向缓冲区。
        if (config_.queueTimeoutMs && waited >= std::chrono::milliseconds(config_.queueTimeoutMs) &&
            metrics_.rejectLimit(RejectReason::QueueTimeout, config_.admissionObserveOnly)) {
            return;
        }
    }
    if (backoff_.active()) {
        metrics_.onRejected(RejectReason::ResourceBackoff);
        return;
    }
    //只计首次选路，包含等锁和候选扫描。故障切换的选路耗时归入同一次上游建连。
    const auto selectStart = client.sampled() ? Clock::now() : Clock::time_point{};
    BackendLease backend = backendPool_.acquire();
    if (client.sampled()) {
        forwardingCounters_.backendSelect.observe(Clock::now() - selectStart);
    }
    if (!backend.valid()) {
        if (unavailableWarnings_.record(Clock::now())) {
            FG_LOG_WARN("worker=%zu reason=no_healthy_backend total=%llu suppressed=%llu rejected client=%s",
                        index_, static_cast<unsigned long long>(unavailableWarnings_.total()),
                        static_cast<unsigned long long>(unavailableWarnings_.suppressed()), client.address.c_str());
        }
        metrics_.onRejected(RejectReason::NoHealthyBackend);
        return;
    }
    if (unavailableWarnings_.active()) {
        finishWarnings(unavailableWarnings_, "no_healthy_backend", "recovered");
    }

    //在创建上游Socket前占位，首次尝试和可能的切换共享这份额度。
    ConnectionBudget::Permit connectingPermit;
    if (config_.maxConnecting) {
        bool exceeded = false;
        connectingPermit = config_.admissionObserveOnly ? connectingBudget_.acquireObserved(exceeded)
                                                       : connectingBudget_.tryAcquire();
        if ((!connectingPermit || exceeded) &&
            metrics_.rejectLimit(RejectReason::ConnectingLimit, config_.admissionObserveOnly)) {
            return;
        }
    }
    //硬额度不能被观察模式放宽。取不到双向初始额度时，不向后端发起连接。
    BufferBudget::Reservation buffers(bufferBudget_);
    if (!buffers.acquire(2 * config_.initialBufferBytes())) {
        metrics_.onRejected(RejectReason::BufferBudget);
        return;
    }
    const auto startedAt = Clock::now();
    const auto deadline = startedAt + std::chrono::milliseconds(config_.connectTimeoutMs);
    auto attempt = openUpstream(*backend, deadline);
    bool retried = false;
    if (attempt.result == SessionResult::ConnectError) {
        auto alternate = retryBackend(*backend, deadline);
        if (alternate.valid()) {
            metrics_.onConnectRetry();
            retried = true;
            backend = std::move(alternate);
            attempt = openUpstream(*backend, deadline);
        }
    }
    if (attempt.result != SessionResult::Open) {
        metrics_.onRejected(attempt.result == SessionResult::ResourceExhaustion
                                ? RejectReason::ResourceExhaustion : RejectReason::Connect);
        return;
    }

    //同步建连成功不会收到建连完成事件，须在会话构造前单独记录。
    if (!attempt.connecting) {
        connectingPermit.reset();
        if (connectWarnings_.active() && connectWarnings_.quiet(Clock::now())) {
            finishWarnings(connectWarnings_, "connect", "recovered");
        }
        if (client.sampled()) {
            forwardingCounters_.upstreamConnect.observe(Clock::now() - startedAt);
        }
    }

    //将最低位留给端点标记，并保留零作为 eventfd 的事件键。
    const std::uint64_t sessionId = nextSessionId_;
    nextSessionId_ = sessionId == (std::numeric_limits<std::uint64_t>::max() >> 1U) ? 1U : sessionId + 1;
    auto created = sessions_.end();
    try {
        auto session = sessionPool_.create(
            sessionId, std::move(client), std::move(attempt.fd), attempt.connecting,
            std::move(backend), config_.bufferSize, startedAt, retried, std::move(connectingPermit),
            &forwardingCounters_.memory, config_.bufferInitialSize, std::move(buffers));
        const auto inserted = sessions_.emplace(sessionId, RegisteredSession{std::move(session), 0, 0,
                                                                            attempt.healthGeneration, 0});
        if (!inserted.second) {
            throw std::runtime_error("session id still in use");
        }
        created = inserted.first;
        updateInterests(created->second);
        //unordered_map扩容只会使迭代器失效，已有节点的地址稳定。把堆登记放在最后，
        //分配失败时无需撤销已发布的定时项，直接复用会话注册的异常清理路径。
        deadlines_.add(created->second, sessionDeadline(*created->second.session));
    } catch (const std::exception& error) {
        //会话、双向缓冲或索引分配可能在插入前就失败。已插入的会话还需回收已注册的端点。
        const bool deferred = pauseOnSetupExhaustion(error, backoff_, index_);
        if (created != sessions_.end()) {
            sessions_.erase(created);
        }
        metrics_.onRejected(RejectReason::SessionSetup);
        if (!deferred) {
            FG_LOG_ERROR("worker=%zu cannot create session=%llu: %s",
                         index_, static_cast<unsigned long long>(sessionId), error.what());
        }
        return;
    }

    metrics_.onOpened(attempt.connecting);
    if (retried && !attempt.connecting) {
        metrics_.onConnectRetrySuccess();
    }

    const auto& session = *created->second.session;
    FG_LOG_DEBUG("worker=%zu session=%llu client=%s backend=%s(%s)",
                 index_, static_cast<unsigned long long>(sessionId), session.clientAddress().c_str(),
                 session.backend().name().c_str(), session.backend().endpoint().text.c_str());
}

Worker::UpstreamAttempt Worker::openUpstream(Backend& backend, Clock::time_point deadline) {
    //在选路锁外按需读取，未启用被动摘除时无需访问健康代次。
    const auto generation = config_.passiveFailureThreshold ? backend.healthGeneration() : 0;
    try {
        const auto result = connectNonBlocking(backend.endpoint());
        UniqueFd fd(result.fd);
        //同步成功没有后续EPOLLOUT可供核对，首次和切换都在此处守住同一个截止时间。
        if (!result.connecting && Clock::now() >= deadline) {
            recordBackendFailure(backend, ETIMEDOUT, generation);
            metrics_.onConnectFailure();
            return {UniqueFd(), false, SessionResult::ConnectTimeout, generation};
        }
        return {std::move(fd), result.connecting, SessionResult::Open, generation};
    } catch (const std::exception& error) {
        metrics_.onConnectFailure();
        const auto* systemError = dynamic_cast<const std::system_error*>(&error);
        //构造连接错误信息也可能分配失败，本机缺内存时不能给后端记故障或切换节点。
        if (dynamic_cast<const std::bad_alloc*>(&error) ||
            (systemError && isConnectResourceError(systemError->code().value()))) {
            if (backoff_.pause()) {
                FG_LOG_WARN("worker=%zu upstream resource exhaustion: %s", index_, error.what());
            }
            return {UniqueFd(), false, SessionResult::ResourceExhaustion, generation};
        }
        recordBackendFailure(backend, systemError ? systemError->code().value() : 0, generation);
        return {UniqueFd(), false, SessionResult::ConnectError, generation};
    }
}

void Worker::finishWarnings(WarningBatch& batch, const char* reason, const char* state) {
    if (batch.active()) {
        FG_LOG_WARN("worker=%zu reason=%s state=%s total=%llu suppressed=%llu", index_, reason, state,
                    static_cast<unsigned long long>(batch.total()),
                    static_cast<unsigned long long>(batch.suppressed()));
        batch.clear();
    }
}

void Worker::recordBackendFailure(Backend& backend, int error, std::uint64_t generation) {
    backend.recordConnectFailure();
    //同步失败、异步失败和超时统一汇总。计数与被动摘除仍逐次处理。
    if (connectWarnings_.record(Clock::now())) {
        FG_LOG_WARN("worker=%zu reason=connect total=%llu suppressed=%llu backend=%s error=%s", index_,
                    static_cast<unsigned long long>(connectWarnings_.total()),
                    static_cast<unsigned long long>(connectWarnings_.suppressed()),
                    backend.name().c_str(), error ? std::strerror(error) : "unknown");
    }
    const auto threshold = config_.passiveFailureThreshold;
    if (threshold == 0) {
        return;
    }
    switch (error) {
        case ECONNREFUSED:
        case ECONNRESET:
        case ETIMEDOUT:
        case EHOSTUNREACH:
        case ENETUNREACH:
            if (backend.notePassiveFailure(generation, threshold,
                                           std::chrono::milliseconds(config_.healthCheckIntervalMs))) {
                FG_LOG_WARN("backend %s (%s) passively ejected after upstream connect failures",
                            backend.name().c_str(), backend.endpoint().text.c_str());
            }
            break;
        default:
            break;
    }
}

BackendLease Worker::retryBackend(const Backend& failed, Clock::time_point deadline) {
    if (!config_.connectRetry || !running_.load() || backoff_.active() || drainExpired() || Clock::now() >= deadline) {
        return BackendLease(nullptr);
    }
    //选路也消耗时间。拿到备用节点后再次核对截止时间，超时就归还租约。
    auto alternate = backendPool_.acquire(&failed);
    if (Clock::now() >= deadline || drainExpired()) {
        alternate.reset();
    }
    return alternate;
}

SessionResult Worker::retryUpstream(RegisteredSession& entry) {
    auto& session = *entry.session;
    const auto deadline = sessionDeadline(session);
    auto backend = retryBackend(session.backend(), deadline);
    if (!backend.valid()) {
        return SessionResult::ConnectError;
    }
    metrics_.onConnectRetry();
    auto attempt = openUpstream(*backend, deadline);
    if (attempt.result != SessionResult::Open) {
        return attempt.result;
    }
    //失败事件已经取走，关闭旧 fd 会自动注销它的 epoll 兴趣。
    const auto result = session.replaceConnectingUpstream(std::move(attempt.fd), attempt.connecting,
                                                          std::move(backend), forwardingCounters_.upstreamConnect);
    entry.upstreamInterest = 0;
    entry.healthGeneration = attempt.healthGeneration;
    if (!attempt.connecting) {
        metrics_.onConnected();
        metrics_.onConnectRetrySuccess();
    }
    return result;
}

void Worker::updateInterests(RegisteredSession& entry) {
    const auto& session = *entry.session;
    const std::uint64_t key = session.id() << 1U;
    updateFdInterest(session.clientFd(), session.clientEvents(), key, entry.clientInterest);
    updateFdInterest(session.upstreamFd(), session.upstreamEvents(), key | 1U, entry.upstreamInterest);
}

//删除会话后独占的 fd 自动关闭。内核移除 epoll 注册，旧事件查不到这个会话编号。
void Worker::closeSession(Sessions::iterator entry, SessionResult reason) {
    const auto id = entry->first;
    const bool connecting = entry->second.session->connecting();
    //先摘除指向会话节点的定时项，再允许会话编号、内存或描述符被复用。
    deadlines_.remove(entry->second);
    sessions_.erase(entry);
    metrics_.onClosed(reason, connecting);

    FG_LOG_DEBUG("worker=%zu session=%llu closed: %s", index_, static_cast<unsigned long long>(id),
                 sessionCloseReason(reason));
}

Worker::Clock::time_point Worker::sessionDeadline(const ProxySession& session) const {
    return session.deadline(std::chrono::milliseconds(config_.connectTimeoutMs),
                            std::chrono::seconds(config_.idleTimeoutSeconds));
}

//堆中保存下一次需要核对的时刻。建连成功和有效收发只会推迟期限，
//因此不用在每个读写事件中调整堆。旧提醒到点时才读取真实的建连和空闲期限。
std::size_t Worker::expireSessions(Clock::time_point now) {
    std::size_t examined = 0;
    while (auto* record = deadlines_.due(now)) {
        ++examined;
        auto& session = *record->session;
        const auto deadline = sessionDeadline(session);
        if (deadline > now) {
            deadlines_.postponeFirst(deadline);
            continue;
        }
        const auto entry = sessions_.find(session.id());
        if (session.connectTimedOut(std::chrono::milliseconds(config_.connectTimeoutMs), now)) {
            recordBackendFailure(session.backend(), ETIMEDOUT, entry->second.healthGeneration);
            metrics_.onConnectFailure();
            closeSession(entry, SessionResult::ConnectTimeout);
        } else {
            closeSession(entry, SessionResult::IdleTimeout);
        }
    }
    return examined;
}

void Worker::setFdEvents(int fd, int operation, std::uint32_t events, std::uint64_t key) {
    epoll_event event{};
    event.data.u64 = key;
    event.events = events;
    if (::epoll_ctl(epollFd_.get(), operation, fd, operation == EPOLL_CTL_DEL ? nullptr : &event) < 0) {
        throw std::system_error(errno, std::generic_category(), "epoll_ctl failed");
    }
}

void Worker::updateFdInterest(int fd, std::uint32_t events, std::uint64_t key, std::uint32_t& installed) {
    if (events == installed) {
        return;
    }

    int operation = EPOLL_CTL_MOD;
    if (events == 0U) {
        //暂停无读写任务的端点，避免持续上报 HUP。
        operation = EPOLL_CTL_DEL;
    } else if (installed == 0U) {
        operation = EPOLL_CTL_ADD;
    }
    setFdEvents(fd, operation, events, key);
    installed = events;
}

}
