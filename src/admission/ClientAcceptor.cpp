//业务监听共用进程级限额。接入、地址格式化和会话建立均在策略锁外进行。
#include "admission/ClientAcceptor.h"

#include <cerrno>
#include <cstring>
#include <new>
#include <sys/socket.h>
#include "base/Logger.h"
#include "metrics/Metrics.h"
#include "net/Net.h"

namespace fluxgate {

ClientAcceptor::ClientAcceptor(const AppConfig& config, Metrics& metrics, ConnectionBudget& budget,
                               AdmissionBackoff& backoff, bool concurrent)
    : config_(config), metrics_(metrics), budget_(budget), backoff_(backoff),
      trackSources_(config.sourceRate || config.sourceMaxConnections),
      lockPolicy_(concurrent && (config.admissionRate || trackSources_)),
      globalRate_(config.admissionRate, config.admissionBurst),
      sources_(config.sourceTableCapacity, std::chrono::seconds(config.sourceIdleSeconds),
               config.sourceRate, config.sourceBurst) {}

AcceptResult ClientAcceptor::acceptOne(int listener, ClientConnection& client) {
    sockaddr_storage address{};
    socklen_t length = sizeof(address);
    client.fd.reset(::accept4(listener, reinterpret_cast<sockaddr*>(&address), &length,
                              SOCK_NONBLOCK | SOCK_CLOEXEC));
    if (!client.fd.valid()) {
        const int error = errno;
        if (error == EINTR) {
            return AcceptResult::Skip;
        }
        if (isSocketResourceError(error)) {
            metrics_.onAcceptResourceExhaustion();
            if (backoff_.pause()) {
                FG_LOG_WARN("accept4 resource exhaustion: %s", std::strerror(error));
            }
        } else if (error != EAGAIN && error != EWOULDBLOCK) {
            FG_LOG_WARN("accept4 failed: %s", std::strerror(error));
        }
        return AcceptResult::Stop;
    }

    metrics_.onAccepted();
    auto failure = RejectReason::ResourceExhaustion;
    try {
        if (!reserve(client, address)) {
            return AcceptResult::Skip;
        }
        failure = RejectReason::SocketSetup;
        client.address = peerAddress(address);
    } catch (const std::bad_alloc&) {
        //只观察限流也不能跳过真实的内存不足。reserve已释放策略锁，再发布全局暂停和日志。
        metrics_.onRejected(failure);
        if (backoff_.pause()) {
            FG_LOG_WARN("admission deferred after local memory exhaustion");
        }
        return AcceptResult::Stop;
    }
    return AcceptResult::Ready;
}

bool ClientAcceptor::reserve(ClientConnection& client, const sockaddr_storage& address) {
    //单接入线程或只使用原子硬额度时不加锁。多写者拿锁后再读钟，避免令牌和LRU时间倒退。
    std::unique_lock<std::mutex> lock(policyMutex_, std::defer_lock);
    if (lockPolicy_) {
        lock.lock();
    }
    using Clock = std::chrono::steady_clock;
    const auto now = config_.admissionRate || trackSources_ ? Clock::now() : Clock::time_point{};
    const bool observe = config_.admissionObserveOnly;
    if (config_.admissionRate && !globalRate_.take(now) && metrics_.rejectLimit(RejectReason::GlobalRate, observe)) {
        return false;
    }
    client.permit = budget_.tryAcquire();
    if (!client.permit) {
        metrics_.onRejected(RejectReason::ConnectionBudget);
        return false;
    }
    if (!trackSources_) {
        return true;
    }

    //只有配置的条目数达到上限才走满表策略。分配失败由接入层统一处理。
    auto* source = sources_.lookup(address, now);
    if (!source) {
        return !metrics_.rejectLimit(RejectReason::SourceTable, observe);
    }
    if (!source->rate.take(now) && metrics_.rejectLimit(RejectReason::SourceRate, observe)) {
        return false;
    }
    if (config_.sourceMaxConnections) {
        //查询、判断上限与取令牌不可拆开。出锁后只移交令牌，来源表条目可能随时过期。
        if (source->clients.inUse() >= config_.sourceMaxConnections &&
            metrics_.rejectLimit(RejectReason::SourceLimit, observe)) {
            return false;
        }
        client.sourcePermit = source->clients.tryAcquire();
    }
    return true;
}

}
