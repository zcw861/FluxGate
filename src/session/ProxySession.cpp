//ProxySession.cpp：实现客户端与后端之间的非阻塞双向转发状态机。
#include "session/ProxySession.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <utility>
#include "base/Logger.h"
#include "net/Net.h"

namespace fluxgate {
namespace {

bool shutdownWrite(int fd) {
    int result;
    do {
        result = ::shutdown(fd, SHUT_WR);
    } while (result < 0 && errno == EINTR);
    return result == 0;
}

}

//接管两个Socket和后端租约，并为双向转发各创建一个固定容量缓冲区。
ProxySession::ProxySession(std::uint64_t id,
                           ClientConnection client,
                           UniqueFd upstreamFd,
                           bool upstreamConnecting,
                           BackendLease backend,
                           std::size_t bufferSize,
                           std::chrono::steady_clock::time_point startedAt,
                           bool retried,
                           ConnectionBudget::Permit connectingPermit,
                           MemoryCounters* memory,
                           std::size_t initialSize,
                           BufferBudget::Reservation buffers)
    : id_(id),
      client_(std::move(client)),
      connectingPermit_(std::move(connectingPermit)),
      upstreamFd_(std::move(upstreamFd)),
      upstreamConnecting_(upstreamConnecting),
      retried_(retried),
      backend_(std::move(backend)),
      buffers_(std::move(buffers)),
      clientToUpstream_(bufferSize, memory, initialSize, &buffers_),
      upstreamToClient_(bufferSize, memory, initialSize, &buffers_),
      clientReadClosed_(false),
      upstreamReadClosed_(false),
      clientWriteShutdown_(false),
      upstreamWriteShutdown_(false),
      phaseStartedAt_(startedAt),
      lastActivity_(phaseStartedAt_) {
    if (!upstreamConnecting_) {
        backend_->recordConnectSuccess();
    }
}

ProxySession::~ProxySession() {}

//建连失败后保留客户端及其缓冲，只置换尚未承载应用数据的上游。
SessionResult ProxySession::replaceConnectingUpstream(UniqueFd fd, bool connecting, BackendLease backend,
                                                      LatencyHistogram& latency) {
    upstreamFd_ = std::move(fd);
    backend_ = std::move(backend);
    upstreamConnecting_ = connecting;
    retried_ = true;
    if (!connecting) {
        onConnected(latency, std::chrono::steady_clock::now());
        //同步切换没有后续建连事件。客户端可能已发FIN，缓存为空时立刻通知备用节点。
        if (!updateHalfClose()) {
            return SessionResult::IoError;
        }
    }
    return SessionResult::Open;
}

//切换上游也沿用首个建连起点。只对最终成功计一次，复用更新空闲期限时读取的时间。
void ProxySession::onConnected(LatencyHistogram& latency, std::chrono::steady_clock::time_point now) {
    connectingPermit_.reset();
    backend_->recordConnectSuccess();
    lastActivity_ = now;
    if (client_.sampled()) {
        latency.observe(lastActivity_ - phaseStartedAt_);
    }
}

//统一处理两个端点的事件，由持有会话所有权的 Worker 回收完成或出错的连接。
SessionResult ProxySession::handleEvent(int fd, std::uint32_t events, Metrics& metrics, ForwardingCounters& forwarding,
                                       std::chrono::milliseconds connectTimeout) {
    const bool clientSide = fd == clientFd();
    if (!clientSide && fd != upstreamFd_.get()) {
        return SessionResult::IoError;
    }

    //非阻塞connect完成时，EPOLLOUT只表示“结果可读取”，仍需SO_ERROR判断成功或失败。
    if (!clientSide && upstreamConnecting_) {
        if ((events & (EPOLLOUT | EPOLLERR | EPOLLHUP)) == 0U) {
            return SessionResult::Open;
        }
        const auto result = finishUpstreamConnect(metrics, forwarding.upstreamConnect, connectTimeout);
        if (result != SessionResult::Open) {
            return result;
        }
    }

    //EPOLLERR必须通过SO_ERROR获取真实Socket错误码。
    if ((events & EPOLLERR) != 0U) {
        int error = 0;
        socklen_t length = sizeof(error);
        ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &length);
        //ECONNRESET/EPIPE常见于压测工具到达时限后主动终止 keep-alive 连接，
        //仍然关闭会话，但降为DEBUG，避免正常收尾淹没真正的服务端告警。
        if (error == ECONNRESET || error == EPIPE) {
            FG_LOG_DEBUG("session=%llu socket=%d peer closed connection: %s",
                         static_cast<unsigned long long>(id_), fd, std::strerror(error));
        } else {
            FG_LOG_WARN("session=%llu socket=%d error=%s",
                        static_cast<unsigned long long>(id_), fd,
                        error == 0 ? "unknown" : std::strerror(error));
        }
        return SessionResult::IoError;
    }

    auto& outgoing = clientSide ? clientToUpstream_ : upstreamToClient_;
    auto& incoming = clientSide ? upstreamToClient_ : clientToUpstream_;
    bool& readClosed = clientSide ? clientReadClosed_ : upstreamReadClosed_;
    if (!readClosed && !outgoing.full() && (events & (EPOLLIN | EPOLLRDHUP | EPOLLHUP)) != 0U) {
        const bool bufferWasEmpty = outgoing.empty();
        const auto result = readInto(fd, outgoing);
        if (result == ReadResult::Error) {
            return SessionResult::IoError;
        }
        readClosed = result == ReadResult::Eof;

        //没有积压时先尝试非阻塞转发。已有积压继续等待目标端点的可写通知。
        if (bufferWasEmpty && !outgoing.empty() && (!clientSide || !upstreamConnecting_)) {
            const int targetFd = clientSide ? upstreamFd_.get() : clientFd();
            if (!writeFrom(targetFd, outgoing, forwarding)) {
                return SessionResult::IoError;
            }
        }
    }
    if ((events & (EPOLLOUT | EPOLLHUP)) != 0U) {
        if (!writeFrom(fd, incoming, forwarding)) {
            return SessionResult::IoError;
        }
    }

    //两个读方向都结束且用户态缓冲区排空后，正常 close 负责发送剩余 FIN。
    if (completed()) {
        return SessionResult::EndOfStream;
    }
    return updateHalfClose() ? SessionResult::Open : SessionResult::IoError;
}

//只有来源缓冲区还有空间时才继续读客户端；有响应待发送时才关注EPOLLOUT。
std::uint32_t ProxySession::clientEvents() const {
    std::uint32_t events = 0;
    if (!clientReadClosed_ && !clientToUpstream_.full()) {
        events |= EPOLLIN | EPOLLRDHUP;
    }
    if (!upstreamToClient_.empty()) {
        events |= EPOLLOUT;
    }
    return events;
}

//连接阶段只等待EPOLLOUT；连接完成后按双向缓冲区状态动态启停读写事件。
std::uint32_t ProxySession::upstreamEvents() const {
    if (upstreamConnecting_) {
        return EPOLLOUT;
    }
    std::uint32_t events = 0;
    if (!upstreamReadClosed_ && !upstreamToClient_.full()) {
        events |= EPOLLIN | EPOLLRDHUP;
    }
    if (!clientToUpstream_.empty()) {
        events |= EPOLLOUT;
    }
    return events;
}

std::chrono::steady_clock::time_point ProxySession::deadline(std::chrono::milliseconds connectTimeout,
                                                           std::chrono::seconds idleTimeout) const {
    //建连期间同时受空闲和首次建连的截止时间约束，切换上游不会重置建连计时。
    const auto idleDeadline = lastActivity_ + idleTimeout;
    return upstreamConnecting_ ? std::min(idleDeadline, phaseStartedAt_ + connectTimeout) : idleDeadline;
}

bool ProxySession::connectTimedOut(std::chrono::milliseconds timeout, std::chrono::steady_clock::time_point now) const {
    return upstreamConnecting_ && now >= phaseStartedAt_ + timeout;
}

SessionResult ProxySession::finishUpstreamConnect(Metrics& metrics, LatencyHistogram& latency,
                                                 std::chrono::milliseconds connectTimeout) {
    int error = 0;
    socklen_t length = sizeof(error);
    if (::getsockopt(upstreamFd_.get(), SOL_SOCKET, SO_ERROR, &error, &length) < 0) {
        error = errno;
    }
    if (error != 0) {
        connectError_ = error;
        metrics.onConnectFailure();
        if (isConnectResourceError(error)) {
            FG_LOG_DEBUG("session=%llu upstream resource exhaustion: %s",
                         static_cast<unsigned long long>(id_), std::strerror(error));
            return SessionResult::ResourceExhaustion;
        }
        //Worker汇总重复告警，保留错误码供被动摘除策略使用。
        return SessionResult::ConnectError;
    }

    //批首的时间可能已经过期。确认成功和转发缓存前复核首次起点，超时交给Worker统一回收。
    const auto now = std::chrono::steady_clock::now();
    if (connectTimedOut(connectTimeout, now)) {
        return SessionResult::ConnectTimeout;
    }
    upstreamConnecting_ = false;
    metrics.onConnected();
    if (retried_) {
        metrics.onConnectRetrySuccess();
    }
    onConnected(latency, now);
    FG_LOG_DEBUG("session=%llu connected backend=%s",
                 static_cast<unsigned long long>(id_), backend_->name().c_str());
    return SessionResult::Open;
}

//循环recv直到内核无更多数据、缓冲区满、EOF或错误，适配epoll水平触发模式。
ProxySession::ReadResult ProxySession::readInto(int fd, ByteBuffer& buffer) {
    for (;;) {
        //恰好填满时可能没有后续数据。确认下一个字节已到达再升档，避免挤占新会话额度。
        if (buffer.canGrow() && buffer.full()) {
            char next;
            const auto pending = ::recv(fd, &next, 1, MSG_PEEK | MSG_DONTWAIT);
            if (pending == 0) {
                return ReadResult::Eof;
            }
            if (pending < 0) {
                if (errno == EINTR) {
                    continue;
                }
                return errno == EAGAIN || errno == EWOULDBLOCK ? ReadResult::Open : ReadResult::Error;
            }
        }
        buffer.makeWritable();
        if (buffer.writableBytes() == 0U) {
            return ReadResult::Open;
        }

        const ssize_t count = ::recv(fd, buffer.writeData(), buffer.writableBytes(), 0);
        if (count > 0) {
            buffer.hasWritten(static_cast<std::size_t>(count));
            touch();
            continue;
        }
        if (count == 0) {
            return ReadResult::Eof;
        }
        if (errno == EINTR) {
            continue;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return ReadResult::Open;
        }
        return ReadResult::Error;
    }
}

//循环send并处理短写；MSG_NOSIGNAL防止对已关闭连接写入时触发SIGPIPE。
bool ProxySession::writeFrom(int fd, ByteBuffer& buffer, ForwardingCounters& forwarding) {
    const auto buffered = buffer.readableBytes();
    bool usable = true;
    while (!buffer.empty()) {
        const ssize_t count = ::send(fd, buffer.readData(), buffer.readableBytes(), MSG_NOSIGNAL);
        if (count > 0) {
            buffer.consume(static_cast<std::size_t>(count));
            touch();
            //立即转发和EPOLLOUT续写共用此处，只计成功发送的首个字节，复用touch的读钟。
            if (client_.sampled()) {
                if (fd == clientFd()) {
                    forwarding.firstResponse.observe(lastActivity_ - client_.dispatchedAt);
                    //通用TCP允许后端先发欢迎消息，此时没有之前的请求可配对。
                    if (sampledForward_) {
                        forwarding.forwardToResponse.observe(lastActivity_ - phaseStartedAt_);
                    }
                    client_.latencySampled = false;
                } else if (!sampledForward_) {
                    //只在建连已成功且首次写入上游后切换计时起点。短写与续写均不重置。
                    forwarding.firstUpstreamWrite.observe(lastActivity_ - client_.dispatchedAt);
                    phaseStartedAt_ = lastActivity_;
                    sampledForward_ = true;
                }
            }
            continue;
        }
        if (count < 0 && errno == EINTR) {
            continue;
        }
        usable = count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK);
        break;
    }
    const auto sent = buffered - buffer.readableBytes();
    if (sent > 0) {
        auto& forwarded = fd == clientFd() ? forwarding.backendToClient : forwarding.clientToBackend;
        //所属 Worker 是唯一写者。原子读写避免与观测线程的数据竞争。
        forwarded.store(forwarded.load(std::memory_order_relaxed) + sent, std::memory_order_relaxed);
    }
    return usable;
}

//一侧读EOF后先排空该方向缓存，再关闭目标侧写方向，保证已接收数据不丢失。
bool ProxySession::updateHalfClose() {
    if (clientReadClosed_ && clientToUpstream_.empty() && !upstreamWriteShutdown_ && !upstreamConnecting_) {
        if (!shutdownWrite(upstreamFd_.get())) {
            return false;
        }
        upstreamWriteShutdown_ = true;
    }
    if (upstreamReadClosed_ && upstreamToClient_.empty() && !clientWriteShutdown_) {
        if (!shutdownWrite(clientFd())) {
            return false;
        }
        clientWriteShutdown_ = true;
    }
    return true;
}

bool ProxySession::completed() const {
    return !upstreamConnecting_ && clientReadClosed_ && upstreamReadClosed_ &&
           clientToUpstream_.empty() && upstreamToClient_.empty();
}

void ProxySession::touch() {
    lastActivity_ = std::chrono::steady_clock::now();
}

}
