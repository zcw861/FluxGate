//本机突发实验的独立回显端。只接管父进程传来的回环监听，不自行开放任何服务端口。
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <netinet/in.h>
#include <stdexcept>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <system_error>
#include <time.h>
#include <utility>
#include <vector>
#include "base/UniqueFd.h"
#ifdef FLUXGATE_TRACE_PEER
#include "ReceiveStamp.h"
#endif

namespace {
using fluxgate::UniqueFd;

long long nowNs() {
    timespec value{};
    if (::clock_gettime(CLOCK_MONOTONIC, &value) != 0) {
        throw std::system_error(errno, std::generic_category(), "clock_gettime");
    }
    return value.tv_sec * 1000000000LL + value.tv_nsec;
}

void require(bool valid, const char* message) {
    if (!valid) {
        throw std::runtime_error(message);
    }
}

void watch(int epoll, int fd, unsigned slot, bool writing = false) {
    epoll_event event{};
    event.events = writing ? EPOLLOUT : EPOLLIN;
    event.data.u32 = slot;
    if (::epoll_ctl(epoll, writing ? EPOLL_CTL_MOD : EPOLL_CTL_ADD, fd, &event) != 0) {
        throw std::system_error(errno, std::generic_category(), "epoll_ctl");
    }
}

//按接入顺序分配固定槽位，事件不依赖可复用的描述符编号。每轮结束后按请求编号输出。
struct Frame {
    UniqueFd peer;
    unsigned port = 0;
    long long accepted = 0;
    long long received = 0;
    long long eof = 0;
    long long reply = 0;
    unsigned char bytes[9]{}; //多读一字节即可发现长度超过协议限制的请求。
    std::size_t used = 0;
    std::size_t sent = 0;
    bool writing = false;
#ifdef FLUXGATE_TRACE_PEER
    //只记第一次成功读取携带的时间戳。分段到达时，后续字节和FIN不能覆盖它。
    long long kernelStamp = 0;
#endif

    //必须读到完整序号和客户端的写端关闭后才回复。一次读完数据不代表读到了EOF。
    bool readRequest() {
        for (;;) {
#ifdef FLUXGATE_TRACE_PEER
            const auto n = used ? ::recv(peer.get(), bytes + used, sizeof(bytes) - used, 0)
                                : burst::receive(peer.get(), bytes, sizeof(bytes), 0, kernelStamp);
#else
            const auto n = ::recv(peer.get(), bytes + used, sizeof(bytes) - used, 0);
#endif
            if (n > 0) {
                used += static_cast<std::size_t>(n);
                require(used <= 8, "oversized request");
                if (used == 8) {
                    received = nowNs();
                }
                continue;
            }
            if (!n) {
                eof = nowNs();
                require(used == 8, "truncated request");
                return true;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return false;
            }
            if (errno != EINTR) {
                throw std::system_error(errno, std::generic_category(), "recv");
            }
        }
    }

    bool writeReply() {
        while (sent < 8) {
            const auto stamp = nowNs();
            const auto n = ::send(peer.get(), bytes + sent, 8 - sent, MSG_NOSIGNAL);
            if (n > 0) {
                if (!sent) {
                    reply = stamp;
                }
                sent += static_cast<std::size_t>(n);
                continue;
            }
            if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                return false;
            }
            if (!n || errno != EINTR) {
                throw std::runtime_error("failed to send sequence");
            }
        }
        //已收到对方的FIN，发送完全部应答后关闭本端，客户端也会核对最后的EOF。
        peer.reset();
        return true;
    }
};

void run(int listener, unsigned count) {
    sockaddr_in local{};
    socklen_t length = sizeof(local);
    const int flags = ::fcntl(listener, F_GETFL);
    require(::getsockname(listener, reinterpret_cast<sockaddr*>(&local), &length) == 0 &&
            length == sizeof(local) && local.sin_family == AF_INET &&
            ntohl(local.sin_addr.s_addr) == INADDR_LOOPBACK && flags >= 0 && (flags & O_NONBLOCK),
            "expected a nonblocking loopback listener");
    int listening = 0;
    length = sizeof(listening);
    require(::getsockopt(listener, SOL_SOCKET, SO_ACCEPTCONN, &listening, &length) == 0 && listening,
            "socket must be listening");
#ifdef FLUXGATE_TRACE_PEER
    //在本轮短连接发起前设置。子连接继承监听选项，才能观察已到达但尚未被接入的数据。
    const int enabled = 1;
    require(::setsockopt(listener, SOL_SOCKET, SO_TIMESTAMPNS, &enabled, sizeof(enabled)) == 0,
            "SO_TIMESTAMPNS failed");
#endif
    const UniqueFd epoll(::epoll_create1(EPOLL_CLOEXEC));
    require(epoll.valid(), "epoll_create1 failed");
    watch(epoll.get(), listener, 0);
    std::vector<Frame> frames(count + 1);
    std::vector<unsigned> index(count);
    unsigned opened = 0;
    unsigned finished = 0;
    while (finished < count) {
        epoll_event events[256];
        const int n = ::epoll_wait(epoll.get(), events, 256, 5000);
        if (n < 0 && errno == EINTR) {
            continue;
        }
        require(n > 0, "epoll error or missing test requests");
        for (int i = 0; i < n; ++i) {
            const auto slot = events[i].data.u32;
            if (!slot) {
                for (int j = 0; j < 64; ++j) {
                    sockaddr_in address{};
                    length = sizeof(address);
                    UniqueFd peer(::accept4(listener, reinterpret_cast<sockaddr*>(&address), &length,
                                            SOCK_NONBLOCK | SOCK_CLOEXEC));
                    if (!peer.valid() && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                        break;
                    }
                    if (!peer.valid() && errno == EINTR) {
                        continue;
                    }
                    require(peer.valid() && opened < count, "accept error or extra connection");
                    auto& frame = frames[++opened];
                    frame.accepted = nowNs();
                    frame.port = ntohs(address.sin_port);
                    frame.peer = std::move(peer);
                    watch(epoll.get(), frame.peer.get(), opened);
                }
                continue;
            }
            auto& frame = frames[slot];
            if (!frame.writing) {
                if (!frame.readRequest()) {
                    continue;
                }
                //客户端用大端8字节发送编号。重复或越界即终止本轮，避免污染分位数。
                std::uint64_t key = 0;
                for (unsigned j = 0; j < 8; ++j) {
                    key = (key << 8U) | frame.bytes[j];
                }
                require(key < count && !index[key], "out-of-range or duplicate request");
                index[key] = slot;
            }
            if (frame.writeReply()) {
                ++finished;
            } else if (!frame.writing) {
                frame.writing = true;
                watch(epoll.get(), frame.peer.get(), slot, true);
            }
        }
    }

    for (unsigned i = 0; i < count; ++i) {
        const auto& row = frames[index[i]];
#ifdef FLUXGATE_TRACE_PEER
        require(row.kernelStamp > 0, "missing peer receive timestamp");
        std::printf("%u,%u,%lld,%lld,%lld,%lld,%lld\n", i, row.port, row.accepted, row.received, row.eof,
                    row.reply, row.kernelStamp);
#else
        std::printf("%u,%u,%lld,%lld,%lld,%lld\n", i, row.port, row.accepted, row.received, row.eof, row.reply);
#endif
    }
    require(!std::ferror(stdout) && std::fflush(stdout) == 0, "failed to save timings");
}

unsigned number(const std::string& text, unsigned max) {
    require(!text.empty() && text.size() <= 7 && text.find_first_not_of("0123456789") == std::string::npos,
            "expected an unsigned integer");
    const auto value = std::stoul(text);
    require(value && value <= max, "argument out of range");
    return static_cast<unsigned>(value);
}
}

int main(int argc, char** argv) {
    try {
        require(argc == 3, "expected an inherited listener descriptor and a frame count");
        run(static_cast<int>(number(argv[1], 1048576)), number(argv[2], 20000));
    } catch (const std::exception& error) {
        std::fprintf(stderr, "%s\n", error.what());
        return 1;
    }
}
