//仅链接进fluxgate_trace。在本机隔离场景记录套接字时刻，不检查TCP载荷。
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

namespace {

long long nowNs() {
    timespec value{};
    ::clock_gettime(CLOCK_MONOTONIC, &value);
    return value.tv_sec * 1000000000LL + value.tv_nsec;
}

struct Sample {
    unsigned endpoint; //客户端所在子网编号1至8，或后端服务端口29001至29016。
    unsigned port;     //连接发起侧的临时端口。
    long long opened;
    long long read;
    long long sent;
};

//隔离实验固定使用四线程多监听。接入、连接后端、收发均在同一线程，线程退出才写文件。
struct Trace {
    const char* directory = std::getenv("FLUXGATE_TEST_TRACE");
    long long start = 0;
    //10万条长连接约20万个fd。正式窗口最多5120条短连接，每条有两个端点。
    static constexpr int fdLimit = 262144;
    static constexpr unsigned capacity = 16384;
    std::uint16_t slots[fdLimit]{};
    Sample records[capacity + 1]{};
    unsigned count = 0;
    bool overflow = false;

    Trace() {
        const char* since = std::getenv("FLUXGATE_TEST_START_NS");
        if (since) {
            start = std::strtoll(since, nullptr, 10);
        }
    }

    ~Trace() {
        if (!directory || (!count && !overflow)) {
            return;
        }
        char name[4096];
        const int size = std::snprintf(name, sizeof(name), "%s/gateway-%ld.csv", directory, ::syscall(SYS_gettid));
        auto* out = size > 0 && static_cast<std::size_t>(size) < sizeof(name) ? std::fopen(name, "wx") : nullptr;
        if (!out) {
            std::perror("gateway trace");
            std::abort();
        }
        for (unsigned i = 1; i <= count; ++i) {
            const Sample& row = records[i];
            std::fprintf(out, "%u,%u,%lld,%lld,%lld\n", row.endpoint, row.port, row.opened, row.read, row.sent);
        }
        if (std::fclose(out) || overflow) {
            std::fprintf(stderr, "incomplete gateway trace\n");
            std::abort();
        }
    }

    void open(int fd, unsigned endpoint, unsigned port, long long timestamp) {
        if (fd >= fdLimit || count == capacity) {
            overflow = true;
            return;
        }
        //复用相同fd时只替换索引，之前那条连接的时刻仍可由离线程序核对。
        records[++count] = {endpoint, port, timestamp, 0, 0};
        slots[fd] = static_cast<std::uint16_t>(count);
    }

    Sample* find(int fd) {
        return fd >= 0 && fd < fdLimit && slots[fd] ? &records[slots[fd]] : nullptr;
    }
};

thread_local Trace trace;

}

extern "C" int __real_accept4(int, sockaddr*, socklen_t*, int);
extern "C" int __real_connect(int, const sockaddr*, socklen_t);
extern "C" ssize_t __real_recv(int, void*, std::size_t, int);
extern "C" ssize_t __real_send(int, const void*, std::size_t, int);

extern "C" int __wrap_accept4(int listener, sockaddr* address, socklen_t* length, int flags) {
    const int fd = __real_accept4(listener, address, length, flags);
    if (fd >= 0 && address && length && *length >= sizeof(sockaddr_in) && address->sa_family == AF_INET) {
        const auto now = nowNs();
        const auto* peer = reinterpret_cast<const sockaddr_in*>(address);
        const auto ip = ntohl(peer->sin_addr.s_addr);
        const unsigned source = (ip >> 8U) & 255U;
        if (trace.directory && now >= trace.start && (ip & 0xffff00ffU) == 0x0a490002U &&
            source >= 1 && source <= 8) {
            trace.open(fd, source, ntohs(peer->sin_port), now);
        }
    }
    return fd;
}

extern "C" int __wrap_connect(int fd, const sockaddr* address, socklen_t length) {
    const int rc = __real_connect(fd, address, length);
    const int saved = errno;
    if ((rc == 0 || saved == EINPROGRESS) && length >= sizeof(sockaddr_in) && address->sa_family == AF_INET) {
        const auto now = nowNs();
        const auto* peer = reinterpret_cast<const sockaddr_in*>(address);
        const unsigned port = ntohs(peer->sin_port);
        if (trace.directory && now >= trace.start && ntohl(peer->sin_addr.s_addr) == 0x0a490902U &&
            port >= 29001 && port <= 29016) {
            sockaddr_in local{};
            socklen_t size = sizeof(local);
            if (::getsockname(fd, reinterpret_cast<sockaddr*>(&local), &size) == 0) {
                trace.open(fd, port, ntohs(local.sin_port), now);
            }
        }
    }
    errno = saved; //非阻塞建连的EINPROGRESS必须原样传回。
    return rc;
}

extern "C" ssize_t __wrap_recv(int fd, void* data, std::size_t length, int flags) {
    const auto rc = __real_recv(fd, data, length, flags);
    if (rc > 0 && !(flags & MSG_PEEK)) {
        auto* row = trace.find(fd);
        if (row && !row->read) {
            row->read = nowNs();
        }
    }
    return rc;
}

extern "C" ssize_t __wrap_send(int fd, const void* data, std::size_t length, int flags) {
    auto* row = trace.find(fd);
    //在成功的send调用之前取时刻，避免另一个进程先收到数据而产生负间隔。
    const auto start = row && !row->sent ? nowNs() : 0;
    const auto rc = __real_send(fd, data, length, flags);
    if (rc > 0 && start) {
        row->sent = start;
    }
    return rc;
}
