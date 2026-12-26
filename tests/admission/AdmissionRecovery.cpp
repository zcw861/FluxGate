//接入故障只在本测试进程注入。启动真实的回环监听和工作线程，核对失败后的转发与回收。
#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <iostream>
#include <memory>
#include <new>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <utility>
#include "admission/ClientAcceptor.h"
#include "backend/BackendPool.h"
#include "base/UniqueFd.h"
#include "net/Net.h"
#include "worker/Worker.h"

namespace {
//仅在指定监听首次注册成功后启用，运行中的Worker会依次遇到两次可恢复故障。
std::atomic<int> retryListener{-1};
std::atomic<int> registrationFailures{0};
//在已有连接转发成功后，对下一条新会话的客户端或上游注册注入一次错误。
std::atomic<int> failedSide{-1};
//仅在指定新会话的两个端点都注册后，令该Worker下一次内存分配失败。
std::atomic<bool> failTimerAllocation{false};
std::atomic<int> registrationError{0};
std::atomic<int> watchedListener{-1};
std::atomic<int> detachments{0};
//只对新会话的第一个或第二个初始缓冲注入一次失败，不消耗进程的实际可用内存。
std::atomic<std::size_t> bufferBytes{0};
std::atomic<int> failBufferAt{0};
//在当前线程指定第几次分配失败，避免影响主线程和其他连接。
thread_local int failAllocationAt = 0;
std::atomic<int> allocationFailures{0};
std::atomic<in_port_t> watchedUpstreamPort{0};
std::atomic<int> failAfterConnect{0};
}

#if defined(__LP64__)
extern "C" void* __real__Znwm(std::size_t);
extern "C" void* __wrap__Znwm(std::size_t bytes) {
    const auto allocate = __real__Znwm;
#else
extern "C" void* __real__Znwj(std::size_t);
extern "C" void* __wrap__Znwj(std::size_t bytes) {
    const auto allocate = __real__Znwj;
#endif
    if (failAllocationAt > 0 && --failAllocationAt == 0) {
        ++allocationFailures;
        throw std::bad_alloc();
    }
    return allocate(bytes);
}

extern "C" int __real_connect(int fd, const sockaddr* address, socklen_t length);

extern "C" int __wrap_connect(int fd, const sockaddr* address, socklen_t length) {
    if (address && length >= sizeof(sockaddr_in) && address->sa_family == AF_INET) {
        auto port = reinterpret_cast<const sockaddr_in*>(address)->sin_port;
        if (port && watchedUpstreamPort.compare_exchange_strong(port, 0)) {
            const int allocation = failAfterConnect.load();
            if (allocation == 0) {
                errno = ENOMEM;
                return -1;
            }
            //上游已拨出才注入新会话或索引分配故障，避免依赖标准库生成错误文本的方式。
            const int result = __real_connect(fd, address, length);
            if (result == 0 || errno == EINPROGRESS) {
                failAllocationAt = allocation;
            }
            return result;
        }
    }
    return __real_connect(fd, address, length);
}

#if defined(__LP64__)
extern "C" void* __real__Znam(std::size_t);
extern "C" void* __wrap__Znam(std::size_t bytes) {
    const auto allocate = __real__Znam;
#else
extern "C" void* __real__Znaj(std::size_t);
extern "C" void* __wrap__Znaj(std::size_t bytes) {
    const auto allocate = __real__Znaj;
#endif
    if (bytes == bufferBytes && failBufferAt > 0 && failBufferAt.fetch_sub(1) == 1) {
        throw std::bad_alloc();
    }
    return allocate(bytes);
}

extern "C" int __real_epoll_ctl(int epfd, int op, int fd, epoll_event* event);

extern "C" int __wrap_epoll_ctl(int epfd, int op, int fd, epoll_event* event) {
    if (op == EPOLL_CTL_ADD && fd == retryListener.load() && registrationFailures.load() < 2) {
        errno = registrationFailures.fetch_add(1) == 0 ? ENOMEM : ENOSPC;
        return -1;
    }
    if (op == EPOLL_CTL_ADD && event && event->data.u64 > 1) {
        auto side = static_cast<int>(event->data.u64 & 1U);
        if (failedSide.compare_exchange_strong(side, -1)) {
            errno = registrationError.load();
            return -1;
        }
        if ((event->data.u64 & 1U) && failTimerAllocation.exchange(false)) {
            const int result = __real_epoll_ctl(epfd, op, fd, event);
            if (result == 0) {
                failAllocationAt = 1;
            }
            return result;
        }
    }
    if (op == EPOLL_CTL_DEL && fd == watchedListener.load()) {
        ++detachments;
    }
    return __real_epoll_ctl(epfd, op, fd, event);
}

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

//实测来源表的顺序链表和地址索引在分配失败时的回收。allocation为0时只验证配置满表。
void testSourceMemoryPressure(bool observe, int allocation) {
    using namespace fluxgate;
    AppConfig config;
    config.sourceMaxConnections = 1;
    config.sourceTableCapacity = 1;
    config.admissionObserveOnly = observe;
    Metrics metrics;
    ConnectionBudget budget(1);
    AdmissionBackoff backoff;
    ClientAcceptor acceptor(config, metrics, budget, backoff, true);
    UniqueFd listener(createListenSocket("127.0.0.1", 0, 8));
    sockaddr_in address{};
    socklen_t length = sizeof(address);
    require(::getsockname(listener.get(), reinterpret_cast<sockaddr*>(&address), &length) == 0,
            "missing source test listener");
    const auto connectFrom = [&](const char* host) {
        UniqueFd peer(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
        sockaddr_in source{};
        source.sin_family = AF_INET;
        require(::inet_pton(AF_INET, host, &source.sin_addr) == 1 &&
                    ::bind(peer.get(), reinterpret_cast<sockaddr*>(&source), sizeof(source)) == 0 &&
                    ::connect(peer.get(), reinterpret_cast<sockaddr*>(&address), length) == 0,
                "could not connect from test source");
        return peer;
    };
    if (allocation) {
        auto first = connectFrom("127.0.0.1");
        ClientConnection failed;
        failAllocationAt = allocation;
        const auto result = acceptor.acceptOne(listener.get(), failed);
        require(failAllocationAt == 0, "source entry allocation fault was not injected");
        require(result == AcceptResult::Stop && backoff.active(), "source allocation did not pause admission");
        const auto report = metrics.snapshot();
        require(report.find("rejected_resource_exhaustion=1 ") != std::string::npos &&
                    report.find("observed_source_table=0 ") != std::string::npos &&
                    report.find("rejected_source_table=0 ") != std::string::npos,
                "memory exhaustion was counted as configured source capacity");
        //推进测试时钟到截止时刻，不依赖线程调度或固定时长的睡眠。
        backoff.deadline([] { return AdmissionBackoff::Clock::time_point::max(); });
    }
    require(budget.unused() && !backoff.active(), "failed source setup retained admission capacity");
    {
        auto peer = connectFrom("127.0.0.1");
        ClientConnection client;
        require(acceptor.acceptOne(listener.get(), client) == AcceptResult::Ready && client.sourcePermit,
                "a new source could not be admitted after recovery");
    }
    {
        auto peer = connectFrom("127.0.0.2");
        ClientConnection client;
        const auto result = acceptor.acceptOne(listener.get(), client);
        require(result == (observe ? AcceptResult::Ready : AcceptResult::Skip) && !backoff.active(),
                "configured source capacity triggered resource protection");
        const auto report = metrics.snapshot();
        require(report.find(observe ? "observed_source_table=1 " : "rejected_source_table=1 ") != std::string::npos,
                "full source table lost its policy counter");
    }
    require(budget.unused(), "source table checks leaked global permits");
}

sockaddr_in loopbackAddress(int fd) {
    sockaddr_in value{};
    socklen_t length = sizeof(value);
    require(::getsockname(fd, reinterpret_cast<sockaddr*>(&value), &length) == 0, "getsockname failed");
    return value;
}

fluxgate::UniqueFd connectLoopback(const sockaddr_in& address) {
    fluxgate::UniqueFd peer(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
    require(::connect(peer.get(), reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0,
            "client connect failed");
    return peer;
}

fluxgate::UniqueFd acceptUpstream(int fd) {
    pollfd ready{fd, POLLIN, 0};
    require(::poll(&ready, 1, 2500) == 1, "listener did not recover");
    fluxgate::UniqueFd upstream(::accept4(fd, nullptr, nullptr, SOCK_CLOEXEC));
    require(upstream.valid(), "upstream accept failed");
    return upstream;
}

char receiveByte(const fluxgate::UniqueFd& target) {
    pollfd ready{target.get(), POLLIN, 0};
    require(::poll(&ready, 1, 2000) == 1, "session did not become readable within the timeout");
    //就绪也可能是对端关闭。只有实际读到一个字节才算成功，不能在超时检查后再次阻塞。
    char value{};
    require(::recv(target.get(), &value, 1, MSG_DONTWAIT) == 1, "ready session did not deliver a byte");
    return value;
}

void requireEndOfStream(const fluxgate::UniqueFd& target, const char* message) {
    //对端发FIN时可读，仍需确认读到EOF。错误事件或意外数据都不能当成正常回收。
    pollfd ready{target.get(), POLLIN, 0};
    char byte{};
    require(::poll(&ready, 1, 2000) == 1 && ::recv(target.get(), &byte, 1, MSG_DONTWAIT) == 0, message);
}

void transferByte(const fluxgate::UniqueFd& source, const fluxgate::UniqueFd& target, char expected) {
    require(::send(source.get(), &expected, 1, MSG_NOSIGNAL) == 1 && receiveByte(target) == expected,
            "session did not forward the expected byte");
}

//两个独立回环端口让客户端确定落在哪个工作线程，共用同一份接入策略和暂停期限。
void testSharedPauseWhileForwarding() {
    using namespace fluxgate;
    AppConfig config;
    config.maxConnecting = 4;
    UniqueFd backend(createListenSocket("127.0.0.1", 0, 16));
    BackendPool pool({{"test", "127.0.0.1", ntohs(loopbackAddress(backend.get()).sin_port), 1U}});
    Metrics metrics(2);
    ConnectionBudget budget(4), dialing(4);
    BufferBudget buffers(8 * config.initialBufferBytes());
    AdmissionBackoff backoff;
    ClientAcceptor acceptor(config, metrics, budget, backoff, true);
    sockaddr_in addresses[2];
    UniqueFd peers[2], upstreams[2];
    std::unique_ptr<Worker> workers[2];
    for (std::size_t i = 0; i < 2; ++i) {
        UniqueFd listener(createListenSocket("127.0.0.1", 0, 16));
        addresses[i] = loopbackAddress(listener.get());
        workers[i].reset(new Worker(i, config, pool, metrics, backoff, dialing, buffers,
                                    std::move(listener), &acceptor));
        workers[i]->start();
        peers[i] = connectLoopback(addresses[i]);
        upstreams[i] = acceptUpstream(backend.get());
        transferByte(peers[i], upstreams[i], 'a');
    }

    //将测试截止时间放到足够远，保证即使进程一度被调度出去，收发也确实在暂停内完成。
    //到期测试由testBackoffExpiry与真实100毫秒监听重试覆盖，这里不靠睡眠猜测事件顺序。
    backoff.pause(AdmissionBackoff::Clock::now() + std::chrono::seconds(30));
    UniqueFd queued[] = {connectLoopback(addresses[0]), connectLoopback(addresses[1])};
    for (std::size_t i = 0; i < 2; ++i) {
        transferByte(peers[i], upstreams[i], 'b');
        transferByte(upstreams[i], peers[i], 'c');
    }
    pollfd pending{backend.get(), POLLIN, 0};
    require(backoff.active() && ::poll(&pending, 1, 0) == 0 && budget.inUse() == 2 &&
                metrics.snapshot().find("accepted=2 ") == 0,
            "a worker admitted a client or dialed the backend during a shared pause");

    //直接推进测试读钟，再唤醒两条事件循环。只靠已有的监听积压恢复接入。
    backoff.deadline([] { return AdmissionBackoff::Clock::time_point::max(); });
    for (auto& worker : workers) {
        worker->wake();
    }
    UniqueFd recovered[] = {acceptUpstream(backend.get()), acceptUpstream(backend.get())};
    //两条后端连接的到达顺序不确定，分别发送标记，再核对回复只回到正确的客户端。
    require(::send(queued[0].get(), "x", 1, MSG_NOSIGNAL) == 1 &&
                ::send(queued[1].get(), "y", 1, MSG_NOSIGNAL) == 1, "queued client was lost");
    unsigned seen = 0;
    for (auto& connection : recovered) {
        const char value = receiveByte(connection);
        require(value == 'x' || value == 'y', "invalid request on a recovered connection");
        const unsigned slot = value == 'x' ? 0U : 1U;
        seen |= 1U << slot;
        transferByte(connection, queued[slot], value);
    }
    require(seen == 3 && metrics.snapshot().find("accepted=4 ") == 0,
            "queued connections were not admitted exactly once");
    for (auto& worker : workers) {
        worker->stop();
        worker->join();
    }
    require(budget.unused() && dialing.unused() && buffers.inUse() == 0 &&
                pool.routing()->backends.front().backend->activeConnections() == 0,
            "shared pause leaked permits, buffers or upstream leases");
}

enum class RecoveryFault { Listener, Client, Upstream, FirstBuffer, SecondBuffer, Connect, Session, Index, Timer };

void testSessionRecovery(RecoveryFault fault, int error = 0) {
    using namespace fluxgate;
    const auto endpoint = resolveTcpEndpoint("127.0.0.1", 0);
    UniqueFd backend(createListenSocket(endpoint, 16));
    auto listeners = createWorkerListeners(endpoint, 1, 16, 0);
    const auto address = loopbackAddress(listeners.front().get());
    AppConfig config;
    config.maxConnecting = 2;
    BackendPool pool({{"test", "127.0.0.1", ntohs(loopbackAddress(backend.get()).sin_port), 1U}});
    Metrics metrics(1);
    ConnectionBudget budget(2), dialing(2);
    BufferBudget buffers(4 * config.initialBufferBytes());
    AdmissionBackoff backoff;
    ClientAcceptor acceptor(config, metrics, budget, backoff, true);
    const int listener = listeners.front().get();
    Worker worker(0, config, pool, metrics, backoff, dialing, buffers, std::move(listeners.front()), &acceptor);
    worker.start();
    auto first = connectLoopback(address);
    auto upstream = acceptUpstream(backend.get());
    transferByte(first, upstream, 'a');
    allocationFailures = 0;
    const bool retryRegistration = fault == RecoveryFault::Listener;
    const bool connectError = fault == RecoveryFault::Connect;
    const bool timer = fault == RecoveryFault::Timer;
    const int allocation = fault == RecoveryFault::Session ? 1 : (fault == RecoveryFault::Index ? 2 : 0);
    const int buffer = fault == RecoveryFault::FirstBuffer ? 1 : (fault == RecoveryFault::SecondBuffer ? 2 : 0);
    if (retryRegistration) {
        registrationFailures.store(0);
        retryListener.store(listener);
        backoff.pause();
        worker.wake();
    } else {
        detachments = 0;
        watchedListener = listener;
        registrationError = error;
        failedSide = fault == RecoveryFault::Client ? 0 : (fault == RecoveryFault::Upstream ? 1 : -1);
        if (connectError || allocation) {
            failAfterConnect = allocation;
            watchedUpstreamPort = loopbackAddress(backend.get()).sin_port;
        }
        bufferBytes = config.initialBufferBytes();
        failBufferAt = buffer;
        //保留首条已连通的会话，第二条注册时触发堆扩容，失败后第一条仍须可用。
        failTimerAllocation.store(timer);
        auto failed = connectLoopback(address);
        if (!connectError) {
            //保留后端这一侧直到网关主动关闭，避免测试自己先关闭后端而掩盖未释放的端点。
            auto failedUpstream = acceptUpstream(backend.get());
            requireEndOfStream(failedUpstream, "failed session did not release its upstream");
        }
        requireEndOfStream(failed, "failed session did not release its client");
        if (timer) {
            //堆扩容失败不得破坏先前会话。先验证旧连接，再尝试接入下一条。
            transferByte(upstream, first, 'b');
        }
    }
    auto next = connectLoopback(address);
    auto second = acceptUpstream(backend.get());
    retryListener.store(-1);
    watchedListener = -1;
    //收到后端连接还不能证明会话初始化成功，恢复后的新连接也必须实际完成收发。
    transferByte(second, next, 'r');
    if (retryRegistration) {
        require(registrationFailures == 2, "listener did not retry registration");
    } else if (connectError) {
        const auto report = metrics.snapshot();
        require(watchedUpstreamPort == 0 && detachments == 1,
                "missing backoff while reporting a failed connection");
        require(report.find("rejected_resource_exhaustion=1 ") != std::string::npos &&
                    report.find("connect_failures=1 ") != std::string::npos &&
                    pool.routing()->backends.front().backend->failedConnections() == 0,
                "local memory failure marked the backend as faulty");
    } else {
        const int expected = buffer || allocation || timer || error == ENOMEM || error == ENOSPC ? 1 : 0;
        require(failedSide == -1 && failBufferAt == 0 && watchedUpstreamPort == 0 &&
                    !failTimerAllocation && allocationFailures == (allocation || timer ? 1 : 0),
                "session fault was not injected");
        require(detachments == expected, "unexpected session setup backoff");
        const auto report = metrics.snapshot();
        require(report.find("rejected_session_setup=1 ") != std::string::npos &&
                    report.find("connect_failures=0 ") != std::string::npos,
                "registration failure was attributed to the backend");
    }
    transferByte(first, upstream, 's');
    worker.stop();
    worker.join();
    require(budget.unused() && dialing.unused() && buffers.inUse() == 0 &&
                pool.routing()->backends.front().backend->activeConnections() == 0,
            "registration recovery leaked permits, buffers or upstream leases");
}

}

int main() {
    try {
        for (bool observe : {true, false}) {
            testSourceMemoryPressure(observe, 0);
            testSourceMemoryPressure(observe, 1);
            testSourceMemoryPressure(observe, 2);
        }
        testSharedPauseWhileForwarding();
        testSessionRecovery(RecoveryFault::Listener);
        testSessionRecovery(RecoveryFault::Client, ENOMEM);
        testSessionRecovery(RecoveryFault::Upstream, ENOSPC);
        testSessionRecovery(RecoveryFault::Upstream, EINVAL);
        testSessionRecovery(RecoveryFault::FirstBuffer);
        testSessionRecovery(RecoveryFault::SecondBuffer);
        testSessionRecovery(RecoveryFault::Connect);
        testSessionRecovery(RecoveryFault::Session);
        testSessionRecovery(RecoveryFault::Index);
        testSessionRecovery(RecoveryFault::Timer);
    } catch (const std::exception& error) {
        std::cerr << "admission recovery failure: " << error.what() << '\n';
        return 1;
    }
    return 0;
}
