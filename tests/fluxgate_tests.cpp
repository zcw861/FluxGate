//fluxgate_tests.cpp 验证配置、节点选择、并发队列与会话资源管理。
#include <atomic>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <memory>
#include <new>
#include <netinet/tcp.h>
#include <poll.h>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <thread>
#include <utility>
#include <vector>
#include "admission/ClientAcceptor.h"
#include "admission/ClientDispatcher.h"
#include "admission/DispatchHistory.h"
#include "admission/SourceTable.h"
#include "admission/TokenBucket.h"
#include "backend/BackendPool.h"
#include "backend/HealthChecker.h"
#include "config/Config.h"
#include "net/Net.h"
#include "session/ByteBuffer.h"
#include "session/ProxySession.h"
#include "worker/AdmissionBatch.h"
#include "worker/SpscQueue.h"
#include "worker/Worker.h"

namespace {
thread_local bool failNextWrite = false;
thread_local int failListenAt = 0;
thread_local int groupFds[2] = {-1, -1};
//仅在指定监听首次注册成功后启用，运行中的Worker会依次遇到两次可恢复故障。
std::atomic<int> retryListener{-1};
std::atomic<int> registrationFailures{0};
//在已有连接转发成功后，对下一条新会话的客户端或上游注册注入一次错误。
std::atomic<int> failedSide{-1};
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
    }
    if (op == EPOLL_CTL_DEL && fd == watchedListener.load()) {
        ++detachments;
    }
    return __real_epoll_ctl(epfd, op, fd, event);
}

extern "C" int __real_listen(int fd, int backlog);

//只在测试线程内让第二个listen失败，同时记录已监听和未监听的fd以核对回收。
extern "C" int __wrap_listen(int fd, int backlog) {
    if (failListenAt > 0) {
        groupFds[--failListenAt] = fd;
        if (failListenAt == 0) {
            errno = EADDRINUSE;
            return -1;
        }
    }
    return __real_listen(fd, backlog);
}

extern "C" ssize_t __real_write(int fd, const void* data, std::size_t size);

//仅测试程序模拟一次生产者写通知失败。
extern "C" ssize_t __wrap_write(int fd, const void* data, std::size_t size) {
    if (failNextWrite) {
        failNextWrite = false;
        errno = EIO;
        return -1;
    }
    return __real_write(fd, data, size);
}

namespace {

//极简断言辅助函数：失败时抛异常，由 main 统一输出并返回非零状态。
void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

//验证INI中服务端、健康检查和后端字段均被正确读取。
void testConfigParser() {
    const std::string path = std::string(FLUXGATE_SOURCE_DIR) + "/tests/test.conf";
    const fluxgate::AppConfig config = fluxgate::ConfigLoader::load(path);
    require(config.listenHost == "127.0.0.1", "listen host was not parsed");
    require(config.listenPort == 18080, "listen port was not parsed");
    require(config.latencySampleInterval == 64, "latency sample interval was not parsed");
    require(config.managementPort == 0, "management should be opt-in for older configurations");
    require(config.deferAcceptSeconds == 0, "deferred accept should be opt-in for older configurations");
    require(config.workers == 2U, "worker count was not parsed");
    require(config.maxConnections == 4096U && config.pendingPerWorker == 1024U,
            "existing configurations did not get admission defaults");
    require(config.bufferSize == 8192U, "buffer size was not parsed");
    require(config.dispatchWaitUs == 0 && !config.adaptiveBatch, "legacy scheduling defaults changed");
    require(config.bufferInitialSize == 0 && config.initialBufferBytes() == config.bufferSize &&
                config.bufferBudgetBytes == 0 && config.sessionCachePerWorker == 0,
            "existing configurations must retain fixed buffers and disabled caching");
    require(config.shutdownTimeoutMs == 5000, "missing shutdown timeout did not use the default");
    require(config.healthCheckFailureThreshold == 3U, "health failure threshold was not parsed");
    require(config.healthCheckSuccessThreshold == 2U, "health success threshold was not parsed");
    require(config.healthCheckMaxInFlight == 4U, "health probe concurrency default was not applied");
    require(config.backends.size() == 2U, "backend count was not parsed");
    require(config.backends[1].name == "second", "backend name was not parsed");
    require(config.backends[1].weight == 2U, "backend weight was not parsed");
}

void testAutomaticWorkersAndBackendOrder() {
    const std::string path = std::string(FLUXGATE_SOURCE_DIR) + "/tests/auto-workers.conf";
    const fluxgate::AppConfig config = fluxgate::ConfigLoader::load(path);
    require(config.workers >= 1 && config.workers <= 128, "automatic worker count out of range");
    require(config.deferAcceptSeconds == 1, "deferred accept configuration was not parsed");
    require(config.latencySampleInterval == 0, "sampling must be disabled by default");
    const fluxgate::BackendPool pool(config.backends);
    const auto routing = pool.routing();
    const auto& backends = routing->backends;
    require(backends[0].backend->name() == "first" && backends[1].backend->name() == "second" &&
                backends[2].backend->name() == "third",
            "backend resolution changed configuration order");
}

void testBackendResolutionError() {
    const std::vector<fluxgate::BackendConfig> configs = {
        {"first", "localhost", 19001, 1U},
        {"bad", std::string(64, 'x') + ".invalid", 19002, 1U},
    };
    try {
        fluxgate::BackendPool pool(configs);
    } catch (const std::runtime_error& error) {
        require(std::string(error.what()).find("getaddrinfo failed") != std::string::npos,
                "backend resolution did not report its error");
        return;
    }
    throw std::runtime_error("backend pool accepted an invalid hostname");
}

void testQueueOwnership() {
    fluxgate::SpscQueue<std::unique_ptr<int> > queue(2);
    std::unique_ptr<int> output;
    require(queue.empty() && !queue.tryPop(output), "an empty queue returned an entry");
    require(queue.tryPush(std::unique_ptr<int>(new int(1))), "first entry was rejected");
    require(queue.tryPush(std::unique_ptr<int>(new int(2))), "second entry was rejected");
    require(queue.sizeEstimate() == 2, "full queue size estimate was not two");
    std::unique_ptr<int> third(new int(3));
    require(!queue.tryPush(std::move(third)) && third, "full queue consumed a rejected entry");
    require(queue.tryPop(output) && *output == 1, "unexpected first entry");
    require(queue.tryPush(std::move(third)) && !third, "queue did not reuse the freed slot");
    require(queue.sizeEstimate() == 2, "queue size estimate broke after wraparound");
    require(queue.tryPop(output) && *output == 2, "unexpected second entry");
    require(queue.tryPop(output) && *output == 3, "unexpected entry after wraparound");
    require(queue.empty() && !queue.tryPop(output), "queue did not become empty");
}

void testConcurrentQueue() {
    fluxgate::SpscQueue<std::size_t> queue(31);
    const std::size_t count = 50000;
    std::atomic<bool> cancelled(false);
    std::thread producer([&]() {
        for (std::size_t i = 0; i < count && !cancelled.load(); ++i) {
            while (!queue.tryPush(std::size_t(i))) {
                if (cancelled.load()) {
                    return;
                }
                std::this_thread::yield();
            }
        }
    });

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    std::size_t received = 0;
    while (received < count && std::chrono::steady_clock::now() < deadline) {
        std::size_t value = 0;
        if (!queue.tryPop(value)) {
            std::this_thread::yield();
            continue;
        }
        if (value != received) {
            break;
        }
        ++received;
    }
    cancelled.store(true);
    producer.join();
    require(received == count, "concurrent queue lost or reordered entries");
}

void testConnectionBudgetOwnership() {
    fluxgate::ConnectionBudget budget(2);
    fluxgate::SpscQueue<fluxgate::ClientConnection> pending(1);
    fluxgate::ClientConnection first{budget.tryAcquire(), fluxgate::UniqueFd(), "first"};
    fluxgate::ClientConnection second{budget.tryAcquire(), fluxgate::UniqueFd(), "second"};
    require(first.permit && second.permit && !budget.tryAcquire(), "budget allowed over-admission");
    require(pending.tryPush(std::move(first)) && !first.permit, "queue did not take the permit");
    require(!pending.tryPush(std::move(second)) && second.permit, "full queue consumed a permit");

    fluxgate::ClientConnection client;
    require(pending.tryPop(client) && client.permit && budget.inUse() == 2, "dequeue released a live permit");
    second = std::move(client);
    require(second.permit && !client.permit && budget.inUse() == 1, "move assignment leaked or duplicated a permit");
    second = fluxgate::ClientConnection();
    require(budget.inUse() == 0 && budget.tryAcquire(), "released permit was not reusable");
}

void testSourceTable() {
    using namespace std::chrono;
    fluxgate::SourceTable table(2, seconds(5), 1, 1);
    const auto start = steady_clock::time_point{};
    sockaddr_storage address{};
    auto& v4 = reinterpret_cast<sockaddr_in&>(address);
    v4.sin_family = AF_INET;
    v4.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    auto* first = table.lookup(address, start);
    require(first && first->rate.take(start), "initial source not recorded");
    v4.sin_port = htons(9000);
    require(table.lookup(address, start) == first, "source port changed quota");
    sockaddr_storage other{};
    auto& v6 = reinterpret_cast<sockaddr_in6&>(other);
    v6.sin6_family = AF_INET6;
    require(::inet_pton(AF_INET6, "::ffff:127.0.0.1", &v6.sin6_addr) == 1 &&
            table.lookup(other, start) == first, "mapped address created second bucket");
    v6.sin6_addr = in6addr_loopback;
    require(table.lookup(other, start) != nullptr, "second source missing");
    v6.sin6_scope_id = 2;
    require(!table.lookup(other, start), "capacity or IPv6 scope ignored");
    require(table.lookup(address, start + seconds(4)) == first, "existing source displaced");
    require(table.lookup(other, start + seconds(5)) != nullptr, "expired source not reclaimed");
    require(table.lookup(address, start + seconds(5)) == first, "recently used source dropped");
    auto permit = first->clients.tryAcquire();
    require(table.lookup(address, start + seconds(11)) == first && first->clients.inUse() == 1,
            "source expired with an active client");
    permit.reset();
    require(first->clients.unused(), "source slot not released");
}

void testTokenBucket() {
    using namespace std::chrono;
    fluxgate::TokenBucket bucket(4, 2);
    const auto start = steady_clock::time_point{};
    require(bucket.take(start) && bucket.take(start) && !bucket.take(start), "incorrect initial burst");
    require(!bucket.take(start + milliseconds(249)) && bucket.take(start + milliseconds(250)),
            "fractional refill lost");
    fluxgate::TokenBucket fast(1000000, 1);
    require(fast.take(start) && fast.take(start + hours(48)) && !fast.take(start + hours(48)),
            "idle refill exceeded capacity");
}

void testLatencySampling() {
    fluxgate::LatencySampler disabled(0), all(1), sparse(64, 1234U), replay(64, 1234U);
    fluxgate::SpscQueue<fluxgate::ClientConnection> queue(1);
    fluxgate::ClientConnection output;
    for (int group = 0; group < 8; ++group) {
        int samples = 0;
        for (int i = 0; i < 64; ++i) {
            require(!disabled.next() && all.next(), "unexpected sampling mode");
            fluxgate::ClientConnection client;
            const bool selected = sparse.next();
            require(selected == replay.next(), "seeded sampling sequence changed on replay");
            client.latencySampled = selected;
            if (selected) {
                client.dispatchedAt = std::chrono::steady_clock::now();
                ++samples;
            }
            require(queue.tryPush(std::move(client)) && queue.tryPop(output) && output.sampled() == selected,
                    "queue reused a stale sample or lost a timestamp");
        }
        require(samples == 1, "sampling must select one connection per complete group");
    }
}

void testLatencyHistogram() {
    fluxgate::Metrics metrics(2);
    auto& histogram = metrics.forwardingCounters(0).queueWait;
    const auto& bounds = fluxgate::LatencyHistogram::boundsNs();
    require(histogram.snapshot().cumulative.back() == 0, "unexpected initial samples");
    std::uint64_t sum = 0;
    histogram.observe(std::chrono::nanoseconds(0));
    for (const auto limit : bounds) {
        histogram.observe(std::chrono::nanoseconds(limit));
        histogram.observe(std::chrono::nanoseconds(limit + 1));
        sum += 2 * limit + 1;
    }
    const auto snapshot = histogram.snapshot();
    for (std::size_t i = 0; i < bounds.size(); ++i) {
        require(snapshot.cumulative[i] == 2 * (i + 1), "incorrect inclusive histogram boundary");
    }
    require(snapshot.cumulative.back() == 2 * bounds.size() + 1 && snapshot.sumNs == static_cast<double>(sum),
            "overflow samples or total time lost");
    require(metrics.forwardingCounters(1).queueWait.snapshot().cumulative.back() == 0,
            "worker latency counters must be independent");

    //先跨分片越过uint64纳秒上限，再单独让一个分片越界。
    fluxgate::Metrics large(2, 1);
    const std::chrono::nanoseconds duration(5000000000000000000LL);
    for (std::size_t i = 0; i < 2; ++i) {
        large.forwardingCounters(i).queueWait.observe(duration);
        large.forwardingCounters(i).queueWait.observe(duration);
    }
    std::ostringstream report;
    large.writePrometheus(report);
    require(report.str().find("fluxgate_queue_wait_seconds_sum 20000000000\n") != std::string::npos,
            "aggregated duration wrapped");
    auto& single = large.forwardingCounters(0).queueWait;
    single.observe(duration);
    single.observe(duration);
    require(single.snapshot().sumNs == 2e19, "worker duration wrapped");
}

void testWarningBatch() {
    using namespace std::chrono;
    fluxgate::WarningBatch batch(100);
    const auto start = steady_clock::time_point{};
    require(batch.record(start) && !batch.record(start + milliseconds(99)) &&
            batch.record(start + milliseconds(100)), "warning interval boundary failed");
    require(batch.total() == 3 && batch.suppressed() == 1 && !batch.quiet(start + milliseconds(199)) &&
            batch.quiet(start + milliseconds(200)), "warning summary lost events");
    batch.clear();
    require(!batch.active() && batch.record(start) && batch.total() == 1, "warning episode not reset");
    fluxgate::WarningBatch verbose(0);
    require(verbose.record(start) && verbose.record(start), "per-event logging disabled");
}

void testDispatchNotifications() {
    struct Target {
        bool available = true;
        unsigned signals = 0;
        std::vector<fluxgate::ClientConnection> pending;
        std::size_t pendingConnections() const { return pending.size(); }
        bool tryEnqueue(fluxgate::ClientConnection& value) {
            if (!available) {
                return false;
            }
            pending.emplace_back(std::move(value));
            return true;
        }
        void wake() { ++signals; }
    };
    fluxgate::ConnectionBudget permits(8);
    fluxgate::Metrics metrics(2, 1);
    std::vector<std::unique_ptr<Target>> targets;
    targets.emplace_back(new Target);
    targets.emplace_back(new Target);
    fluxgate::ClientDispatcher<Target> dispatcher(targets, 4, 500, metrics);
    const auto start = std::chrono::steady_clock::now();
    const auto send = [&](int elapsed) {
        fluxgate::ClientConnection client;
        client.permit = permits.tryAcquire();
        client.dispatchedAt = start + std::chrono::microseconds(elapsed);
        const auto result = dispatcher.dispatch(client);
        require(static_cast<bool>(client.permit) != result, "queue fallback changed ownership");
        return result;
    };
    require(send(0) && send(1) && send(2) && send(3), "initial dispatch failed");
    require(targets[0]->signals == 1 && targets[1]->signals == 1, "full batch not notified");
    targets[1]->pending.clear();
    require(send(500) && targets[1]->pending.size() == 1, "delayed batch not redirected");
    dispatcher.wakeWorkers();
    dispatcher.wakeWorkers();
    require(targets[0]->signals == 1 && targets[1]->signals == 2, "missing or duplicate tail signal");
    require(send(501), "partial batch failed");
    targets[1]->pending.clear();
    targets[1]->available = false;
    require(send(502) && targets[0]->pending.size() == 3, "unavailable candidate prevented fallback");
    targets[0]->available = false;
    require(!send(503) && permits.inUse() == 3, "full queues retained the rejected permit");
    dispatcher.wakeWorkers();
    std::ostringstream text;
    metrics.writePrometheus(text);
    require(text.str().find("fluxgate_dispatch_shifts_total 1\n") != std::string::npos,
            "fallback was counted as a successful shift");
    targets[0]->pending.clear();
    require(permits.unused(), "test queue retained a permit");
}

void testAdmissionBatch() {
    using fluxgate::admissionBatch;
    require(admissionBatch(2048, 0, 16) == 16 && admissionBatch(2048, 0, 17) == 32,
            "idle batch boundary");
    require(admissionBatch(2048, 1, 128) == 16 && admissionBatch(2048, 31, 128) == 16 &&
                admissionBatch(2048, 32, 128) == 8, "ready events must limit new work");
    require(admissionBatch(16, 16, 128) == 8 && admissionBatch(16, 0, 128) == 16 &&
                admissionBatch(23, 0, 128) == 23, "event cap ignored");
}

void testDispatchHistory() {
    using namespace std::chrono;
    fluxgate::DispatchHistory current, other;
    const auto start = steady_clock::now();
    for (int i = 0; i < 100; ++i) {
        current.record(start + microseconds(i));
    }
    const auto now = start + microseconds(100);
    require(current.wait(0, now) == microseconds(0) && current.wait(1, now) == microseconds(1) &&
                current.wait(64, now) == microseconds(64) && current.wait(80, now) == microseconds(64),
            "dispatch window lost FIFO ordering on wrap");
    other.record(now - microseconds(10));
    require(current.preferNext(16, other, 1, now, microseconds(16)), "missed threshold boundary");
    require(!current.preferNext(16, other, 1, now, microseconds(17)), "diverted a fresh batch");
    require(!current.preferNext(16, other, 1, now, microseconds(10)), "both queues already delayed");
    require(!current.preferNext(1, other, 1, now, microseconds(1)), "equal depth changed rotation");
    require(current.preferNext(1, other, 0, now, microseconds(1)), "stale history on an empty queue");
    //候选队头已等待较久，后64条却刚刚入队，不能把可见下界当成实际队头等待时间。
    fluxgate::DispatchHistory neighbor;
    neighbor.record(start);
    for (int i = 0; i < 64; ++i) {
        neighbor.record(now - microseconds(1));
    }
    require(!current.preferNext(80, neighbor, 65, now, microseconds(50)), "unseen old head ignored");
    require(current.preferNext(80, neighbor, 64, now, microseconds(50)), "visible fresh head ignored");
}

void testQueueTimeout() {
    for (const bool observe : {false, true}) {
        for (const bool sample : {false, true}) {
            fluxgate::BackendPool pool({{"test", "127.0.0.1", 9001, 1U}});
            pool.routing()->backends[0].backend->setHealthy(false);
            fluxgate::Metrics metrics;
            fluxgate::ConnectionBudget budget(1), sources(1), dialing(1);
            fluxgate::AdmissionBackoff backoff;
            fluxgate::AppConfig config;
            config.queueTimeoutMs = 10;
            config.admissionObserveOnly = observe;
            fluxgate::BufferBudget buffers(0);
            fluxgate::Worker worker(0, config, pool, metrics, backoff, dialing, buffers);
            int pair[2];
            require(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair) == 0, "socketpair failed");
            fluxgate::ClientConnection client{budget.tryAcquire(), fluxgate::UniqueFd(pair[0]), "expired"};
            fluxgate::UniqueFd peer(pair[1]);
            client.sourcePermit = sources.tryAcquire();
            client.latencySampled = sample;
            client.dispatchedAt = std::chrono::steady_clock::now() - std::chrono::seconds(1);
            worker.start();
            require(worker.tryEnqueue(client), "expired connection did not enter queue");
            worker.wake();
            pollfd ready{peer.get(), POLLIN, 0};
            require(::poll(&ready, 1, 3000) > 0, "queued connection not released");
            worker.stop();
            worker.join();
            const auto snapshot = metrics.snapshot();
            require(snapshot.find(observe ? "observed_queue_timeout=1" : "rejected_queue_timeout=1")
                    != std::string::npos, "wrong admission decision");
            require(snapshot.find(observe ? "rejected_no_healthy_backend=1" : "rejected_no_healthy_backend=0")
                    != std::string::npos, "unexpected backend lookup");
            require(budget.unused() && sources.unused() && dialing.unused(), "expired permit leaked");
            const auto& counters = metrics.forwardingCounters(0);
            require(counters.queueWait.snapshot().cumulative.back() == (sample ? 1U : 0U) &&
                    counters.backendSelect.snapshot().cumulative.back() == (sample && observe ? 1U : 0U),
                    "queue timing contaminated latency samples");
        }
    }
}

void testWorkerListeners() {
    const auto endpoint = fluxgate::resolveTcpEndpoint("127.0.0.1", 0);
    failListenAt = 2;
    bool failed = false;
    try {
        fluxgate::createWorkerListeners(endpoint, 3, 16, 0);
    } catch (const std::system_error& error) {
        failed = error.code().value() == EADDRINUSE;
    }
    require(failed && failListenAt == 0, "partial listen failure was not reported");
    for (int fd : groupFds) {
        require(fd >= 0 && ::fcntl(fd, F_GETFD) == -1 && errno == EBADF, "partial listener leaked");
    }

    const auto listeners = fluxgate::createWorkerListeners(endpoint, 3, 16, 1);
    require(listeners.size() == 3, "wrong listener count");
    std::uint16_t port = 0;
    for (const auto& fd : listeners) {
        sockaddr_in address{};
        socklen_t length = sizeof(address);
        require(::getsockname(fd.get(), reinterpret_cast<sockaddr*>(&address), &length) == 0 &&
                    address.sin_port && (!port || port == address.sin_port), "listeners bound different ports");
        port = address.sin_port;
        const auto enabled = [&](int level, int option) {
            int value = 0;
            socklen_t size = sizeof(value);
            return ::getsockopt(fd.get(), level, option, &value, &size) == 0 && value > 0;
        };
        require(enabled(SOL_SOCKET, SO_REUSEPORT) && enabled(SOL_SOCKET, SO_ACCEPTCONN) &&
                    enabled(IPPROTO_TCP, TCP_NODELAY) && enabled(IPPROTO_TCP, TCP_DEFER_ACCEPT),
                "worker listener options not applied");
    }
    fluxgate::UniqueFd single(fluxgate::createListenSocket(endpoint, 16));
    int reuse = 1;
    socklen_t length = sizeof(reuse);
    require(::getsockopt(single.get(), SOL_SOCKET, SO_REUSEPORT, &reuse, &length) == 0 && !reuse,
            "ordinary listener unexpectedly joined a reuse group");
}

//不同接入线程同时处理同一个来源，只能成功取得一份来源并发额度。
void testSharedSourceAdmission() {
    using namespace fluxgate;
    AppConfig config;
    config.sourceMaxConnections = 1;
    Metrics metrics;
    ConnectionBudget budget(4);
    AdmissionBackoff backoff;
    ClientAcceptor acceptor(config, metrics, budget, backoff, true);
    UniqueFd listeners[4], peers[4];
    ClientConnection clients[4];
    for (int i = 0; i < 4; ++i) {
        listeners[i].reset(createListenSocket("127.0.0.1", 0, 8));
        sockaddr_in dst{};
        socklen_t length = sizeof(dst);
        require(::getsockname(listeners[i].get(), reinterpret_cast<sockaddr*>(&dst), &length) == 0,
                "could not inspect admission listener");
        peers[i].reset(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
        require(::connect(peers[i].get(), reinterpret_cast<sockaddr*>(&dst), length) == 0, "client connect failed");
    }
    std::atomic<int> admitted{0};
    std::atomic<bool> start{false};
    std::vector<std::thread> threads;
    for (int i = 0; i < 4; ++i) {
        threads.emplace_back([&, i] {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            if (acceptor.acceptOne(listeners[i].get(), clients[i]) == AcceptResult::Ready) {
                ++admitted;
            } else {
                clients[i] = ClientConnection();
            }
        });
    }
    start.store(true, std::memory_order_release);
    for (auto& thread : threads) {
        thread.join();
    }
    require(admitted == 1 && budget.inUse() == 1, "source concurrency limit was multiplied");
    for (auto& client : clients) {
        client = ClientConnection();
    }
    require(budget.unused(), "admission leaked global permits");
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

//退避先于线程启动。在监听队列中预先放入一条或超过一批的连接。
//到期后必须自行恢复，不依赖新的连接唤醒，读空队列不计入批次额度。
void testDirectWorkerBackoff(std::size_t count) {
    using namespace fluxgate;
    AppConfig config;
    config.latencySampleInterval = 1;
    auto listeners = createWorkerListeners(resolveTcpEndpoint("127.0.0.1", 0), 1, 32, 0);
    sockaddr_in address{};
    socklen_t length = sizeof(address);
    require(::getsockname(listeners[0].get(), reinterpret_cast<sockaddr*>(&address), &length) == 0,
            "could not inspect worker listener");
    BackendPool pool({{"test", "127.0.0.1", 19001, 1U}});
    pool.routing()->backends[0].backend->setHealthy(false);
    Metrics metrics(1, 1);
    ConnectionBudget budget(1), dialing(1);
    BufferBudget buffers(0);
    AdmissionBackoff backoff;
    ClientAcceptor acceptor(config, metrics, budget, backoff, true);
    Worker worker(0, config, pool, metrics, backoff, dialing, buffers, std::move(listeners[0]), &acceptor);
    std::vector<UniqueFd> peers;
    for (std::size_t index = 0; index < count; ++index) {
        peers.emplace_back(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
        require(::connect(peers.back().get(), reinterpret_cast<sockaddr*>(&address), length) == 0,
                "direct connect failed");
    }
    backoff.pause();
    worker.start();
    pollfd ready{peers.back().get(), POLLIN, 0};
    require(::poll(&ready, 1, 2000) == 1 && !backoff.active(), "worker ignored or failed to leave backoff");
    worker.drainUntil(std::chrono::steady_clock::now() + std::chrono::seconds(1));
    worker.join();
    const auto& counters = metrics.forwardingCounters(0);
    require(budget.unused() && counters.admitted == count && counters.queueWait.snapshot().cumulative.back() == 0 &&
                counters.backendSelect.snapshot().cumulative.back() == count, "direct admission accounting failed");
    require(counters.listenerBatches >= (count + 15) / 16 && counters.listenerAttempts == count &&
                counters.listenerFullBatches == count / 16 &&
                counters.listenerDelay.snapshot().cumulative.back() == counters.listenerBatches &&
                counters.listenerWork.snapshot().cumulative.back() == counters.listenerBatches,
            "backoff or empty accept consumed a direct admission slot");
}

//直接控制读钟时刻，在读取截止值和清除之间模拟另一线程的写入，不依赖睡眠或调度顺序。
void testBackoffExpiry() {
    using namespace std::chrono;
    using Time = fluxgate::AdmissionBackoff::Clock::time_point;
    fluxgate::AdmissionBackoff backoff;
    const auto start = Time{};
    const auto first = start + milliseconds(100);
    const auto extended = first + milliseconds(50);
    unsigned reads = 0;
    const auto readEnd = [&] { ++reads; return extended; };
    require(backoff.deadline(readEnd) == Time::min() && !reads, "idle backoff read the clock");
    require(backoff.pause(start), "first backoff did not report exhaustion");
    require(backoff.deadline([&] { return start + milliseconds(49); }) == first, "backoff ended early");

    bool renewed = false;
    bool duplicateWarning = false;
    const auto retry = backoff.deadline([&] {
        if (!renewed) {
            renewed = true;
            duplicateWarning = backoff.pause(start + milliseconds(50));
        }
        return first;
    });
    require(renewed && !duplicateWarning && retry == extended, "stale expiry erased a concurrent extension");
    require(backoff.deadline([&] { return extended - milliseconds(1); }) == extended,
            "extended deadline ended early");
    require(backoff.deadline(readEnd) == Time::min() && reads == 1, "exact deadline did not expire");
    require(backoff.deadline(readEnd) == Time::min() && reads == 1, "recovered path still reads the clock");

    require(backoff.pause(extended), "fresh failure did not start a new backoff");
    const auto cleared = backoff.deadline([&] {
        const auto now = extended + milliseconds(100);
        backoff.deadline([&] { return now; });
        return now;
    });
    require(cleared == Time::min() && backoff.deadline(readEnd) == Time::min() && reads == 1,
            "concurrent expiry failed to restore idle state");
}

enum class RecoveryFault { Listener, Client, Upstream, FirstBuffer, SecondBuffer, Connect, Session, Index };

void testSessionRecovery(RecoveryFault fault, int error = 0) {
    using namespace fluxgate;
    const auto endpoint = resolveTcpEndpoint("127.0.0.1", 0);
    UniqueFd backend(createListenSocket(endpoint, 16));
    auto listeners = createWorkerListeners(endpoint, 1, 16, 0);
    const auto addressOf = [](int fd) {
        sockaddr_in value{};
        socklen_t length = sizeof(value);
        require(::getsockname(fd, reinterpret_cast<sockaddr*>(&value), &length) == 0, "getsockname failed");
        return value;
    };
    auto address = addressOf(listeners.front().get());
    const auto connectClient = [&] {
        UniqueFd peer(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
        require(::connect(peer.get(), reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0,
                "client connect failed");
        return peer;
    };
    const auto acceptBackend = [&] {
        pollfd ready{backend.get(), POLLIN, 0};
        require(::poll(&ready, 1, 2500) == 1, "listener did not recover");
        return UniqueFd(::accept4(backend.get(), nullptr, nullptr, SOCK_CLOEXEC));
    };
    AppConfig config;
    config.maxConnecting = 2;
    BackendPool pool({{"test", "127.0.0.1", ntohs(addressOf(backend.get()).sin_port), 1U}});
    Metrics metrics(1);
    ConnectionBudget budget(2), dialing(2);
    BufferBudget buffers(4 * config.initialBufferBytes());
    AdmissionBackoff backoff;
    ClientAcceptor acceptor(config, metrics, budget, backoff, true);
    const int listener = listeners.front().get();
    Worker worker(0, config, pool, metrics, backoff, dialing, buffers, std::move(listeners.front()), &acceptor);
    worker.start();
    auto first = connectClient();
    auto upstream = acceptBackend();
    require(upstream.valid(), "missing existing connection");
    allocationFailures = 0;
    const bool retryRegistration = fault == RecoveryFault::Listener;
    const bool connectError = fault == RecoveryFault::Connect;
    const int allocation = fault == RecoveryFault::Session ? 1 : (fault == RecoveryFault::Index ? 2 : 0);
    const int buffer = fault == RecoveryFault::FirstBuffer ? 1 : (fault == RecoveryFault::SecondBuffer ? 2 : 0);
    if (retryRegistration) {
        registrationFailures.store(0);
        retryListener.store(listener);
        backoff.pause();
        worker.wake();
    } else {
        //先核对真实收发，确保首条会话的两端均已注册，注入只会命中新会话。
        char byte;
        pollfd ready{upstream.get(), POLLIN, 0};
        require(::send(first.get(), "a", 1, MSG_NOSIGNAL) == 1 &&
                    ::poll(&ready, 1, 2000) == 1 && ::recv(upstream.get(), &byte, 1, 0) == 1 && byte == 'a',
                "existing session did not become ready");
        detachments = 0;
        watchedListener = listener;
        registrationError = error;
        failedSide = fault == RecoveryFault::Client ? 0 : (fault == RecoveryFault::Upstream ? 1 : -1);
        if (connectError || allocation) {
            failAfterConnect = allocation;
            watchedUpstreamPort = addressOf(backend.get()).sin_port;
        }
        bufferBytes = config.initialBufferBytes();
        failBufferAt = buffer;
        auto failed = connectClient();
        if (!connectError) {
            auto abandoned = acceptBackend();
            require(abandoned.valid(), "injected session never reached the backend");
        }
        pollfd closed{failed.get(), POLLIN, 0};
        require(::poll(&closed, 1, 2000) == 1 && ::recv(failed.get(), &byte, 1, 0) == 0,
                "failed session did not release its client");
    }
    auto next = connectClient();
    auto second = acceptBackend();
    retryListener.store(-1);
    watchedListener = -1;
    require(second.valid(), "missing recovered session");
    //收到后端连接还不能证明会话初始化成功，恢复后的新连接也必须实际完成收发。
    char response;
    pollfd recovered{next.get(), POLLIN, 0};
    require(::send(second.get(), "r", 1, MSG_NOSIGNAL) == 1 && ::poll(&recovered, 1, 2000) == 1 &&
                ::recv(next.get(), &response, 1, 0) == 1 && response == 'r',
            "recovered session did not forward the response");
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
        const int expected = buffer || allocation || error == ENOMEM || error == ENOSPC ? 1 : 0;
        require(failedSide == -1 && failBufferAt == 0 && watchedUpstreamPort == 0 &&
                    allocationFailures == (allocation ? 1 : 0),
                "session fault was not injected");
        require(detachments == expected, "unexpected session setup backoff");
        const auto report = metrics.snapshot();
        require(report.find("rejected_session_setup=1 ") != std::string::npos &&
                    report.find("connect_failures=0 ") != std::string::npos,
                "registration failure was attributed to the backend");
    }
    require(::send(first.get(), "s", 1, MSG_NOSIGNAL) == 1, "existing client disconnected");
    pollfd data{upstream.get(), POLLIN, 0};
    char value;
    require(::poll(&data, 1, 2000) == 1 && ::recv(upstream.get(), &value, 1, 0) == 1 && value == 's',
            "listener registration failure interrupted a session");
    worker.stop();
    worker.join();
    require(budget.unused() && dialing.unused() && buffers.inUse() == 0 &&
                pool.routing()->backends.front().backend->activeConnections() == 0,
            "registration recovery leaked permits, buffers or upstream leases");
}

void testWorkerAdmissionOwnership(bool adaptive) {
    fluxgate::UniqueFd listener(fluxgate::createListenSocket("127.0.0.1", 0, 16));
    sockaddr_in address{};
    socklen_t length = sizeof(address);
    require(::getsockname(listener.get(), reinterpret_cast<sockaddr*>(&address), &length) == 0,
            "could not discover backend port");
    fluxgate::BackendPool pool({{"test", "127.0.0.1", ntohs(address.sin_port), 1U}});
    fluxgate::Metrics metrics;
    fluxgate::ConnectionBudget budget(2);
    fluxgate::AdmissionBackoff backoff;
    fluxgate::AppConfig config;
    config.latencySampleInterval = 1;
    config.maxConnecting = 1;
    config.adaptiveBatch = adaptive;
    fluxgate::ConnectionBudget dialing(1);
    fluxgate::BufferBudget buffers(0);
    fluxgate::Worker worker(0, config, pool, metrics, backoff, dialing, buffers);

    int pair[2];
    require(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0,
            "socketpair failed");
    fluxgate::ClientConnection accepted{budget.tryAcquire(), fluxgate::UniqueFd(pair[0]), "test"};
    fluxgate::UniqueFd peer(pair[1]);
    const int acceptedFd = accepted.fd.get();
    accepted.latencySampled = true;
    accepted.dispatchedAt = std::chrono::steady_clock::now();
    require(!worker.tryEnqueue(accepted), "stopped worker accepted a connection");
    require(accepted.permit && accepted.fd.get() == acceptedFd && ::fcntl(acceptedFd, F_GETFD) >= 0,
            "rejected admission must leave the socket and permit with the dispatcher");
    worker.start();
    failNextWrite = true;
    const bool queued = worker.tryEnqueue(accepted);
    worker.wake();
    const bool notificationFailed = !failNextWrite;
    failNextWrite = false;
    require(queued && !accepted.fd.valid() && !accepted.permit && notificationFailed,
            "notification failure changed the admission result or fd ownership");

    pollfd ready = {listener.get(), POLLIN, 0};
    require(::poll(&ready, 1, 3000) == 1 && (ready.revents & POLLIN) != 0,
            "queued connection was not processed after notification failure");
    fluxgate::UniqueFd upstream(::accept4(listener.get(), nullptr, nullptr, SOCK_CLOEXEC));
    require(upstream.valid(), "backend did not receive the queued connection");
    //通知被模拟为失败，若首轮靠超时接管，也必须计入工作轮次。
    const auto observationDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
    while (metrics.forwardingCounters(0).loopWork.snapshot().cumulative.back() == 0 &&
           std::chrono::steady_clock::now() < observationDeadline) {
        std::this_thread::yield();
    }
    require(metrics.forwardingCounters(0).loopWork.snapshot().cumulative.back() > 0,
            "timeout admission was omitted from active loop samples");
    //accept成功时Worker可能仍在等待上游EPOLLOUT，用真实转发确认建连结果已经处理。
    require(::send(peer.get(), "a", 1, 0) == 1, "could not send sampled request");
    pollfd forwarded = {upstream.get(), POLLIN, 0};
    char request;
    require(::poll(&forwarded, 1, 3000) == 1 && ::recv(upstream.get(), &request, 1, MSG_DONTWAIT) == 1 &&
                request == 'a', "sampled request not forwarded");
    require(dialing.unused(), "connected session kept the dialing permit");
    worker.stop();
    worker.join();
    require(::fcntl(acceptedFd, F_GETFD) == -1 && errno == EBADF, "worker left the admitted socket open");
    require(budget.inUse() == 0, "worker did not return the admitted permit on stop");
    require(metrics.forwardingCounters(0).queueWait.snapshot().cumulative.back() == 1,
            "worker did not count the sampled handoff exactly once");
    require(metrics.forwardingCounters(0).backendSelect.snapshot().cumulative.back() == 1,
            "worker did not record initial backend selection");
    require(metrics.forwardingCounters(0).upstreamConnect.snapshot().cumulative.back() == 1,
            "worker did not record successful connect exactly once");
    require(metrics.snapshot().find(" active=0 ") != std::string::npos &&
                pool.routing()->backends.front().backend->activeConnections() == 0,
            "session lease was not released");

    require(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0,
            "socketpair for draining failed");
    fluxgate::ClientConnection pending{budget.tryAcquire(), fluxgate::UniqueFd(pair[0]), "test"};
    fluxgate::UniqueFd drainingPeer(pair[1]);
    const int pendingFd = pending.fd.get();
    worker.start();
    failNextWrite = true;
    const bool pendingQueued = worker.tryEnqueue(pending);
    worker.wake();
    failNextWrite = false;
    require(pendingQueued, "worker did not admit the connection before draining");
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    worker.drainUntil(deadline);

    require(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair) == 0, "socketpair failed");
    fluxgate::ClientConnection refused{budget.tryAcquire(), fluxgate::UniqueFd(pair[0]), "test"};
    fluxgate::UniqueFd refusedPeer(pair[1]);
    require(!worker.tryEnqueue(refused) && refused.fd.valid(), "draining worker consumed a rejected connection");
    refused = fluxgate::ClientConnection();
    pollfd refusedReady = {refusedPeer.get(), POLLIN, 0};
    char byte;
    require(::poll(&refusedReady, 1, 1000) == 1 && ::recv(refusedPeer.get(), &byte, 1, MSG_DONTWAIT) == 0,
            "draining worker leaked the rejected socket");

    require(::poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN) != 0,
            "draining worker did not open the previously queued connection");
    fluxgate::UniqueFd drainingUpstream(::accept4(listener.get(), nullptr, nullptr, SOCK_CLOEXEC));
    require(drainingUpstream.valid(), "failed to accept the previously queued connection");
    require(::shutdown(drainingPeer.get(), SHUT_WR) == 0 && ::shutdown(drainingUpstream.get(), SHUT_WR) == 0,
            "failed to half-close the draining connection");
    worker.join();
    require(std::chrono::steady_clock::now() < deadline, "the drained worker waited for its deadline");
    require(::fcntl(pendingFd, F_GETFD) == -1 && errno == EBADF, "worker leaked a drained descriptor");
    require(metrics.forwardingCounters(0).backendSelect.snapshot().cumulative.back() == 1,
            "unsampled connection changed the selection histogram");
    require(budget.inUse() == 0, "draining worker did not return all permits");
    require(metrics.snapshot().find(" active=0 ") != std::string::npos &&
                pool.routing()->backends.front().backend->activeConnections() == 0,
            "draining worker left an open session or active lease");
}

void testTcpSocketFlags() {
    fluxgate::UniqueFd listener(fluxgate::createListenSocket("127.0.0.1", 0, 16, true));
    sockaddr_in address{};
    socklen_t length = sizeof(address);
    require(::getsockname(listener.get(), reinterpret_cast<sockaddr*>(&address), &length) == 0,
            "could not discover TCP listener port");
    const auto endpoint = fluxgate::resolveTcpEndpoint("127.0.0.1", ntohs(address.sin_port));
    fluxgate::UniqueFd upstream(fluxgate::connectNonBlocking(endpoint).fd);
    pollfd readiness{listener.get(), POLLIN, 0};
    require(::poll(&readiness, 1, 1000) == 1, "TCP client did not reach the listener");
    fluxgate::UniqueFd accepted(::accept4(listener.get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
    require(accepted.valid(), "TCP client could not be accepted");
    for (const int fd : {listener.get(), upstream.get(), accepted.get()}) {
        const int descriptorFlags = ::fcntl(fd, F_GETFD);
        const int fileFlags = ::fcntl(fd, F_GETFL);
        require(descriptorFlags >= 0 && (descriptorFlags & FD_CLOEXEC) != 0, "TCP socket is missing close-on-exec");
        require(fileFlags >= 0 && (fileFlags & O_NONBLOCK) != 0, "TCP socket should be nonblocking");
        int noDelay = 0;
        socklen_t optionLength = sizeof(noDelay);
        require(::getsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &noDelay, &optionLength) == 0 && noDelay == 1,
                "TCP socket is missing TCP_NODELAY");
    }
}

void testByteBufferCompaction() {
    fluxgate::ByteBuffer buffer(4);
    std::memcpy(buffer.writeData(), "abcd", 4);
    buffer.hasWritten(4);
    buffer.consume(2);
    buffer.makeWritable();
    require(buffer.readableBytes() == 2 && buffer.writableBytes() == 2, "buffer did not reclaim space");
    std::memcpy(buffer.writeData(), "ef", 2);
    buffer.hasWritten(2);
    require(buffer.full() && std::memcmp(buffer.readData(), "cdef", 4) == 0, "compaction changed buffer order");
}

void testBufferBudget() {
    for (std::size_t limit : {24575U, 24576U}) {
        fluxgate::BufferBudget budget(limit);
        fluxgate::MemoryCounters memory;
        {
            fluxgate::BufferBudget::Reservation initial(budget);
            require(initial.acquire(8192), "pair reservation failed");
            fluxgate::BufferBudget::Reservation owned(std::move(initial));
            fluxgate::ByteBuffer buffer(65536, &memory, 4096, &owned);
            fluxgate::ByteBuffer reverse(65536, &memory, 4096, &owned);
            std::memset(buffer.writeData(), 'x', 4096);
            buffer.hasWritten(4096);
            buffer.makeWritable();
            const bool allowed = limit == 24576;
            require(budget.inUse() == (allowed ? 20480U : 8192U) && budget.inUse() == memory.bufferBytes,
                    "old and new blocks must fit at the same time");
            require(buffer.full() != allowed && buffer.readData()[4095] == 'x', "budget changed stream");
            require(memory.resizeDenied == (allowed ? 0U : 1U), "resize rejection miscounted");
            require(!owned.acquire(static_cast<std::size_t>(-1)), "budget wrapped");
        }
        require(budget.inUse() == 0 && memory.bufferBytes == 0, "budget not returned");
    }
}

void testBufferTiers() {
    fluxgate::MemoryCounters counters;
    {
        fluxgate::ByteBuffer buffer(65536, &counters, 4096);
        require(buffer.writableBytes() == 4096, "initial tier");
        std::memset(buffer.writeData(), 'a', 4096);
        buffer.hasWritten(4096);
        buffer.consume(1);
        buffer.makeWritable();
        require(buffer.writableBytes() == 1 && counters.bufferAllocations == 1, "compact before growing");
        *buffer.writeData() = 'b';
        buffer.hasWritten(1);
        buffer.makeWritable();
        require(buffer.writableBytes() == 12288 && buffer.readData()[4095] == 'b', "first growth");
        std::memset(buffer.writeData(), 'c', 12288);
        buffer.hasWritten(12288);
        buffer.makeWritable();
        require(buffer.writableBytes() == 49152 && buffer.readData()[0] == 'a' &&
                    buffer.readData()[4095] == 'b' && buffer.readData()[16383] == 'c', "second growth");
        require(counters.bufferBytes == 65536 && counters.bufferAllocations == 3, "growth accounting");
    }
    require(counters.bufferBytes == 0, "expanded buffer not released");
    fluxgate::ByteBuffer custom(8193, nullptr, 4096);
    std::memset(custom.writeData(), 0, 4096);
    custom.hasWritten(4096);
    custom.makeWritable();
    require(custom.writableBytes() == 4097, "non-standard limit exceeded");
}

void testBufferShrink() {
    fluxgate::MemoryCounters counters;
    fluxgate::ByteBuffer buffer(65536, &counters, 4096);
    std::memset(buffer.writeData(), 'a', 4096);
    buffer.hasWritten(4096);
    buffer.makeWritable();
    const auto drain = [&](std::size_t size) {
        std::memset(buffer.writeData(), 'b', size);
        buffer.hasWritten(size);
        buffer.consume(buffer.readableBytes());
    };
    for (int i = 0; i < 16; ++i) {
        drain(4096);
        require(buffer.writableBytes() == 16384 && counters.bufferAllocations == 2,
                "exact-size stream repeatedly switched tiers");
    }
    for (int round = 0; round < 2; ++round) {
        drain(4097);
        for (int i = 0; i < 7; ++i) {
            drain(1);
        }
        require(buffer.writableBytes() == 16384, "premature shrink");
    }
    drain(1);
    require(buffer.empty() && buffer.writableBytes() == 4096 && counters.bufferBytes == 4096 &&
                counters.bufferAllocations == 3, "empty buffer did not shrink");
}

void testShrinkAfterBudgetRecovery() {
    fluxgate::MemoryCounters memory;
    fluxgate::BufferBudget budget(28672);
    {
        fluxgate::BufferBudget::Reservation owner(budget);
        require(owner.acquire(8192), "initial reservation");
        fluxgate::ByteBuffer active(65536, &memory, 4096, &owner);
        fluxgate::ByteBuffer reverse(65536, &memory, 4096, &owner);
        std::memset(active.writeData(), 'x', 4096);
        active.hasWritten(4096);
        active.makeWritable();
        active.consume(4096);
        const auto smallTransfers = [&]() {
            for (int i = 0; i < 8; ++i) {
                *active.writeData() = 's';
                active.hasWritten(1);
                active.consume(1);
            }
        };
        {
            fluxgate::BufferBudget::Reservation second(budget);
            require(second.acquire(8192), "second reservation");
            smallTransfers();
            require(budget.inUse() == 28672 && memory.resizeDenied == 1 &&
                    active.writableBytes() == 16384, "shrink exceeded the budget");
        }
        smallTransfers();
        require(active.writableBytes() == 4096 && budget.inUse() == 8192, "shrink retry failed");
    }
    require(budget.inUse() == 0 && memory.bufferBytes == 0, "shrink retained capacity");
}

//主动回拨首次建连起点，模拟同一批次中较晚才处理的可写事件，无需依赖内核重传时序。
void testLateConnect(bool retry) {
    using namespace fluxgate;
    int pair[2];
    constexpr int flags = SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC;
    require(::socketpair(AF_UNIX, flags, 0, pair) == 0, "late connect client socketpair failed");
    UniqueFd clientFd(pair[0]), clientPeer(pair[1]);
    require(::socketpair(AF_UNIX, flags, 0, pair) == 0, "late connect backend socketpair failed");
    UniqueFd first(pair[0]), peer(pair[1]);
    BackendPool pool({{"first", "127.0.0.1", 19001, 1U}, {"next", "127.0.0.1", 19002, 1U}});
    const auto view = pool.routing();
    view->backends[1].backend->setHealthy(true);
    Metrics metrics(1);
    auto& counters = metrics.forwardingCounters(0);
    ConnectionBudget budget(1);
    ClientConnection client{budget.tryAcquire(), std::move(clientFd), "timeout"};
    client.latencySampled = true;
    const auto start = std::chrono::steady_clock::now() - std::chrono::seconds(2);
    ProxySession session(1, std::move(client), std::move(first), true, pool.acquire(), 4096, start);
    metrics.onOpened(true);
    const std::chrono::milliseconds timeout(100);
    require(::send(clientPeer.get(), "x", 1, 0) == 1 &&
                session.handleEvent(session.clientFd(), EPOLLIN, metrics, counters, timeout) == SessionResult::Open,
            "unable to buffer client request");
    if (retry) {
        require(::socketpair(AF_UNIX, flags, 0, pair) == 0, "late retry socketpair failed");
        peer.reset(pair[1]);
        session.replaceConnectingUpstream(UniqueFd(pair[0]), true, pool.acquire(&session.backend()),
                                           counters.upstreamConnect);
    }
    const auto result = session.handleEvent(session.upstreamFd(), EPOLLOUT, metrics, counters, timeout);
    require(result == SessionResult::ConnectTimeout && session.connecting(), "late connect accepted");
    require(session.backend().totalConnections() == 0 && counters.upstreamConnect.snapshot().cumulative.back() == 0,
            "late connect was counted as success");
    char data;
    require(::recv(peer.get(), &data, 1, 0) < 0 && errno == EAGAIN, "request forwarded after connect timeout");
    metrics.onClosed(result, session.connecting());
}

//首个连接还在等待时，客户端发送FIN。备用连接同步完成后不能等客户端再次产生事件。
void testRetryHalfClose(bool buffered) {
    using namespace fluxgate;
    int pair[2];
    constexpr int flags = SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC;
    require(::socketpair(AF_UNIX, flags, 0, pair) == 0, "retry client socketpair failed");
    UniqueFd clientFd(pair[0]), clientPeer(pair[1]);
    require(::socketpair(AF_UNIX, flags, 0, pair) == 0, "retry first backend socketpair failed");
    UniqueFd first(pair[0]), firstPeer(pair[1]);
    BackendPool pool({{"first", "127.0.0.1", 19001, 1U}, {"next", "127.0.0.1", 19002, 1U}});
    pool.routing()->backends[1].backend->setHealthy(true);
    ConnectionBudget budget(1);
    ClientConnection client{budget.tryAcquire(), std::move(clientFd), "fin"};
    ProxySession session(1, std::move(client), std::move(first), true, pool.acquire(), 4096);
    Metrics metrics(1);
    auto& counters = metrics.forwardingCounters(0);
    if (buffered) {
        require(::send(clientPeer.get(), "a", 1, 0) == 1, "client send failed");
    }
    require(::shutdown(clientPeer.get(), SHUT_WR) == 0, "client shutdown failed");
    require(session.handleEvent(session.clientFd(), EPOLLIN | EPOLLRDHUP, metrics, counters,
                                std::chrono::seconds(3)) == SessionResult::Open, "client FIN failed");
    require(::socketpair(AF_UNIX, flags, 0, pair) == 0, "retry alternate socketpair failed");
    UniqueFd peer(pair[1]);
    require(session.replaceConnectingUpstream(UniqueFd(pair[0]), false, pool.acquire(&session.backend()),
                                               counters.upstreamConnect) == SessionResult::Open,
            "synchronous retry failed");
    char data;
    if (buffered) {
        require(session.handleEvent(session.upstreamFd(), EPOLLOUT, metrics, counters,
                                    std::chrono::seconds(3)) == SessionResult::Open, "buffered retry failed");
        require(::recv(peer.get(), &data, 1, 0) == 1 && data == 'a', "FIN overtook buffered data");
    }
    require(::recv(peer.get(), &data, 1, 0) == 0, "missing FIN after synchronous retry");
}

void testStalePassiveFailure() {
    fluxgate::UniqueFd listener(fluxgate::createListenSocket("127.0.0.1", 0, 16));
    sockaddr_in address{};
    socklen_t length = sizeof(address);
    require(::getsockname(listener.get(), reinterpret_cast<sockaddr*>(&address), &length) == 0,
            "cannot inspect passive recovery listener");
    fluxgate::BackendPool pool({{"test", "127.0.0.1", ntohs(address.sin_port), 1U}});
    auto& backend = *pool.routing()->backends.front().backend;
    const auto window = std::chrono::seconds(30);
    const auto old = backend.healthGeneration();
    require(backend.notePassiveFailure(old, 1, window), "first passive ejection failed");
    const auto ejected = backend.healthGeneration();

    //用一次真实TCP探测走恢复流程，同时验证新代次和被动失败窗口一起切换。
    fluxgate::AppConfig config;
    config.healthCheckSuccessThreshold = 1;
    config.healthCheckIntervalMs = 200;
    config.healthCheckTimeoutMs = 100;
    fluxgate::HealthChecker checker(pool, config);
    checker.start();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (!backend.healthy() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    checker.stop();
    checker.join();
    const auto current = backend.healthGeneration();
    require(backend.healthy() && ejected != old && current != ejected, "probe did not start new window");
    //新窗口已累计一次失败。旧代次迟到的超时既不能触发摘除，也不能清掉有效计数。
    require(!backend.notePassiveFailure(current, 2, window), "premature second ejection");
    require(!backend.notePassiveFailure(old, 2, window) && backend.healthy(), "stale failure ejected backend");
    require(backend.notePassiveFailure(current, 2, window) && backend.passiveEjections() == 2,
            "stale failure reset current window");
}

void testImmediateRelay() {
    int pair[2];
    constexpr int flags = SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC;
    require(::socketpair(AF_UNIX, flags, 0, pair) == 0, "client socketpair failed");
    fluxgate::UniqueFd clientFd(pair[0]);
    fluxgate::UniqueFd clientPeer(pair[1]);
    require(::socketpair(AF_UNIX, flags, 0, pair) == 0, "backend socketpair failed");
    fluxgate::UniqueFd backendFd(pair[0]);
    fluxgate::UniqueFd backendPeer(pair[1]);

    fluxgate::BackendPool pool({{"test", "127.0.0.1", 19001, 1U}});
    fluxgate::Metrics metrics(2);
    fluxgate::ConnectionBudget budget(1);
    fluxgate::ClientConnection client{budget.tryAcquire(), std::move(clientFd), "test"};
    client.latencySampled = true;
    client.dispatchedAt = std::chrono::steady_clock::now();
    fluxgate::ProxySession session(1, std::move(client), std::move(backendFd), false, pool.acquire(), 4096);
    const char payload[] = "immediate relay";
    const auto relay = [&](int sender, int source, int receiver) {
        char received[sizeof(payload)];
        require(::send(sender, payload, sizeof(payload), 0) == static_cast<ssize_t>(sizeof(payload)),
                "could not send proxy input");
        require(session.handleEvent(source, EPOLLIN, metrics, metrics.forwardingCounters(0),
                                    std::chrono::seconds(3)) == fluxgate::SessionResult::Open,
                "proxy closed while receiving data");
        require(::recv(receiver, received, sizeof(received), 0) == static_cast<ssize_t>(sizeof(received)) &&
                    std::memcmp(payload, received, sizeof(payload)) == 0,
                "read event should forward data without waiting for a write event");
    };
    relay(clientPeer.get(), session.clientFd(), backendPeer.get());
    const auto& response = metrics.forwardingCounters(0).firstResponse;
    require(response.snapshot().cumulative.back() == 0, "request counted as a response");
    relay(backendPeer.get(), session.upstreamFd(), clientPeer.get());
    require(response.snapshot().cumulative.back() == 1, "first response was not counted");
    const auto written = metrics.forwardingCounters(0).firstUpstreamWrite.snapshot();
    const auto reply = metrics.forwardingCounters(0).forwardToResponse.snapshot();
    require(written.cumulative.back() == 1 && reply.cumulative.back() == 1 &&
                written.sumNs + reply.sumNs == response.snapshot().sumNs,
            "first upstream write did not split the response interval exactly");
    auto& secondWorker = metrics.forwardingCounters(1);
    secondWorker.clientToBackend.store(1, std::memory_order_relaxed);
    secondWorker.backendToClient.store(2, std::memory_order_relaxed);
    const auto payloadBytes = sizeof(payload);
    const std::string totals = " c2b_bytes=" + std::to_string(payloadBytes + 1) +
        " b2c_bytes=" + std::to_string(payloadBytes + 2) + " ";
    require(metrics.snapshot().find(totals) != std::string::npos, "forwarded bytes from workers did not aggregate");
    relay(backendPeer.get(), session.upstreamFd(), clientPeer.get());
    require(response.snapshot().cumulative.back() == 1, "response was counted twice");
}

//用独立的全量扫描对照大池选路。权重1到4都整除12，可将分数精确换算为整数。
void testBackendSelectionReference(bool drain) {
    const std::size_t count = 256;
    std::vector<fluxgate::BackendConfig> configs;
    std::vector<std::size_t> order;
    for (std::size_t i = 0; i < count; ++i) {
        configs.emplace_back("node" + std::to_string(i), "127.0.0.1", static_cast<std::uint16_t>(19000 + i),
                             1 + i % 4, drain && i % 11 == 0);
        if (!configs.back().draining) {
            order.push_back(i);
        }
    }
    fluxgate::BackendPool pool(configs);
    const auto routing = pool.routing();
    const auto& routes = routing->backends;
    //节点2保留首探前状态，普通选路允许使用，故障切换必须跳过。
    for (std::size_t i = 0; i < count; ++i) {
        if (i != 2) {
            routes[i].backend->setHealthy(i % 13 != 0);
        }
    }

    std::vector<fluxgate::BackendLease> leases;
    std::vector<std::size_t> active(count), owners;
    for (std::size_t turn = 0; turn < 1024; ++turn) {
        if (turn == 512) {
            //两个线程各归还四分之一的租约。等归还完成再对照，结果与线程调度无关。
            const auto release = [&](std::size_t first) {
                for (std::size_t i = first; i < leases.size(); i += 4) {
                    leases[i].reset();
                }
            };
            std::thread worker(release, 0U);
            release(1);
            worker.join();
            for (std::size_t i = 0; i < owners.size(); ++i) {
                if (i % 4 < 2) {
                    --active[owners[i]];
                }
            }
            for (std::size_t i = 0; i < count; ++i) {
                require(routes[i].backend->activeConnections() == active[i], "concurrent lease release changed counts");
            }
        }

        const bool retry = turn % 4 == 0;
        const auto excluded = retry ? order[turn % order.size()] : count;
        std::size_t expected = count;
        std::size_t best = 0;
        for (std::size_t offset = 0; offset < order.size(); ++offset) {
            const auto i = order[(turn + offset) % order.size()];
            if (i == excluded || i % 13 == 0 || (retry && i == 2)) {
                continue;
            }
            const auto score = active[i] * 12 / configs[i].weight;
            if (expected == count || score < best) {
                expected = i;
                best = score;
            }
        }
        auto lease = pool.acquire(retry ? routes[excluded].backend.get() : nullptr);
        require(expected < count && lease.valid() && &*lease == routes[expected].backend.get(),
                "weighted selection disagreed with reference at turn " + std::to_string(turn));
        ++active[expected];
        owners.push_back(expected);
        leases.push_back(std::move(lease));
    }
    leases.clear();
    for (const auto& route : routes) {
        require(route.backend->activeConnections() == 0, "large pool leaked a lease");
    }
}

//权重 1:2 的两个空闲节点获得 6 个租约后，期望分配为 2:4。
void testWeightedLeastConnections() {
    std::vector<fluxgate::BackendConfig> configs;
    fluxgate::BackendConfig first = { "first", "127.0.0.1", 19001, 1U };
    fluxgate::BackendConfig second = { "second", "127.0.0.1", 19002, 2U };
    configs.push_back(first);
    configs.push_back(second);

    fluxgate::BackendPool pool(configs);
    std::vector<fluxgate::BackendLease> leases;
    for (std::size_t i = 0; i < 6U; ++i) {
        leases.push_back(pool.acquire());
        require(leases.back().valid(), "pool returned an empty lease");
    }

    const auto original = pool.routing();
    const auto& firstBackend = original->backends[0].backend;
    const auto& secondBackend = original->backends[1].backend;
    require(firstBackend->activeConnections() == 2U, "weight=1 backend should receive two leases");
    require(secondBackend->activeConnections() == 4U, "weight=2 backend should receive four leases");

    leases.clear();
    require(firstBackend->activeConnections() == 0U, "lease did not release first backend");
    require(secondBackend->activeConnections() == 0U, "lease did not release second backend");

    configs[0].weight = 3;
    configs[1].weight = 1;
    pool.publishRouting(fluxgate::BackendPool::prepareRouting(configs, original.get()));
    require(original->backends[0].weight == 1U && pool.routing()->backends[0].backend == firstBackend,
            "a weight update changed the old view or replaced the backend identity");
    for (std::size_t i = 0; i < 8U; ++i) {
        leases.push_back(pool.acquire());
    }
    require(firstBackend->activeConnections() == 6U && secondBackend->activeConnections() == 2U,
            "new leases did not use the updated weight ratio");

    const auto weighted = pool.routing();
    pool.publishRouting(fluxgate::BackendPool::prepareRollback(*original, *weighted));
    const auto restored = pool.routing();
    require(restored->generation == weighted->generation + 1 && restored->backends[0].weight == 1U &&
                restored->backends[1].weight == 2U && restored->backends[0].backend == firstBackend &&
                firstBackend->activeConnections() == 6U,
            "rolling back weights replaced an active backend or reused an old generation");
}

//手工摘除第一个节点，确保调度器不会返回不健康后端。
void testUnhealthyBackendIsSkipped() {
    std::vector<fluxgate::BackendConfig> configs;
    fluxgate::BackendConfig first = { "first", "127.0.0.1", 19001, 1U };
    fluxgate::BackendConfig second = { "second", "127.0.0.1", 19002, 1U };
    configs.push_back(first);
    configs.push_back(second);

    fluxgate::BackendPool pool(configs);
    pool.routing()->backends[0].backend->setHealthy(false);
    fluxgate::BackendLease lease = pool.acquire();
    require(lease.valid(), "healthy backend was not selected");
    require(lease->name() == "second", "unhealthy backend was selected");
}

//轮转从被排除的节点起步时，仍应回绕并检查列表开头的节点。
void testBackendSelectionWrapsPastExcludedNode() {
    fluxgate::BackendPool pool({
        {"first", "127.0.0.1", 19001, 1U},
        {"draining", "127.0.0.1", 19002, 1U, true},
        {"last", "127.0.0.1", 19003, 1U},
    });
    const auto routing = pool.routing();
    const auto& first = routing->backends[0].backend;
    const auto& last = routing->backends[2].backend;
    first->setHealthy(true);
    last->setHealthy(true);

    auto initial = pool.acquire();
    require(initial.valid() && &*initial == first.get(), "equal scores did not follow the rotation start");
    initial.reset();

    auto wrapped = pool.acquire(last.get());
    require(wrapped.valid() && &*wrapped == first.get(), "selection did not wrap past the excluded node");
    auto idle = pool.acquire();
    require(idle.valid() && &*idle == last.get(), "an idle candidate did not beat a busy one");
}

void testBackendDrainRouting() {
    std::vector<fluxgate::BackendConfig> configs = {
        {"first", "127.0.0.1", 19001, 1U, true},
        {"second", "127.0.0.1", 19002, 1U},
    };
    fluxgate::BackendPool pool(configs);
    const auto original = pool.routing();
    original->backends[1].backend->setHealthy(true);
    auto oldLease = pool.acquire();
    require(oldLease.valid() && oldLease->name() == "second", "startup drain did not exclude the first backend");
    configs[0].draining = false;
    configs[1].draining = true;
    const auto generation = pool.publishRouting(fluxgate::BackendPool::prepareRouting(configs, original.get()));
    require(generation == original->generation + 1 && original->backends[0].draining && !original->backends[1].draining,
            "new drain state modified an existing routing view");
    auto newLease = pool.acquire();
    require(newLease.valid() && newLease->name() == "first", "new lease went to the draining backend");
    require(oldLease->activeConnections() == 1U, "publishing a drain revoked an existing lease");
    std::swap(configs[0], configs[1]);
    const auto current = pool.routing();
    require(!fluxgate::BackendPool::prepareRouting(configs, current.get()),
            "reordering identical backend definitions advanced the routing generation");
    current->backends.front().backend->setHealthy(false);
    require(!pool.hasHealthyBackend() && !pool.acquire().valid(),
            "a healthy draining backend or an unhealthy resumed backend was eligible");
}

void testBackendTopologyRouting() {
    fluxgate::BackendPool pool({
        {"retired", "127.0.0.1", 19001, 1U},
        {"shifted", "127.0.0.1", 19002, 1U},
    });
    auto lease = pool.acquire();
    require(lease.valid() && lease->name() == "retired", "could not acquire the retiring backend");
    const auto original = pool.routing();
    original->backends[0].backend->setHealthy(true);
    original->backends[1].backend->setHealthy(true);
    pool.publishRouting(fluxgate::BackendPool::prepareRouting({
        {"shifted", "127.0.0.1", 19003, 1U},
        {"added", "127.0.0.1", 19004, 2U},
    }, original.get()));

    const auto updated = pool.routing();
    require(updated->backends[0].backend->port() == 19003 &&
                updated->backends[0].backend != original->backends[1].backend &&
                updated->backends[1].backend->name() == "added",
            "backend removal or address replacement did not take effect");
    require(!pool.acquire().valid(), "a backend became eligible before its first successful probes");
    require(lease->activeConnections() == 1U, "removing a backend revoked its live lease");
    updated->backends[1].backend->setHealthy(true);
    auto added = pool.acquire();
    require(added.valid() && added->name() == "added", "a healthy added backend did not receive a lease");

    pool.publishRouting(fluxgate::BackendPool::prepareRollback(*original, *updated));
    const auto restored = pool.routing();
    require(restored->backends[0].backend->name() == "retired" &&
                restored->backends[1].backend->port() == 19002 && !pool.hasHealthyBackend() &&
                added->activeConnections() == 1U && lease->activeConnections() == 1U,
            "rolling back membership reused stale health or revoked a live lease");
    lease.reset();
    require(original->backends[0].backend->activeConnections() == 0U, "a retired backend leaked its lease");
}

}

int main() {
    try {
        testConfigParser();
        testAutomaticWorkersAndBackendOrder();
        testBackendResolutionError();
        testQueueOwnership();
        testConcurrentQueue();
        testConnectionBudgetOwnership();
        testLatencyHistogram();
        testSourceTable();
        testTokenBucket();
        testLatencySampling();
        testWarningBatch();
        testQueueTimeout();
        testDispatchHistory();
        testAdmissionBatch();
        testDispatchNotifications();
        testWorkerListeners();
        testSharedSourceAdmission();
        for (bool observe : {true, false}) {
            testSourceMemoryPressure(observe, 0);
            testSourceMemoryPressure(observe, 1);
            testSourceMemoryPressure(observe, 2);
        }
        testBackoffExpiry();
        testDirectWorkerBackoff(1);
        testDirectWorkerBackoff(17);
        testSessionRecovery(RecoveryFault::Listener);
        testSessionRecovery(RecoveryFault::Client, ENOMEM);
        testSessionRecovery(RecoveryFault::Upstream, ENOSPC);
        testSessionRecovery(RecoveryFault::Upstream, EINVAL);
        testSessionRecovery(RecoveryFault::FirstBuffer);
        testSessionRecovery(RecoveryFault::SecondBuffer);
        testSessionRecovery(RecoveryFault::Connect);
        testSessionRecovery(RecoveryFault::Session);
        testSessionRecovery(RecoveryFault::Index);
        testWorkerAdmissionOwnership(false);
        testWorkerAdmissionOwnership(true);
        testTcpSocketFlags();
        testByteBufferCompaction();
        testBufferTiers();
        testBufferBudget();
        testBufferShrink();
        testShrinkAfterBudgetRecovery();
        testLateConnect(false);
        testLateConnect(true);
        testRetryHalfClose(false);
        testRetryHalfClose(true);
        testStalePassiveFailure();
        testImmediateRelay();
        testBackendSelectionReference(false);
        testBackendSelectionReference(true);
        testWeightedLeastConnections();
        testUnhealthyBackendIsSkipped();
        testBackendSelectionWrapsPastExcludedNode();
        testBackendDrainRouting();
        testBackendTopologyRouting();
        std::cout << "all FluxGate tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << "test failure: " << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
