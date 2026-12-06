// fluxgate_tests.cpp：验证配置、节点选择及单生产者单消费者队列。
#include <atomic>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <memory>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <thread>
#include <utility>
#include <vector>
#include "fluxgate/BackendPool.h"
#include "fluxgate/ByteBuffer.h"
#include "fluxgate/Config.h"
#include "fluxgate/Net.h"
#include "fluxgate/ProxySession.h"
#include "fluxgate/SpscQueue.h"
#include "fluxgate/Worker.h"

namespace {
thread_local bool failNextWrite = false;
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
    require(config.managementPort == 0, "management should be opt-in for older configurations");
    require(config.workers == 2U, "worker count was not parsed");
    require(config.maxConnections == 4096U && config.pendingPerWorker == 1024U,
            "existing configurations did not get admission defaults");
    require(config.bufferSize == 8192U, "buffer size was not parsed");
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
    const fluxgate::BackendPool pool(config.backends);
    const auto& backends = pool.all();
    require(backends[0]->name() == "first" && backends[1]->name() == "second" &&
                backends[2]->name() == "third",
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

void testWorkerAdmissionOwnership() {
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
    fluxgate::Worker worker(0, config, pool, metrics, backoff);

    int pair[2];
    require(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0,
            "socketpair failed");
    fluxgate::ClientConnection accepted{budget.tryAcquire(), fluxgate::UniqueFd(pair[0]), "test"};
    fluxgate::UniqueFd peer(pair[1]);
    const int acceptedFd = accepted.fd.get();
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
    worker.stop();
    worker.join();
    require(::fcntl(acceptedFd, F_GETFD) == -1 && errno == EBADF, "worker left the admitted socket open");
    require(budget.inUse() == 0, "worker did not return the admitted permit on stop");
    require(metrics.snapshot().find(" active=0 ") != std::string::npos && pool.all().front()->activeConnections() == 0,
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
    require(budget.inUse() == 0, "draining worker did not return all permits");
    require(metrics.snapshot().find(" active=0 ") != std::string::npos && pool.all().front()->activeConnections() == 0,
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
    fluxgate::ProxySession session(1, {budget.tryAcquire(), std::move(clientFd), "test"},
                                   std::move(backendFd), false, pool.acquire(), 4096);
    const char payload[] = "immediate relay";
    const auto relay = [&](int sender, int source, int receiver) {
        char received[sizeof(payload)];
        require(::send(sender, payload, sizeof(payload), 0) == static_cast<ssize_t>(sizeof(payload)),
                "could not send proxy input");
        require(session.handleEvent(source, EPOLLIN, metrics, metrics.forwardingCounters(0)) ==
                    fluxgate::SessionResult::Open,
                "proxy closed while receiving data");
        require(::recv(receiver, received, sizeof(received), 0) == static_cast<ssize_t>(sizeof(received)) &&
                    std::memcmp(payload, received, sizeof(payload)) == 0,
                "read event should forward data without waiting for a write event");
    };
    relay(clientPeer.get(), session.clientFd(), backendPeer.get());
    relay(backendPeer.get(), session.upstreamFd(), clientPeer.get());
    auto& secondWorker = metrics.forwardingCounters(1);
    secondWorker.clientToBackend.store(1, std::memory_order_relaxed);
    secondWorker.backendToClient.store(2, std::memory_order_relaxed);
    const auto payloadBytes = sizeof(payload);
    const std::string totals = " c2b_bytes=" + std::to_string(payloadBytes + 1) +
        " b2c_bytes=" + std::to_string(payloadBytes + 2) + " ";
    require(metrics.snapshot().find(totals) != std::string::npos, "forwarded bytes from workers did not aggregate");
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

    require(pool.all()[0]->activeConnections() == 2U, "weight=1 backend should receive two leases");
    require(pool.all()[1]->activeConnections() == 4U, "weight=2 backend should receive four leases");

    leases.clear();
    require(pool.all()[0]->activeConnections() == 0U, "lease did not release first backend");
    require(pool.all()[1]->activeConnections() == 0U, "lease did not release second backend");
}

//手工摘除第一个节点，确保调度器不会返回不健康后端。
void testUnhealthyBackendIsSkipped() {
    std::vector<fluxgate::BackendConfig> configs;
    fluxgate::BackendConfig first = { "first", "127.0.0.1", 19001, 1U };
    fluxgate::BackendConfig second = { "second", "127.0.0.1", 19002, 1U };
    configs.push_back(first);
    configs.push_back(second);

    fluxgate::BackendPool pool(configs);
    pool.all()[0]->setHealthy(false);
    fluxgate::BackendLease lease = pool.acquire();
    require(lease.valid(), "healthy backend was not selected");
    require(lease->name() == "second", "unhealthy backend was selected");
}

void testBackendDrainRouting() {
    fluxgate::BackendPool pool({
        {"first", "127.0.0.1", 19001, 1U, true},
        {"second", "127.0.0.1", 19002, 1U},
    });
    const auto original = pool.routing();
    auto oldLease = pool.acquire();
    require(oldLease.valid() && oldLease->name() == "second", "startup drain did not exclude the first backend");
    const auto generation = pool.publishDraining({false, true});
    require(generation == original->generation + 1 && original->draining[0] && !original->draining[1],
            "new drain state modified an existing routing view");
    auto newLease = pool.acquire();
    require(newLease.valid() && newLease->name() == "first", "new lease went to the draining backend");
    require(oldLease->activeConnections() == 1U, "publishing a drain revoked an existing lease");
    require(pool.publishDraining({false, true}) == generation, "a no-op drain advanced the routing generation");
    pool.all().front()->setHealthy(false);
    require(!pool.hasHealthyBackend() && !pool.acquire().valid(),
            "a healthy draining backend or an unhealthy resumed backend was eligible");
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
        testWorkerAdmissionOwnership();
        testTcpSocketFlags();
        testByteBufferCompaction();
        testImmediateRelay();
        testWeightedLeastConnections();
        testUnhealthyBackendIsSkipped();
        testBackendDrainRouting();
        std::cout << "all FluxGate tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << "test failure: " << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
