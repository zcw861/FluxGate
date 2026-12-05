// fluxgate_tests.cpp：验证配置、节点选择及单生产者单消费者队列。
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include "fluxgate/BackendPool.h"
#include "fluxgate/Config.h"
#include "fluxgate/SpscQueue.h"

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
    require(config.workers == 2U, "worker count was not parsed");
    require(config.bufferSize == 8192U, "buffer size was not parsed");
    require(config.healthCheckFailureThreshold == 3U, "health failure threshold was not parsed");
    require(config.healthCheckSuccessThreshold == 2U, "health success threshold was not parsed");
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
    require(!queue.tryPop(output), "an empty queue returned an entry");
    require(queue.tryPush(std::unique_ptr<int>(new int(1))), "first entry was rejected");
    require(queue.tryPush(std::unique_ptr<int>(new int(2))), "second entry was rejected");
    std::unique_ptr<int> third(new int(3));
    require(!queue.tryPush(std::move(third)) && third, "full queue consumed a rejected entry");
    require(queue.tryPop(output) && *output == 1, "unexpected first entry");
    require(queue.tryPush(std::move(third)) && !third, "queue did not reuse the freed slot");
    require(queue.tryPop(output) && *output == 2, "unexpected second entry");
    require(queue.tryPop(output) && *output == 3, "unexpected entry after wraparound");
    require(!queue.tryPop(output), "queue did not become empty");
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

}

int main() {
    try {
        testConfigParser();
        testAutomaticWorkersAndBackendOrder();
        testBackendResolutionError();
        testQueueOwnership();
        testConcurrentQueue();
        testWeightedLeastConnections();
        testUnhealthyBackendIsSkipped();
        std::cout << "all FluxGate tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << "test failure: " << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
