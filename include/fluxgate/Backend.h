#ifndef FLUXGATE_BACKEND_H
#define FLUXGATE_BACKEND_H

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>
#include "fluxgate/Config.h"
#include "fluxgate/Net.h"

namespace fluxgate {

/**
 * @brief 表示一个可被负载均衡器选择的后端服务节点。
 *
 * Backend 保存节点的静态配置、解析后的网络地址以及运行期统计信息。
 * 健康检查线程会更新探测状态，多个 Worker 会并发读取连接计数，因此运行期字段使用原子变量。
 */
class Backend {
    enum class ProbeState : std::uint8_t { AwaitingFirstProbe, Healthy, Unhealthy };

public:
    /**
     * @brief 根据配置创建后端，并在启动阶段解析主机名和端口。
     * @throws std::runtime_error 当地址无法解析时抛出异常，使配置错误在启动阶段暴露。
     */
    explicit Backend(const BackendConfig& config, bool allowBeforeProbe = true);
    Backend(const BackendConfig& config, ResolvedEndpoint endpoint, bool allowBeforeProbe);

    //以下访问器返回后端的静态配置，不涉及锁竞争。
    const std::string& name() const { return name_; }
    const std::string& host() const { return host_; }
    std::uint16_t port() const { return port_; }
    const ResolvedEndpoint& endpoint() const { return endpoint_; }
    const std::string& healthHttpPath() const { return healthHttpPath_; }
    const std::string& healthRequest() const { return healthRequest_; }

    /** @brief 就绪和健康指标要求探测已确认，初始节点可在首轮探测前参与转发。 */
    bool healthy() const { return probeState_.load() == ProbeState::Healthy; }
    bool routable() const { return probeState_.load() != ProbeState::Unhealthy; }
    void setHealthy(bool value) { probeState_.store(value ? ProbeState::Healthy : ProbeState::Unhealthy); }

    /** @brief 返回当前被代理会话占用的连接数。 */
    std::size_t activeConnections() const { return activeConnections_.load(); }

    /** @brief 新会话选中该节点时增加活动连接数。 */
    void acquire();

    /** @brief 会话销毁时减少活动连接数。 */
    void release();

    /** @brief 记录一次成功或失败的业务连接建立。 */
    void recordConnectSuccess();
    void recordConnectFailure();
    std::uint64_t healthGeneration() const { return probeGeneration_.load(); }
    bool notePassiveFailure(std::uint64_t generation, std::size_t threshold, std::chrono::milliseconds window);

    std::uint64_t totalConnections() const { return totalConnections_.load(); }
    std::uint64_t failedConnections() const { return failedConnections_.load(); }
    std::uint64_t passiveEjections() const { return passiveEjections_.load(std::memory_order_relaxed); }

private:
    friend class HealthChecker;

    std::string name_;
    std::string host_;
    std::uint16_t port_;
    ResolvedEndpoint endpoint_;                    //getaddrinfo 解析后的 sockaddr，连接时可直接复用。
    std::string healthHttpPath_;
    std::string healthRequest_;
    std::atomic<ProbeState> probeState_;
    std::atomic<std::size_t> activeConnections_;   //当前正在使用该节点的代理会话数。
    std::atomic<std::uint64_t> totalConnections_;  //成功建立到该节点的累计次数。
    std::atomic<std::uint64_t> failedConnections_; //建立到该节点失败的累计次数。
    std::atomic<std::uint64_t> passiveEjections_{0};
    std::atomic<std::uint64_t> probeGeneration_{0};
    std::mutex healthMutex_;                      //主动探测提交和被动摘除共享，选路只读原子状态。
    std::chrono::steady_clock::time_point passiveWindowEnd_{};
    std::size_t passiveFailures_ = 0;
    std::size_t consecutiveProbeFailures_ = 0;
    std::size_t consecutiveProbeSuccesses_ = 0;
};

}

#endif
