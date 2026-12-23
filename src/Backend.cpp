//Backend.cpp：实现单个后端节点的地址解析、健康状态和连接统计。
#include "fluxgate/Backend.h"
#include <utility>

namespace fluxgate {
namespace {

std::string makeHealthRequest(const BackendConfig& config) {
    if (config.healthHttpPath.empty()) {
        return {};
    }
    const auto host = config.host.find(':') == std::string::npos ? config.host : "[" + config.host + "]";
    return "GET " + config.healthHttpPath + " HTTP/1.1\r\nHost: " + host + ':' + std::to_string(config.port) +
           "\r\nConnection: close\r\n\r\n";
}

}

//构造阶段完成 DNS/IP 解析，后续每次连接无需重复调用 getaddrinfo。
Backend::Backend(const BackendConfig& config, bool allowBeforeProbe)
    : Backend(config, resolveTcpEndpoint(config.host, config.port), allowBeforeProbe) {}

Backend::Backend(const BackendConfig& config, ResolvedEndpoint endpoint, bool allowBeforeProbe)
    : name_(config.name),
      host_(config.host),
      port_(config.port),
      endpoint_(std::move(endpoint)),
      healthHttpPath_(config.healthHttpPath),
      healthRequest_(makeHealthRequest(config)),
      probeState_(allowBeforeProbe && healthRequest_.empty() ? ProbeState::AwaitingFirstProbe : ProbeState::Unhealthy),
      activeConnections_(0),
      totalConnections_(0),
      failedConnections_(0) {}

//新会话获得BackendLease时调用。原子加法允许多个 Worker 并发更新。
void Backend::acquire() {
    activeConnections_.fetch_add(1);
}

//会话结束时释放租约。防御性判断避免异常路径下计数发生无符号下溢。
void Backend::release() {
    const std::size_t current = activeConnections_.load();
    if (current > 0) {
        activeConnections_.fetch_sub(1);
    }
}

void Backend::recordConnectSuccess() {
    totalConnections_.fetch_add(1);
}

void Backend::recordConnectFailure() {
    failedConnections_.fetch_add(1);
}

bool Backend::notePassiveFailure(std::uint64_t generation, std::size_t threshold, std::chrono::milliseconds window) {
    //与主动探测串行提交。旧连接迟到的失败仍计入总数，但不能污染恢复后的新窗口。
    const std::lock_guard<std::mutex> lock(healthMutex_);
    if (generation != probeGeneration_.load() || probeState_.load() == ProbeState::Unhealthy) {
        return false;
    }
    const auto now = std::chrono::steady_clock::now();
    if (now >= passiveWindowEnd_) {
        passiveWindowEnd_ = now + window;
        passiveFailures_ = 0;
    }
    if (++passiveFailures_ < threshold) {
        return false;
    }
    consecutiveProbeFailures_ = 0;
    consecutiveProbeSuccesses_ = 0;
    probeGeneration_.fetch_add(1);
    probeState_.store(ProbeState::Unhealthy);
    passiveEjections_.fetch_add(1, std::memory_order_relaxed);
    return true;
}

}
