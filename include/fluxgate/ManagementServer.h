#ifndef FLUXGATE_MANAGEMENTSERVER_H
#define FLUXGATE_MANAGEMENTSERVER_H

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include "fluxgate/NonCopyable.h"
#include "fluxgate/UniqueFd.h"

namespace fluxgate {

class AdmissionBackoff;
class BackendPool;
struct BackendRouting;
class ConnectionBudget;
class Metrics;
class Worker;

//独立的回环管理端口。一次处理一个带截止时间的请求。
class ManagementServer : private NonCopyable {
public:
    ManagementServer(std::uint16_t port, const Metrics& metrics, const BackendPool& backends,
                     const ConnectionBudget& budget, const AdmissionBackoff& backoff,
                     const std::vector<std::unique_ptr<Worker> >& workers);
    ~ManagementServer();

    void beginDrain() noexcept;

private:
    using Clock = std::chrono::steady_clock;
    enum class State { Serving, Draining, Stopping };

    bool ready(const BackendRouting& routing) const;
    std::string renderMetrics() const;
    bool waitFor(int fd, short events, Clock::time_point deadline) const;
    void serve(int fd);
    void run();

    const Metrics& metrics_;
    const BackendPool& backends_;
    const ConnectionBudget& budget_;
    const AdmissionBackoff& backoff_;
    const std::vector<std::unique_ptr<Worker> >& workers_;
    UniqueFd listener_;
    UniqueFd cancel_;
    std::atomic<State> state_;
    std::thread thread_;
};

}

#endif
