//BackendPool.cpp：实现后端 RAII 租约和加权最少连接调度。
#include "fluxgate/BackendPool.h"

#include <algorithm>
#include <arpa/inet.h>
#include <future>
#include <stdexcept>
#include <utility>

namespace fluxgate {
namespace {

bool isNumericAddress(const std::string& host) {
    in_addr ipv4;
    in6_addr ipv6;
    return ::inet_pton(AF_INET, host.c_str(), &ipv4) == 1 ||
           ::inet_pton(AF_INET6, host.c_str(), &ipv6) == 1;
}

}

//构造租约即占用后端，析构时自动归还，形成异常安全的计数管理。
BackendLease::BackendLease(const std::shared_ptr<Backend>& backend) : backend_(backend) {
    if (backend_) {
        backend_->acquire();
    }
}

//移动构造只转移所有权，不重复增加 activeConnections。
BackendLease::BackendLease(BackendLease&& other) : backend_(other.backend_) {
    other.backend_.reset();
}

BackendLease& BackendLease::operator=(BackendLease&& other) {
    if (this != &other) {
        reset();
        backend_ = other.backend_;
        other.backend_.reset();
    }
    return *this;
}

BackendLease::~BackendLease() {
    reset();
}

void BackendLease::reset() {
    if (backend_) {
        backend_->release();
        backend_.reset();
    }
}

//将配置转为长期存活的Backend对象；空池无法提供服务，因此直接拒绝启动。
BackendPool::BackendPool(const std::vector<BackendConfig>& configs)
    : backends_(configs.size()), tieBreaker_(0) {
    if (configs.empty()) {
        throw std::runtime_error("backend pool cannot be empty");
    }
    std::vector<bool> draining;
    draining.reserve(configs.size());
    std::vector<std::size_t> hostnames;
    for (std::size_t i = 0; i < configs.size(); ++i) {
        draining.push_back(configs[i].draining);
        if (isNumericAddress(configs[i].host)) {
            backends_[i] = std::make_shared<Backend>(configs[i]);
        } else {
            hostnames.push_back(i);
        }
    }

    //预分配后按原下标写入。调用线程和后台任务各自处理不同槽位。
    const auto resolve = [&](std::size_t begin, std::size_t end) {
        for (std::size_t i = begin; i < end; ++i) {
            const std::size_t index = hostnames[i];
            backends_[index] = std::make_shared<Backend>(configs[index]);
        }
    };
    const std::size_t middle = hostnames.size() / 2;
    if (middle == 0) {
        resolve(0, hostnames.size());
    } else {
        //保留 future，启动服务前等待结果并传播解析异常。
        auto pending = std::async(std::launch::async | std::launch::deferred, resolve, middle, hostnames.size());
        resolve(0, middle);
        pending.get();
    }
    auto routing = buildRouting(std::move(draining));
    routing->generation = 1;
    routing_ = std::move(routing);
}

std::shared_ptr<BackendRouting> BackendPool::buildRouting(std::vector<bool> draining) const {
    auto next = std::make_shared<BackendRouting>();
    next->draining = std::move(draining);
    next->candidates.reserve(backends_.size());
    for (std::size_t i = 0; i < backends_.size(); ++i) {
        if (!next->draining[i]) {
            next->candidates.push_back(backends_[i]);
        }
    }
    return next;
}

//从健康节点中选择 active/weight 最小者，并在同一临界区内创建租约。
BackendLease BackendPool::acquire() {
    //选择与占用必须在同一临界区完成，避免并发接入时多个工作线程同时命中同一节点。
    std::lock_guard<std::mutex> lock(selectionMutex_);
    std::shared_ptr<Backend> selected;
    const auto& candidates = routing_->candidates;
    if (candidates.empty()) {
        return BackendLease(selected);
    }
    const std::size_t start = tieBreaker_.fetch_add(1) % candidates.size();

    for (std::size_t offset = 0; offset < candidates.size(); ++offset) {
        const std::size_t index = (start + offset) % candidates.size();
        const std::shared_ptr<Backend>& candidate = candidates[index];
        if (!candidate->healthy()) {
            continue;
        }
        if (!selected) {
            selected = candidate;
            continue;
        }

        //比较 active/weight，避免浮点运算导致边界误差。
        const std::size_t left = candidate->activeConnections() * selected->weight();
        const std::size_t right = selected->activeConnections() * candidate->weight();
        if (left < right) {
            selected = candidate;
        }
    }

    return BackendLease(selected);
}

std::shared_ptr<const BackendRouting> BackendPool::routing() const {
    std::lock_guard<std::mutex> lock(selectionMutex_);
    return routing_;
}

std::size_t BackendPool::publishDraining(std::vector<bool> draining) {
    if (draining.size() != backends_.size()) {
        throw std::invalid_argument("routing snapshot must describe all backends");
    }
    auto next = buildRouting(std::move(draining));
    std::lock_guard<std::mutex> lock(selectionMutex_);
    if (next->draining == routing_->draining) {
        return routing_->generation;
    }
    next->generation = routing_->generation + 1;
    routing_ = std::move(next);
    return routing_->generation;
}

bool BackendPool::hasHealthyBackend() const {
    return hasHealthyBackend(*routing());
}

bool BackendPool::hasHealthyBackend(const BackendRouting& routing) const {
    return std::any_of(routing.candidates.begin(), routing.candidates.end(),
                       [](const std::shared_ptr<Backend>& backend) { return backend->healthy(); });
}

}
