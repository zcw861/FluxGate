//BackendPool.cpp：实现后端 RAII 租约和加权最少连接调度。
#include "fluxgate/BackendPool.h"

#include <algorithm>
#include <arpa/inet.h>
#include <future>
#include <map>
#include <stdexcept>
#include <unordered_set>
#include <utility>

namespace fluxgate {
namespace {

//调用方持有选路锁。两个区间共享最优节点，遇到零连接就停止整个扫描。
const BackendRoute* selectLargePool(const BackendRouting& routing, const Backend* excluded, std::size_t position) {
    const auto& candidates = routing.candidates;
    const auto count = candidates.size();
    const BackendRoute* selected = nullptr;
    //无排空节点时，候选下标就是路由下标。按轮转起点分两段，内层无需逐个判断回绕。
    const bool dense = count == routing.backends.size();
    std::size_t selectedUpper = 0;
    const auto scan = [&](std::size_t begin, std::size_t end) {
        for (std::size_t i = begin; i < end; ++i) {
            const auto& candidate = routing.backends[dense ? i : candidates[i]];
            if (candidate.backend.get() == excluded ||
                !(excluded ? candidate.backend->healthy() : candidate.backend->routable())) {
                continue;
            }

            const auto active = candidate.backend->activeConnections();
            if (selected) {
                //新增租约由选路锁串行化，归还可并发发生。因此上次读数是上界。
                //按active/weight交叉相乘。连上界都无法严格胜出时，保留先遇到的节点。
                const auto score = active * selected->weight;
                if (score >= selectedUpper * candidate.weight) {
                    continue;
                }
                selectedUpper = selected->backend->activeConnections();
                if (selectedUpper == 0) {
                    return true;
                }
                if (score >= selectedUpper * candidate.weight) {
                    continue;
                }
            }
            selected = &candidate;
            selectedUpper = active;
            if (active == 0) {
                return true;
            }
        }
        return false;
    };
    if (!scan(position, count)) {
        scan(0, position);
    }

    return selected;
}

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
BackendLease::BackendLease(BackendLease&& other) : backend_(std::move(other.backend_)) {}

BackendLease& BackendLease::operator=(BackendLease&& other) {
    if (this != &other) {
        reset();
        backend_ = std::move(other.backend_);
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

BackendPool::BackendPool(const std::vector<BackendConfig>& configs) : tieBreaker_(0) {
    auto initial = prepareRouting(configs, nullptr);
    initial->generation = 1;
    routing_ = std::move(initial);
}

std::unique_ptr<BackendRouting> BackendPool::prepareRouting(const std::vector<BackendConfig>& configs,
                                                            const BackendRouting* current) {
    if (configs.empty()) {
        throw std::runtime_error("backend pool cannot be empty");
    }

    std::unique_ptr<BackendRouting> next(new BackendRouting());
    next->generation = current ? current->generation : 0;
    next->backends.reserve(configs.size());
    std::map<std::string, const BackendConfig*> remaining;
    for (const auto& config : configs) {
        if (!remaining.emplace(config.name, &config).second) {
            throw std::runtime_error("duplicate backend name: " + config.name);
        }
    }

    std::vector<std::pair<std::size_t, const BackendConfig*> > hostnames;
    const auto append = [&](const BackendConfig& config, const std::shared_ptr<Backend>& existing) {
        next->backends.push_back({existing, config.weight, config.draining});
        if (existing) {
            return;
        }
        if (isNumericAddress(config.host)) {
            next->backends.back().backend = std::make_shared<Backend>(config, current == nullptr);
        } else {
            hostnames.emplace_back(next->backends.size() - 1, &config);
        }
    };

    //保留节点顺序，沿用地址和探针配置相同的节点状态。
    if (current) {
        for (const auto& route : current->backends) {
            const auto match = remaining.find(route.backend->name());
            if (match == remaining.end()) {
                continue;
            }
            const auto& config = *match->second;
            const bool sameProbe = config.host == route.backend->host() && config.port == route.backend->port() &&
                                   config.healthHttpPath == route.backend->healthHttpPath();
            append(config, sameProbe ? route.backend : nullptr);
            remaining.erase(match);
        }
    }
    for (const auto& config : configs) {
        if (remaining.count(config.name) != 0) {
            append(config, nullptr);
        }
    }

    //预分配后按原下标写入。调用线程和后台任务各自处理不同槽位。
    const auto resolve = [&](std::size_t begin, std::size_t end) {
        for (std::size_t i = begin; i < end; ++i) {
            const auto& hostname = hostnames[i];
            next->backends[hostname.first].backend = std::make_shared<Backend>(*hostname.second, current == nullptr);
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
    if (current && next->backends.size() == current->backends.size() &&
        std::equal(next->backends.begin(), next->backends.end(), current->backends.begin(),
                   [](const BackendRoute& first, const BackendRoute& second) {
                       return first.backend == second.backend && first.weight == second.weight &&
                              first.draining == second.draining;
                   })) {
        return nullptr;
    }

    //排空节点仍保留在路由视图中供探测和监控使用，但不参与新连接选路。
    next->candidates.reserve(next->backends.size());
    for (std::size_t i = 0; i < next->backends.size(); ++i) {
        if (!next->backends[i].draining) {
            next->candidates.push_back(i);
        }
    }
    return next;
}

std::unique_ptr<BackendRouting> BackendPool::prepareRollback(const BackendRouting& saved,
                                                             const BackendRouting& current) {
    std::unordered_set<const Backend*> installed;
    for (const auto& route : current.backends) {
        installed.insert(route.backend.get());
    }

    std::unique_ptr<BackendRouting> next(new BackendRouting(saved));
    next->generation = current.generation;
    for (auto& route : next->backends) {
        const auto& backend = *route.backend;
        if (installed.count(&backend) == 0) {
            BackendConfig config(backend.name(), backend.host(), backend.port(), route.weight, route.draining);
            config.healthHttpPath = backend.healthHttpPath();
            //恢复可达地址，健康状态由新一轮探测确认，旧租约继续使用旧对象。
            route.backend = std::make_shared<Backend>(config, backend.endpoint(), false);
        }
    }
    return next;
}

//从可选节点中选择 active/weight 最小者。故障切换只使用已确认健康的备用节点。
BackendLease BackendPool::acquire(const Backend* excluded) {
    //选择与占用必须在同一临界区完成，避免并发接入时多个工作线程同时命中同一节点。
    std::lock_guard<std::mutex> lock(selectionMutex_);
    const BackendRoute* selected = nullptr;
    const auto& candidates = routing_->candidates;
    const std::size_t count = candidates.size();
    if (count == 0) {
        return BackendLease(nullptr);
    }
    std::size_t position = tieBreaker_++ % count;
    //小池沿用紧凑的轮转循环。只有大池能稳定摊薄分段扫描和上界判断的开销。
    constexpr std::size_t largePool = 192;
    if (count >= largePool) {
        selected = selectLargePool(*routing_, excluded, position);
        return selected ? BackendLease(selected->backend) : BackendLease(nullptr);
    }

    for (std::size_t remaining = count; remaining > 0; --remaining) {
        const auto& candidate = routing_->backends[candidates[position]];
        if (++position == count) {
            position = 0;
        }
        if (candidate.backend.get() == excluded ||
            !(excluded ? candidate.backend->healthy() : candidate.backend->routable())) {
            continue;
        }

        //比较 active/weight，避免浮点运算导致边界误差。
        const auto active = candidate.backend->activeConnections();
        if (!selected || active * selected->weight < selected->backend->activeConnections() * candidate.weight) {
            selected = &candidate;
            //占用由同一把锁保护，为零的计数在本轮扫描中不会增长。
            if (active == 0) {
                break;
            }
        }
    }

    return selected ? BackendLease(selected->backend) : BackendLease(nullptr);
}

std::shared_ptr<const BackendRouting> BackendPool::routing() const {
    std::lock_guard<std::mutex> lock(selectionMutex_);
    return routing_;
}

std::size_t BackendPool::publishRouting(std::unique_ptr<BackendRouting> next) {
    if (!next) {
        return routing()->generation;
    }
    const auto baseGeneration = next->generation;
    const auto generation = ++next->generation;
    std::shared_ptr<const BackendRouting> published(std::move(next));
    std::lock_guard<std::mutex> lock(selectionMutex_);
    //后台任务可能基于回滚前的旧视图准备路由，发布时核对代次。
    if (baseGeneration != routing_->generation) {
        throw std::invalid_argument("routing update was prepared from an older generation");
    }
    routing_.swap(published);
    return generation;
}

bool BackendPool::hasHealthyBackend() const {
    return hasHealthyBackend(*routing());
}

bool BackendPool::hasHealthyBackend(const BackendRouting& routing) const {
    return std::any_of(routing.candidates.begin(), routing.candidates.end(),
                       [&routing](std::size_t index) { return routing.backends[index].backend->healthy(); });
}

}
