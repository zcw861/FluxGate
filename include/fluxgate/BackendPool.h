#ifndef FLUXGATE_BACKENDPOOL_H
#define FLUXGATE_BACKENDPOOL_H

#include <memory>
#include <mutex>
#include <vector>
#include "fluxgate/Backend.h"
#include "fluxgate/Config.h"
#include "fluxgate/NonCopyable.h"

namespace fluxgate {

/** @brief 当前代的调度参数与可跨代复用的后端运行状态。 */
struct BackendRoute {
    std::shared_ptr<Backend> backend;
    std::size_t weight;
    bool draining;
};

/** @brief 同一代的完整后端列表和去掉排空节点后的候选索引。 */
struct BackendRouting {
    std::size_t generation;
    std::vector<BackendRoute> backends;
    std::vector<std::size_t> candidates;
};

/**
 * @brief 后端节点的 RAII 占用令牌。
 *
 * 创建令牌时自动增加 Backend::activeConnections，令牌析构或 reset 时自动减少。
 * 这样即使会话创建中途抛出异常，也不会遗漏连接计数回滚。
 */
class BackendLease : private NonCopyable {
public:
    explicit BackendLease(const std::shared_ptr<Backend>& backend);
    BackendLease(BackendLease&& other);
    BackendLease& operator=(BackendLease&& other);
    ~BackendLease();

    Backend* operator->() const { return backend_.get(); }
    Backend& operator*() const { return *backend_; }
    std::shared_ptr<Backend> shared() const { return backend_; }
    bool valid() const { return static_cast<bool>(backend_); }

    /** @brief 提前释放节点占用，并清空令牌。 */
    void reset();

private:
    std::shared_ptr<Backend> backend_; // 保证会话存活期间后端对象不会被销毁。
};

/**
 * @brief 保存全部后端，并执行加权最少连接选择。
 *
 * 调度分数为 active_connections / weight。比较时使用交叉乘法避免浮点误差；
 * 相同分数下使用轮转起点，防止总是偏向配置中的第一个节点。
 */
class BackendPool : private NonCopyable {
public:
    explicit BackendPool(const std::vector<BackendConfig>& configs);

    /**
     * @brief 选择一个健康后端并返回占用令牌。
     * @return 没有健康节点时返回无效 BackendLease。
     */
    BackendLease acquire(const Backend* excluded = nullptr);

    /** @brief 获取可独立持有的不可变路由视图。 */
    std::shared_ptr<const BackendRouting> routing() const;

    /** @brief 解析新增地址并准备新一代路由，等效配置返回空指针。 */
    static std::unique_ptr<BackendRouting> prepareRouting(const std::vector<BackendConfig>& configs,
                                                          const BackendRouting* current);

    /** @brief 复用已解析的上一代配置，重新探测其中曾被移除的端点。 */
    static std::unique_ptr<BackendRouting> prepareRollback(const BackendRouting& saved, const BackendRouting& current);

    /** @brief 发布已准备的路由，返回生效代次。 */
    std::size_t publishRouting(std::unique_ptr<BackendRouting> next);

    /** @brief 判断当前是否至少存在一个可调度节点。 */
    bool hasHealthyBackend() const;
    /** @brief 使用本池的指定路由代次判断可用性，便于一次采样使用同一视图。 */
    bool hasHealthyBackend(const BackendRouting& routing) const;

private:
    std::shared_ptr<const BackendRouting> routing_;  //仅在调度锁内读取或发布。
    std::size_t tieBreaker_;                         //调度锁保护的轮转起点。
    mutable std::mutex selectionMutex_;                //序列化路由发布与选择租约。
};

}

#endif
