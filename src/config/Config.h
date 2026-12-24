#ifndef FLUXGATE_CONFIG_H
#define FLUXGATE_CONFIG_H

#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace fluxgate {

/** @brief 单个后端节点的静态配置。 */
struct BackendConfig {
    std::string name;  //日志和指标中使用的唯一名称。
    std::string host;  //IPv4、IPv6 或可解析主机名。
    std::uint16_t port;
    std::size_t weight; //加权最少连接算法中的容量权重，必须大于 0。
    bool draining;      //停止为节点分配新会话，保留已获得租约的会话。
    std::string healthHttpPath; //为空时只探测 TCP，配置路径时额外验证 HTTP 200。

    BackendConfig() : port(0), weight(1), draining(false) {}

    BackendConfig(std::string backendName, std::string address, std::uint16_t backendPort,
                  std::size_t backendWeight, bool startDraining = false)
        : name(std::move(backendName)), host(std::move(address)), port(backendPort),
          weight(backendWeight), draining(startDraining) {}
};

enum class ListenerMode { Automatic, Single, ReusePort };

/** @brief FluxGate 启动后使用的完整配置对象。 */
struct AppConfig {
    std::string listenHost;                  //代理监听地址。
    std::uint16_t listenPort;                //代理监听端口。
    std::uint16_t managementPort;            //本机管理端口，0 表示关闭。
    std::size_t workers;                     //Worker Reactor线程数量。
    int backlog;                             //listen()等待 accept 的全连接队列提示值。
    ListenerMode listenerMode;               //启动时选择单监听或每Worker独立监听。
    int deferAcceptSeconds;                  //0 为普通接入，正值启用 TCP_DEFER_ACCEPT。
    std::size_t maxConnections;              //整个进程的待接入、建连和转发总预算。
    std::size_t pendingPerWorker;            //单个 Worker 的待接入队列容量。
    std::size_t maxEvents;                   //每个Worker单次epoll_wait最大事件数。
    std::size_t bufferSize;                  //每个转发方向的缓冲区容量上限。
    std::size_t bufferInitialSize;           //分级缓冲初始大小，0保留固定容量。
    std::size_t bufferBudgetBytes;           //进程双向缓冲区总额度，0不限制。
    std::size_t initialBufferBytes() const { return bufferInitialSize ? bufferInitialSize : bufferSize; }
    std::size_t sessionCachePerWorker;       //每个Worker最多保留的空闲会话存储块数。
    int connectTimeoutMs;                    //业务连接后端的超时时间。
    bool connectRetry;                       //建连失败时是否允许切换到另一个已确认健康的节点。
    int idleTimeoutSeconds;                  //会话无读写活动后的清理时间。
    int shutdownTimeoutMs;                   //停止接入后为存量连接保留的排空时间。
    int statsIntervalSeconds;                //指标日志输出周期，0表示关闭周期输出。
    std::size_t admissionRate;           //全局每秒新接入数，0关闭。
    std::size_t admissionBurst;          //突发容量，0使用每秒速率。
    bool admissionObserveOnly;           //仅统计可选接入限制，不放宽硬资源上限。
    std::size_t sourceRate;              //每个直连来源的每秒接入数。
    std::size_t sourceBurst;             //单来源突发容量。
    std::size_t sourceTableCapacity;     //来源表条目上限。
    std::size_t sourceIdleSeconds;       //来源条目空闲回收时间。
    std::size_t sourceMaxConnections;    //同一来源的在用连接上限，0关闭。
    std::size_t maxConnecting;           //全局业务上游在途建连数，0关闭。
    int queueTimeoutMs;                  //派发至出队的最长等待，0关闭。
    int dispatchWaitUs;                  //新批次避开积压队列的等待阈值，0关闭。
    bool adaptiveBatch;                  //根据当前就绪I/O与积压调整接管量。
    int warningIntervalMs;               //重复接入告警间隔，0逐条记录。
    std::size_t latencySampleInterval;        //每组采样一次，0关闭，1全量。
    int healthCheckIntervalMs;               //主动探测周期。
    int healthCheckTimeoutMs;                //单次TCP探测超时。
    std::size_t healthCheckMaxInFlight;       //同时进行的 TCP 探测上限。
    std::size_t healthCheckFailureThreshold; //连续失败多少次后摘除。
    std::size_t healthCheckSuccessThreshold; //连续成功多少次后恢复。
    std::size_t passiveFailureThreshold;     //探测周期内业务建连失败多少次后摘除，0 为关闭。
    std::string logLevel;                    //debug/info/warn/error。
    std::vector<BackendConfig> backends;     //至少包含一个后端节点。

    /** @brief 构造包含安全默认值的配置，文件中未出现的项目使用这些默认值。 */
    AppConfig();

    //等全部配置解析完后再按实际Worker数判断，不能依赖INI字段出现顺序。
    bool useWorkerListeners() const noexcept {
        if (listenerMode != ListenerMode::Automatic) {
            return listenerMode == ListenerMode::ReusePort;
        }
        //自动模式保留需要用户态排队等待保护或跨队列改投的部署语义。
        return workers == 4 && queueTimeoutMs == 0 && dispatchWaitUs == 0;
    }
};

/** @brief 严格读取并校验 INI 配置文件。 */
class ConfigLoader {
public:
    /**
     * @brief 解析配置文件并返回 AppConfig。
     * @throws std::runtime_error 文件不存在、字段未知、数值越界或后端配置不完整时抛出。
     */
    static AppConfig load(const std::string& path);

    /** @brief 重新读取后端定义，校验服务和健康探测启动参数。 */
    static std::vector<BackendConfig> loadBackendUpdate(const std::string& path, const AppConfig& startup);
};

}

#endif
