//main.cpp：负责参数解析、监听接入、Worker调度、指标线程和优雅退出。
#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cerrno>
#include <condition_variable>
#include <csignal>
#include <cstring>
#include <fcntl.h>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <poll.h>
#include <pthread.h>
#include <stdexcept>
#include <sys/resource.h>
#include <sys/signalfd.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>
#include "fluxgate/AdmissionBackoff.h"
#include "fluxgate/BackendPool.h"
#include "fluxgate/Config.h"
#include "fluxgate/ConnectionBudget.h"
#include "fluxgate/DispatchHistory.h"
#include "fluxgate/HealthChecker.h"
#include "fluxgate/Logger.h"
#include "fluxgate/ManagementServer.h"
#include "fluxgate/Metrics.h"
#include "fluxgate/Net.h"
#include "fluxgate/SourceTable.h"
#include "fluxgate/TokenBucket.h"
#include "fluxgate/UniqueFd.h"
#include "fluxgate/Worker.h"

namespace {

//在启动线程前设置掩码，所有线程继承，控制信号统一送到主线程的 poll。
fluxgate::UniqueFd createSignalFd() {
    sigset_t signals;
    ::sigemptyset(&signals);
    ::sigaddset(&signals, SIGINT);
    ::sigaddset(&signals, SIGTERM);
    ::sigaddset(&signals, SIGHUP);
    ::sigaddset(&signals, SIGUSR1);
    const int status = ::pthread_sigmask(SIG_BLOCK, &signals, nullptr);
    if (status != 0) {
        throw std::runtime_error(std::string("pthread_sigmask failed: ") + std::strerror(status));
    }
    ::signal(SIGPIPE, SIG_IGN);
    fluxgate::UniqueFd descriptor(::signalfd(-1, &signals, SFD_NONBLOCK | SFD_CLOEXEC));
    if (!descriptor.valid()) {
        throw std::runtime_error(std::string("signalfd failed: ") + std::strerror(errno));
    }
    return descriptor;
}

//趁主线程独占描述符表时预扩容，避免首次突发接入时accept4和上游socket同时等待共享表扩容。
void prepareDescriptorTable(int signalFd, const fluxgate::AppConfig& config) {
    rlimit limit{};
    if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) {
        FG_LOG_WARN("cannot read RLIMIT_NOFILE, skipping fd table preparation: %s", std::strerror(errno));
        return;
    }

    //每条会话至多两个Socket，每个Worker有epoll和eventfd。另计标准流、信号、监听、
    //探测取消通知和一次超额接入，管理端口开启时再计监听、取消通知和一个客户端。
    constexpr std::size_t fixedSlots = 7;
    const std::size_t slots = fixedSlots + 2 * config.maxConnections + 2 * config.workers
                            + config.healthCheckMaxInFlight + (config.managementPort ? 3U : 0U);
    //最多预备16K个槽位，覆盖默认4096条双向会话并限制大配置的启动开销，更大规模由内核按需增长。
    constexpr std::size_t maxStartupSlots = 16384;
    const auto target = std::min<rlim_t>(limit.rlim_cur, std::min(slots, maxStartupSlots));
    if (target <= 64) { //小额度下沿用内核初始表，也避免在软上限为零时做减法。
        return;
    }

    const int last = static_cast<int>(target - 1); //软上限约束的是fd编号加一。
    if (::fcntl(last, F_GETFD) >= 0) {
        //继承的fd已经覆盖目标，避免向更高编号继续查找空位。
        return;
    }
    if (errno != EBADF) {
        FG_LOG_WARN("cannot check fd table slot %d, skipping preparation: %s", last, std::strerror(errno));
        return;
    }
    //复制已有的signalfd即可触发扩表。UniqueFd在返回时释放副本，既不占用连接额度也不修改软上限。
    const fluxgate::UniqueFd temporary(::fcntl(signalFd, F_DUPFD_CLOEXEC, last));
    if (!temporary.valid()) {
        FG_LOG_WARN("cannot prepare fd table for %d slots, continuing on demand: %s", last + 1, std::strerror(errno));
    }
}

struct ControlSignals {
    bool stop;
    bool reload;
    bool rollback;
};

ControlSignals takeControlSignals(int fd) {
    signalfd_siginfo events[4];
    ssize_t count;
    do {
        count = ::read(fd, events, sizeof(events));
    } while (count < 0 && errno == EINTR);

    ControlSignals signals{};
    if (count < 0 && errno == EAGAIN) {
        return signals;
    }
    if (count <= 0) {
        throw std::runtime_error("cannot read control signals");
    }
    const auto received = static_cast<std::size_t>(count) / sizeof(events[0]);
    for (std::size_t i = 0; i < received; ++i) {
        const auto signal = events[i].ssi_signo;
        if (signal == SIGTERM || signal == SIGINT) {
            signals.stop = true;
        } else if (signal == SIGHUP) {
            signals.reload = true;
        } else if (signal == SIGUSR1) {
            signals.rollback = true;
        }
    }
    return signals;
}

void printUsage(const char* program) {
    std::cout << "Usage: " << program << " [-c config] [--check] [--version]\n";
}

struct Options {
    std::string configPath;
    bool checkOnly;
    bool showVersion;

    Options() : configPath("config/fluxgate.conf"), checkOnly(false), showVersion(false) {}
};

//解析命令行，并对未知参数立即报错。
Options parseOptions(int argc, char* argv[]) {
    Options options;
    for (int i = 1; i < argc; ++i) {
        const std::string argument = argv[i];
        if ((argument == "-c" || argument == "--config") && i + 1 < argc) {
            options.configPath = argv[++i];
        } else if (argument == "--check") {
            options.checkOnly = true;
        } else if (argument == "--version" || argument == "-v") {
            options.showVersion = true;
        } else if (argument == "--help" || argument == "-h") {
            printUsage(argv[0]);
            std::exit(0);
        } else {
            throw std::runtime_error("unknown argument: " + argument);
        }
    }
    return options;
}

//后台线程解析配置和地址，主线程负责发布路由和保存回滚点。
class BackendConfigReload {
public:
    BackendConfigReload(const std::string& path, const fluxgate::AppConfig& startup, fluxgate::BackendPool& pool)
        : path_(path), startup_(startup), pool_(pool), requestedAgain_(false), discardPending_(false) {}

    ~BackendConfigReload() {
        if (!loader_.joinable()) {
            return;
        }
        if (pending_.wait_for(std::chrono::seconds(0)) == std::future_status::ready) {
            loader_.join();
        } else {
            //进程退出无需等待系统 DNS。任务只持有配置和视图副本，无法发布路由。
            loader_.detach();
        }
    }

    void request() {
        if (pending_.valid()) {
            //加载期间收到多次重载信号时，合并为完成后的一次重载。
            requestedAgain_ = true;
            return;
        }
        try {
            const auto path = path_;
            const auto startup = startup_;
            const auto current = pool_.routing();
            std::packaged_task<std::unique_ptr<fluxgate::BackendRouting>()> load([path, startup, current]() {
                const auto configs = fluxgate::ConfigLoader::loadBackendUpdate(path, startup);
                return fluxgate::BackendPool::prepareRouting(configs, current.get());
            });
            auto result = load.get_future();
            loader_ = std::thread(std::move(load));
            pending_ = std::move(result);
        } catch (const std::exception& error) {
            FG_LOG_WARN("cannot start backend reload: %s", error.what());
        }
    }

    bool pending() const { return pending_.valid(); }

    void rollback() {
        //使回滚前启动的加载结果失效，避免它覆盖恢复后的路由。
        discardPending_ = pending_.valid();
        requestedAgain_ = false;
        if (!previous_) {
            FG_LOG_WARN("no previous backend configuration to roll back");
            return;
        }
        try {
            const auto current = pool_.routing();
            auto restored = fluxgate::BackendPool::prepareRollback(*previous_, *current);
            const auto generation = pool_.publishRouting(std::move(restored));
            FG_LOG_INFO("backend configuration rolled back generation=%zu restored_generation=%zu",
                        generation, previous_->generation);
            previous_.reset();
        } catch (const std::exception& error) {
            FG_LOG_WARN("backend rollback failed: %s", error.what());
        }
    }

    void publishReady() {
        if (!pending_.valid() || pending_.wait_for(std::chrono::seconds(0)) != std::future_status::ready) {
            return;
        }
        loader_.join();
        if (discardPending_) {
            pending_ = {};
            discardPending_ = false;
            FG_LOG_INFO("discarded backend reload started before rollback");
        } else {
            try {
                const auto current = pool_.routing();
                const auto generation = pool_.publishRouting(pending_.get());
                if (current->generation != generation) {
                    previous_ = current;
                }
                FG_LOG_INFO("backend configuration applied generation=%zu", generation);
            } catch (const std::exception& error) {
                FG_LOG_WARN("backend reload rejected: %s", error.what());
            }
        }
        if (requestedAgain_) {
            requestedAgain_ = false;
            request();
        }
    }

private:
    const std::string& path_;
    const fluxgate::AppConfig& startup_;
    fluxgate::BackendPool& pool_;
    bool requestedAgain_;
    bool discardPending_;
    std::shared_ptr<const fluxgate::BackendRouting> previous_;
    std::thread loader_;
    std::future<std::unique_ptr<fluxgate::BackendRouting> > pending_;
};

class ClientDispatcher {
public:
    ClientDispatcher(const std::vector<std::unique_ptr<fluxgate::Worker> >& workers, std::size_t acceptBatch,
                     int waitUs)
        : workers_(workers),
          batchSize_(std::max<std::size_t>(1, std::min<std::size_t>(16, acceptBatch / workers.size()))),
          nextWorker_(0),
          remaining_(batchSize_),
          waitThreshold_(waitUs),
          history_(waitUs && workers.size() > 1 ? workers.size() : 0),
          wakeState_(workers.size(), WakeState::Idle) {
        workersToWake_.reserve(workers.size());
    }

    bool dispatch(fluxgate::ClientConnection& client) {
        const auto started = client.dispatchedAt;
        if (!history_.empty() && remaining_ == batchSize_) {
            //只在批次边界比较相邻队列。深度是调度提示，入队结果才决定连接归属。
            const auto depth = workers_[nextWorker_]->pendingConnections();
            const auto adjacent = nextWorker_ + 1 == workers_.size() ? 0 : nextWorker_ + 1;
            if (depth && history_[nextWorker_].preferNext(depth, history_[adjacent],
                    workers_[adjacent]->pendingConnections(), started, waitThreshold_)) {
                advance();
            }
        }
        for (std::size_t tried = 0; tried < workers_.size(); ++tried) {
            if (workers_[nextWorker_]->tryEnqueue(client)) {
                if (!history_.empty()) {
                    history_[nextWorker_].record(started);
                }
                auto& state = wakeState_[nextWorker_];
                if (state == WakeState::Idle) {
                    state = WakeState::Pending;
                    workersToWake_.push_back(nextWorker_);
                } else if (state == WakeState::Notified) {
                    state = WakeState::PendingAgain;
                }
                if (--remaining_ == 0) {
                    //一个 Worker 的首批任务填满后即可与 Acceptor 并行接管连接。
                    if (state == WakeState::Pending) {
                        workers_[nextWorker_]->wake();
                        state = WakeState::Notified;
                    }
                    advance();
                }
                return true;
            }
            advance();
        }
        return false;
    }

    void wakeWorkers() {
        for (const auto index : workersToWake_) {
            //仅有提前通知且之后未追加连接时，可以省去本批的末尾唤醒。
            if (wakeState_[index] != WakeState::Notified) {
                workers_[index]->wake();
            }
            wakeState_[index] = WakeState::Idle;
        }
        workersToWake_.clear();
    }

private:
    //有限的连续接入保留 Worker 的局部性，达到额度或当前队列不可用时向后轮转。
    void advance() {
        if (++nextWorker_ == workers_.size()) {
            nextWorker_ = 0;
        }
        remaining_ = batchSize_;
    }

    const std::vector<std::unique_ptr<fluxgate::Worker> >& workers_;
    const std::size_t batchSize_;
    std::size_t nextWorker_;
    std::size_t remaining_;
    const std::chrono::microseconds waitThreshold_;
    std::vector<fluxgate::DispatchHistory> history_;
    enum class WakeState { Idle, Pending, Notified, PendingAgain };
    std::vector<WakeState> wakeState_;
    std::vector<std::size_t> workersToWake_;
};

class StatsReporter {
public:
    StatsReporter(const fluxgate::Metrics& metrics, const fluxgate::BackendPool& pool,
                  const fluxgate::ConnectionBudget& budget,
                  const std::vector<std::unique_ptr<fluxgate::Worker> >& workers, int intervalSeconds)
        : stopping_(false) {
        if (intervalSeconds > 0) {
            thread_ = std::thread(&StatsReporter::report, this, std::cref(metrics), std::cref(pool), std::cref(budget),
                                  std::cref(workers), std::chrono::seconds(intervalSeconds));
        }
    }

    ~StatsReporter() {
        stop();
    }

    void stop() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        condition_.notify_one();
        if (thread_.joinable()) {
            thread_.join();
        }
    }

private:
    void report(const fluxgate::Metrics& metrics, const fluxgate::BackendPool& pool,
                const fluxgate::ConnectionBudget& budget,
                const std::vector<std::unique_ptr<fluxgate::Worker> >& workers, std::chrono::seconds interval) {
        std::unique_lock<std::mutex> lock(mutex_);
        while (!condition_.wait_for(lock, interval, [this]() { return stopping_; })) {
            lock.unlock();
            std::size_t pending = 0;
            for (const auto& worker : workers) {
                pending += worker->pendingConnections();
            }
            const auto routing = pool.routing();
            FG_LOG_INFO("metrics %s connections_in_use=%zu connection_limit=%zu pending=%zu routing_generation=%zu",
                        metrics.snapshot().c_str(), budget.inUse(), budget.limit(), pending, routing->generation);
            for (const auto& route : routing->backends) {
                const auto& backend = route.backend;
                FG_LOG_INFO("backend=%s healthy=%s active=%zu total=%llu failed=%llu weight=%zu draining=%s",
                            backend->name().c_str(), backend->healthy() ? "yes" : "no",
                            backend->activeConnections(),
                            static_cast<unsigned long long>(backend->totalConnections()),
                            static_cast<unsigned long long>(backend->failedConnections()),
                            route.weight, route.draining ? "yes" : "no");
            }
            lock.lock();
        }
    }

    bool stopping_;
    std::mutex mutex_;
    std::condition_variable condition_;
    std::thread thread_;
};

}

//进程入口按“配置 -> 资源初始化 -> 启动线程 -> accept 循环 -> 反向停止”的顺序管理生命周期。
int main(int argc, char* argv[]) {
    try {
        const Options options = parseOptions(argc, argv);
        if (options.showVersion) {
            std::cout << "FluxGate 1.2.0\n";
            return 0;
        }

        const fluxgate::AppConfig config = fluxgate::ConfigLoader::load(options.configPath);
        fluxgate::Logger::instance().setLevel(fluxgate::Logger::parseLevel(config.logLevel));
        fluxgate::UniqueFd signalFd;
        if (!options.checkOnly) {
            signalFd = createSignalFd();
            prepareDescriptorTable(signalFd.get(), config);
        }
        const auto listenEndpoint = fluxgate::resolveTcpEndpoint(config.listenHost, config.listenPort);
        if (config.managementPort == config.listenPort && fluxgate::listenerCoversIpv4Loopback(listenEndpoint)) {
            throw std::runtime_error("management_port conflicts with the data listener on 127.0.0.1:" +
                                     std::to_string(config.managementPort));
        }
        fluxgate::BackendPool backendPool(config.backends);

        if (options.checkOnly) {
            std::cout << "configuration is valid; resolved " << backendPool.routing()->backends.size() << " backend(s); "
                      << config.workers << " worker(s)\n";
            return 0;
        }

        fluxgate::UniqueFd listenFd(fluxgate::createListenSocket(listenEndpoint, config.backlog,
                                                               true, config.deferAcceptSeconds));
        fluxgate::Metrics metrics(config.workers, config.latencySampleInterval);
        fluxgate::ConnectionBudget budget(config.maxConnections);
        fluxgate::ConnectionBudget connectingBudget(config.maxConnecting);
        fluxgate::BufferBudget bufferBudget(config.bufferBudgetBytes);
        //表中预算被排队连接和会话引用，销毁顺序必须晚于所有Worker。
        const bool trackSources = config.sourceRate || config.sourceMaxConnections;
        fluxgate::SourceTable sources(config.sourceTableCapacity, std::chrono::seconds(config.sourceIdleSeconds),
                                       config.sourceRate, config.sourceBurst);
        fluxgate::AdmissionBackoff backoff;
        fluxgate::HealthChecker healthChecker(backendPool, config);

        std::vector<std::unique_ptr<fluxgate::Worker> > workers;
        workers.reserve(config.workers);
        for (std::size_t i = 0; i < config.workers; ++i) {
            workers.push_back(std::unique_ptr<fluxgate::Worker>(
                new fluxgate::Worker(i, config, backendPool, metrics, backoff, connectingBudget, bufferBudget)));
            workers.back()->start();
        }
        healthChecker.start();

        StatsReporter statsReporter(metrics, backendPool, budget, workers, config.statsIntervalSeconds);
        std::unique_ptr<fluxgate::ManagementServer> management;
        if (config.managementPort != 0) {
            management.reset(new fluxgate::ManagementServer(config.managementPort, metrics, backendPool,
                                                             budget, backoff, workers));
            FG_LOG_INFO("management listening on 127.0.0.1:%u", static_cast<unsigned int>(config.managementPort));
        }

        FG_LOG_INFO("FluxGate listening on %s:%u with %zu worker(s) and %zu backend(s)",
                    config.listenHost.c_str(), static_cast<unsigned int>(config.listenPort),
                    config.workers, config.backends.size());

        pollfd descriptors[] = {{signalFd.get(), POLLIN, 0}, {listenFd.get(), POLLIN, 0}};
        constexpr std::size_t acceptedPerPoll = 64;
        ClientDispatcher dispatcher(workers, acceptedPerPoll, config.dispatchWaitUs);
        fluxgate::LatencySampler admissionSamples(config.latencySampleInterval);
        fluxgate::TokenBucket globalRate(config.admissionRate, config.admissionBurst);
        BackendConfigReload reload(options.configPath, config, backendPool);

        for (;;) {
            const int retryInMs = fluxgate::pollTimeoutUntil(backoff.deadline(), 100);
            descriptors[1].fd = retryInMs > 0 ? -1 : listenFd.get();
            int pollTimeout = retryInMs > 0 ? retryInMs : -1;
            if (reload.pending()) {
                //只有低频配置任务进行中时，才短等以汇合结果。
                pollTimeout = retryInMs > 0 ? std::min(retryInMs, 20) : 20;
            }
            const int ready = ::poll(descriptors, 2, pollTimeout);
            if (ready < 0) {
                if (errno == EINTR) {
                    continue;
                }
                throw std::runtime_error(std::string("poll failed: ") + std::strerror(errno));
            }
            if ((descriptors[0].revents & POLLIN) != 0) {
                const auto signals = takeControlSignals(signalFd.get());
                if (signals.stop) {
                    break;
                }
                if (signals.rollback) {
                    reload.rollback();
                } else if (signals.reload) {
                    reload.request();
                }
            }
            if (((descriptors[0].revents | descriptors[1].revents) & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                throw std::runtime_error("signal or listener descriptor failed");
            }
            reload.publishReady();
            if ((descriptors[1].revents & POLLIN) == 0) {
                continue;
            }

            //每批接入后重新检查信号，持续有新连接时也能进入排空。
            for (std::size_t accepted = 0; accepted < acceptedPerPoll && !backoff.active(); ++accepted) {
                sockaddr_storage address;
                std::memset(&address, 0, sizeof(address));
                socklen_t length = sizeof(address);
                fluxgate::UniqueFd clientFd(::accept4(listenFd.get(), reinterpret_cast<sockaddr*>(&address), &length,
                                                      SOCK_NONBLOCK | SOCK_CLOEXEC));
                if (!clientFd.valid()) {
                    const int error = errno;
                    if (error == EAGAIN || error == EWOULDBLOCK) {
                        break;
                    }
                    if (error == EINTR) {
                        continue;
                    }
                    if (fluxgate::isSocketResourceError(error)) {
                        metrics.onAcceptResourceExhaustion();
                        if (backoff.pause()) {
                            FG_LOG_WARN("accept4 resource exhaustion: %s", std::strerror(error));
                        }
                    } else {
                        FG_LOG_WARN("accept4 failed: %s", std::strerror(error));
                    }
                    break;
                }

                metrics.onAccepted();
                //在分配额度和格式化地址前限制接入尝试。关闭时跳过读钟。
                using Clock = std::chrono::steady_clock;
                const auto now = config.admissionRate || trackSources ? Clock::now() : Clock::time_point{};
                if (config.admissionRate && !globalRate.take(now) &&
                    metrics.rejectLimit(fluxgate::RejectReason::GlobalRate, config.admissionObserveOnly)) {
                    continue;
                }
                auto permit = budget.tryAcquire();
                if (!permit) {
                    metrics.onRejected(fluxgate::RejectReason::ConnectionBudget);
                    continue;
                }
                fluxgate::ClientConnection client(std::move(permit), std::move(clientFd), {});
                if (trackSources) {
                    fluxgate::SourceTable::Entry* source = nullptr;
                    try {
                        source = sources.lookup(address, now);
                    } catch (const std::bad_alloc&) {
                        //新增条目无法分配时与容量耗尽使用同一策略，已有来源仍可转发。
                    }
                    if (!source) {
                        if (metrics.rejectLimit(fluxgate::RejectReason::SourceTable, config.admissionObserveOnly)) {
                            continue;
                        }
                    } else {
                        if (!source->rate.take(now) &&
                            metrics.rejectLimit(fluxgate::RejectReason::SourceRate, config.admissionObserveOnly)) {
                            continue;
                        }
                        if (config.sourceMaxConnections) {
                            //只有本线程能增加来源占用。Worker并发归还只会减少占用。
                            if (source->clients.inUse() >= config.sourceMaxConnections &&
                                metrics.rejectLimit(fluxgate::RejectReason::SourceLimit, config.admissionObserveOnly)) {
                                continue;
                            }
                            client.sourcePermit = source->clients.tryAcquire();
                        }
                    }
                }
                client.address = fluxgate::peerAddress(address);
                //派发重试仍属于同一次接入，时间戳只在首次投递前获取。
                client.latencySampled = admissionSamples.next();
                if (config.queueTimeoutMs || (config.dispatchWaitUs && workers.size() > 1) || client.sampled()) {
                    client.dispatchedAt = std::chrono::steady_clock::now();
                }
                if (!dispatcher.dispatch(client)) {
                    metrics.onRejected(fluxgate::RejectReason::PendingQueue);
                }
            }
            dispatcher.wakeWorkers();
        }

        if (management) {
            management->beginDrain();
        }
        listenFd.reset();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(config.shutdownTimeoutMs);
        for (const auto& worker : workers) {
            worker->drainUntil(deadline);
        }
        FG_LOG_INFO("shutdown requested drain_timeout_ms=%d", config.shutdownTimeoutMs);
        healthChecker.stop();
        healthChecker.join();
        for (const auto& worker : workers) {
            worker->join();
        }

        management.reset();
        statsReporter.stop();
        FG_LOG_INFO("FluxGate stopped; final metrics %s connections_in_use=%zu connection_limit=%zu",
                    metrics.snapshot().c_str(), budget.inUse(), budget.limit());
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "fatal: " << error.what() << '\n';
        return 1;
    }
}
