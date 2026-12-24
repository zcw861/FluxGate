//Config.cpp：实现严格的 INI 配置解析、默认值和参数范围校验。
#include "fluxgate/Config.h"

#include <algorithm>
#include <cerrno>
#include <cctype>
#include <fcntl.h>
#include <fstream>
#include <limits>
#include <map>
#include <sched.h>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <sys/stat.h>
#include <thread>
#include <tuple>
#include <unistd.h>
#include "fluxgate/UniqueFd.h"

namespace fluxgate {
namespace {

const unsigned int maxWorkers = 128;

std::size_t automaticWorkerCount() {
    unsigned int count = std::thread::hardware_concurrency();
    cpu_set_t allowed;
    CPU_ZERO(&allowed);
    if (::sched_getaffinity(0, sizeof(allowed), &allowed) == 0) {
        const auto available = static_cast<unsigned int>(CPU_COUNT(&allowed));
        if (available > 0) {
            count = count == 0 ? available : std::min(count, available);
        }
    }
    return std::max(1U, std::min(count, maxWorkers));
}

//去除行首行尾空白，便于容忍常见INI排版。
std::string trim(const std::string& value) {
    std::string::const_iterator begin = value.begin();
    while (begin != value.end() && std::isspace(static_cast<unsigned char>(*begin)) != 0) {
        ++begin;
    }

    std::string::const_iterator end = value.end();
    while (end != begin && std::isspace(static_cast<unsigned char>(*(end - 1))) != 0) {
        --end;
    }
    return std::string(begin, end);
}

//节名和键名统一转为小写，使配置关键字大小写不敏感。
std::string lower(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
    return value;
}

//严格解析十进制整数：必须完整消费字符串并处于配置允许范围。
long parseLong(const std::string& value, const std::string& key, long minimum, long maximum) {
    std::size_t consumed = 0;
    long result = 0;
    try {
        result = std::stol(value, &consumed, 10);
    } catch (const std::exception&) {
        throw std::runtime_error("invalid integer for '" + key + "': " + value);
    }
    if (consumed != value.size() || result < minimum || result > maximum) {
        throw std::runtime_error("value out of range for '" + key + "': " + value);
    }
    return result;
}

//将[server]的键映射到 AppConfig；未知键直接报错，避免拼写错误被静默忽略。
void assignServerValue(AppConfig& config, const std::string& key, const std::string& value) {
    if (key == "listen_host") {
        config.listenHost = value;
    } else if (key == "listen_port") {
        config.listenPort = static_cast<std::uint16_t>(parseLong(value, key, 1, 65535));
    } else if (key == "management_port") {
        config.managementPort = static_cast<std::uint16_t>(parseLong(value, key, 0, 65535));
    } else if (key == "workers") {
        config.workers = lower(value) == "auto"
            ? automaticWorkerCount()
            : static_cast<std::size_t>(parseLong(value, key, 1, maxWorkers));
    } else if (key == "backlog") {
        config.backlog = static_cast<int>(parseLong(value, key, 16, 65535));
    } else if (key == "reuse_port") {
        config.listenerMode = lower(value) == "auto" ? ListenerMode::Automatic
            : (parseLong(value, key, 0, 1) == 1 ? ListenerMode::ReusePort : ListenerMode::Single);
    } else if (key == "defer_accept_seconds") {
        config.deferAcceptSeconds = static_cast<int>(parseLong(value, key, 0, 60));
    } else if (key == "max_connections") {
        config.maxConnections = static_cast<std::size_t>(parseLong(value, key, 1, 1000000));
    } else if (key == "pending_per_worker") {
        config.pendingPerWorker = static_cast<std::size_t>(parseLong(value, key, 1, 65536));
    } else if (key == "max_events") {
        config.maxEvents = static_cast<std::size_t>(parseLong(value, key, 16, 65536));
    } else if (key == "buffer_size") {
        config.bufferSize = static_cast<std::size_t>(parseLong(value, key, 4096, 16 * 1024 * 1024));
    } else if (key == "buffer_initial_size") {
        config.bufferInitialSize = static_cast<std::size_t>(parseLong(value, key, 0, 16 * 1024 * 1024));
    } else if (key == "buffer_budget_bytes") {
        config.bufferBudgetBytes = static_cast<std::size_t>(parseLong(value, key, 0, std::numeric_limits<long>::max()));
    } else if (key == "session_cache_per_worker") {
        config.sessionCachePerWorker = static_cast<std::size_t>(parseLong(value, key, 0, 4096));
    } else if (key == "connect_timeout_ms") {
        config.connectTimeoutMs = static_cast<int>(parseLong(value, key, 50, 60000));
    } else if (key == "connect_retry") {
        config.connectRetry = parseLong(value, key, 0, 1) == 1;
    } else if (key == "idle_timeout_seconds") {
        config.idleTimeoutSeconds = static_cast<int>(parseLong(value, key, 1, 86400));
    } else if (key == "shutdown_timeout_ms") {
        config.shutdownTimeoutMs = static_cast<int>(parseLong(value, key, 0, 60000));
    } else if (key == "stats_interval_seconds") {
        config.statsIntervalSeconds = static_cast<int>(parseLong(value, key, 0, 3600));
    } else if (key == "admission_rate") {
        config.admissionRate = static_cast<std::size_t>(parseLong(value, key, 0, 1000000));
    } else if (key == "admission_burst") {
        config.admissionBurst = static_cast<std::size_t>(parseLong(value, key, 0, 1000000));
    } else if (key == "admission_observe_only") {
        config.admissionObserveOnly = parseLong(value, key, 0, 1) == 1;
    } else if (key == "source_rate") {
        config.sourceRate = static_cast<std::size_t>(parseLong(value, key, 0, 1000000));
    } else if (key == "source_burst") {
        config.sourceBurst = static_cast<std::size_t>(parseLong(value, key, 0, 1000000));
    } else if (key == "source_table_capacity") {
        config.sourceTableCapacity = static_cast<std::size_t>(parseLong(value, key, 1, 262144));
    } else if (key == "source_idle_seconds") {
        config.sourceIdleSeconds = static_cast<std::size_t>(parseLong(value, key, 1, 86400));
    } else if (key == "source_max_connections") {
        config.sourceMaxConnections = static_cast<std::size_t>(parseLong(value, key, 0, 1000000));
    } else if (key == "max_connecting") {
        config.maxConnecting = static_cast<std::size_t>(parseLong(value, key, 0, 1000000));
    } else if (key == "queue_timeout_ms") {
        config.queueTimeoutMs = static_cast<int>(parseLong(value, key, 0, 60000));
    } else if (key == "dispatch_wait_us") {
        config.dispatchWaitUs = static_cast<int>(parseLong(value, key, 0, 60000000));
    } else if (key == "adaptive_batch") {
        config.adaptiveBatch = parseLong(value, key, 0, 1) == 1;
    } else if (key == "warning_interval_ms") {
        config.warningIntervalMs = static_cast<int>(parseLong(value, key, 0, 60000));
    } else if (key == "latency_sample_interval") {
        config.latencySampleInterval = static_cast<std::size_t>(parseLong(value, key, 0, 1000000));
    } else if (key == "log_level") {
        config.logLevel = lower(value);
    } else {
        throw std::runtime_error("unknown key in [server]: " + key);
    }
}

//解析[health_check]参数，并限制探测周期、超时和状态阈值。
void assignHealthValue(AppConfig& config, const std::string& key, const std::string& value) {
    if (key == "interval_ms") {
        config.healthCheckIntervalMs = static_cast<int>(parseLong(value, key, 200, 600000));
    } else if (key == "timeout_ms") {
        config.healthCheckTimeoutMs = static_cast<int>(parseLong(value, key, 50, 60000));
    } else if (key == "max_in_flight") {
        config.healthCheckMaxInFlight = static_cast<std::size_t>(parseLong(value, key, 1, 64));
    } else if (key == "failure_threshold") {
        config.healthCheckFailureThreshold = static_cast<std::size_t>(parseLong(value, key, 1, 100));
    } else if (key == "success_threshold") {
        config.healthCheckSuccessThreshold = static_cast<std::size_t>(parseLong(value, key, 1, 100));
    } else if (key == "passive_failure_threshold") {
        config.passiveFailureThreshold = static_cast<std::size_t>(parseLong(value, key, 0, 100));
    } else {
        throw std::runtime_error("unknown key in [health_check]: " + key);
    }
}

}

//默认值可直接用于开发环境，同时为缺省配置提供明确行为。
AppConfig::AppConfig()
    : listenHost("0.0.0.0"),
      listenPort(8080),
      managementPort(0),
      workers(4),
      backlog(1024),
      listenerMode(ListenerMode::Automatic),
      deferAcceptSeconds(0),
      maxConnections(4096),
      pendingPerWorker(1024),
      maxEvents(2048),
      bufferSize(64 * 1024),
      bufferInitialSize(0),
      bufferBudgetBytes(0),
      sessionCachePerWorker(0),
      connectTimeoutMs(3000),
      connectRetry(false),
      idleTimeoutSeconds(60),
      shutdownTimeoutMs(5000),
      statsIntervalSeconds(10),
      admissionRate(0),
      admissionBurst(0),
      admissionObserveOnly(false),
      sourceRate(0),
      sourceBurst(0),
      sourceTableCapacity(4096),
      sourceIdleSeconds(60),
      sourceMaxConnections(0),
      maxConnecting(0),
      queueTimeoutMs(0),
      dispatchWaitUs(0),
      adaptiveBatch(false),
      warningIntervalMs(1000),
      latencySampleInterval(0),
      healthCheckIntervalMs(3000),
      healthCheckTimeoutMs(800),
      healthCheckMaxInFlight(4),
      healthCheckFailureThreshold(3),
      healthCheckSuccessThreshold(2),
      passiveFailureThreshold(0),
      logLevel("info") {}

namespace {

//按行解析配置；遇到新 section 时先提交上一段backend，文件结束后再提交最后一段。
AppConfig parseConfig(std::istream& input) {
    AppConfig config;
    std::string section;
    BackendConfig currentBackend{};
    bool insideBackend = false;
    bool backendHasHost = false;
    bool backendHasPort = false;

    //统一完成后端段校验，防止切换section或到达EOF时遗漏最后一个节点。
    const auto finishBackend = [&]() {
        if (!insideBackend) {
            return;
        }
        if (currentBackend.name.empty() || !backendHasHost || !backendHasPort) {
            throw std::runtime_error("backend section requires name, host and port");
        }
        config.backends.push_back(currentBackend);
    };

    std::string line;
    std::size_t lineNumber = 0;
    while (std::getline(input, line)) {
        ++lineNumber;
        //#和;之后内容作为注释移除。
        const std::size_t comment = line.find_first_of("#;");
        if (comment != std::string::npos) {
            line.erase(comment);
        }
        line = trim(line);
        if (line.empty()) {
            continue;
        }

        if (line.front() == '[' && line.back() == ']') {
            finishBackend();
            insideBackend = false;
            backendHasHost = false;
            backendHasPort = false;
            currentBackend = BackendConfig();

            section = trim(line.substr(1, line.size() - 2));
            const std::string normalized = lower(section);
            if (normalized == "server" || normalized == "health_check") {
                section = normalized;
            } else if (normalized.compare(0, 8, "backend ") == 0) {
                currentBackend.name = trim(section.substr(8));
                if (currentBackend.name.empty()) {
                    throw std::runtime_error("empty backend name at line " + std::to_string(lineNumber));
                }
                section = "backend";
                insideBackend = true;
            } else {
                throw std::runtime_error("unknown section at line " + std::to_string(lineNumber) + ": " + section);
            }
            continue;
        }

        const std::size_t separator = line.find('=');
        if (separator == std::string::npos) {
            throw std::runtime_error("expected key=value at line " + std::to_string(lineNumber));
        }
        const std::string key = lower(trim(line.substr(0, separator)));
        const std::string value = trim(line.substr(separator + 1));
        if (key.empty() || value.empty()) {
            throw std::runtime_error("empty key or value at line " + std::to_string(lineNumber));
        }

        if (section == "server") {
            assignServerValue(config, key, value);
        } else if (section == "health_check") {
            assignHealthValue(config, key, value);
        } else if (section == "backend" && insideBackend) {
            if (key == "host") {
                currentBackend.host = value;
                backendHasHost = true;
            } else if (key == "port") {
                currentBackend.port = static_cast<std::uint16_t>(parseLong(value, key, 1, 65535));
                backendHasPort = true;
            } else if (key == "weight") {
                currentBackend.weight = static_cast<std::size_t>(parseLong(value, key, 1, 1000));
            } else if (key == "draining") {
                const auto normalized = lower(value);
                if (normalized != "true" && normalized != "false") {
                    throw std::runtime_error("draining must be true or false at line " + std::to_string(lineNumber));
                }
                currentBackend.draining = normalized == "true";
            } else if (key == "health_http_path") {
                const auto isInvalid = [](char ch) { return ch < 0x21 || ch > 0x7e; };
                if (value.front() != '/' || value.size() > 256 || std::any_of(value.begin(), value.end(), isInvalid)) {
                    throw std::runtime_error("invalid health_http_path at line " + std::to_string(lineNumber));
                }
                currentBackend.healthHttpPath = value;
            } else {
                throw std::runtime_error("unknown backend key at line " + std::to_string(lineNumber) + ": " + key);
            }
        } else {
            throw std::runtime_error("key appears before a valid section at line " + std::to_string(lineNumber));
        }
    }

    if (input.bad()) {
        throw std::runtime_error("cannot read config file");
    }
    finishBackend();

    if (config.bufferInitialSize && (config.bufferInitialSize < 4096 || config.bufferInitialSize > config.bufferSize)) {
        throw std::runtime_error("buffer_initial_size must be 0 or between 4096 and buffer_size");
    }
    if (config.bufferBudgetBytes && config.bufferBudgetBytes < 2 * config.initialBufferBytes()) {
        throw std::runtime_error("buffer_budget_bytes must cover both initial buffers");
    }
    //直接接管没有跨线程派发队列，不能静默绕过已配置的等待保护。
    if (config.listenerMode == ListenerMode::ReusePort && (config.queueTimeoutMs || config.dispatchWaitUs)) {
        throw std::runtime_error("reuse_port requires queue_timeout_ms=0 and dispatch_wait_us=0");
    }
    if (config.admissionRate == 0 && config.admissionBurst != 0) {
        throw std::runtime_error("admission_burst requires admission_rate");
    }
    //回收前至少能补满一桶，避免过短的空闲期重置突发额度。
    if (config.sourceBurst > static_cast<std::uint64_t>(config.sourceRate) * config.sourceIdleSeconds) {
        throw std::runtime_error("source_burst exceeds source_rate * source_idle_seconds");
    }
    if (config.backends.empty()) {
        throw std::runtime_error("at least one backend is required");
    }
    //超时必须短于探测周期，否则多个探测周期会相互重叠。
    if (config.healthCheckTimeoutMs >= config.healthCheckIntervalMs) {
        throw std::runtime_error("health_check.timeout_ms must be smaller than interval_ms");
    }

    std::map<std::string, bool> names;
    for (std::size_t i = 0; i < config.backends.size(); ++i) {
        if (names[config.backends[i].name]) {
            throw std::runtime_error("duplicate backend name: " + config.backends[i].name);
        }
        names[config.backends[i].name] = true;
    }
    return config;
}

bool sameStartupSettings(const AppConfig& first, const AppConfig& second) {
    return std::tie(first.listenHost, first.listenPort, first.managementPort, first.workers, first.backlog,
                    first.listenerMode, first.deferAcceptSeconds,
                    first.maxConnections, first.pendingPerWorker, first.maxEvents, first.bufferSize,
                    first.sessionCachePerWorker,
                    first.bufferInitialSize,
                    first.bufferBudgetBytes,
                    first.connectTimeoutMs, first.connectRetry, first.idleTimeoutSeconds, first.shutdownTimeoutMs,
                    first.admissionRate, first.admissionBurst, first.admissionObserveOnly,
                    first.sourceRate, first.sourceBurst, first.sourceTableCapacity, first.sourceIdleSeconds,
                    first.sourceMaxConnections,
                    first.maxConnecting,
                    first.queueTimeoutMs,
                    first.dispatchWaitUs,
                    first.adaptiveBatch,
                    first.warningIntervalMs,
                    first.statsIntervalSeconds, first.latencySampleInterval,
                    first.healthCheckIntervalMs, first.healthCheckTimeoutMs,
                    first.healthCheckMaxInFlight, first.healthCheckFailureThreshold,
                    first.healthCheckSuccessThreshold, first.passiveFailureThreshold, first.logLevel)
        == std::tie(second.listenHost, second.listenPort, second.managementPort, second.workers, second.backlog,
                    second.listenerMode, second.deferAcceptSeconds,
                    second.maxConnections, second.pendingPerWorker, second.maxEvents, second.bufferSize,
                    second.sessionCachePerWorker,
                    second.bufferInitialSize,
                    second.bufferBudgetBytes,
                    second.connectTimeoutMs, second.connectRetry, second.idleTimeoutSeconds, second.shutdownTimeoutMs,
                    second.admissionRate, second.admissionBurst, second.admissionObserveOnly,
                    second.sourceRate, second.sourceBurst, second.sourceTableCapacity, second.sourceIdleSeconds,
                    second.sourceMaxConnections,
                    second.maxConnecting,
                    second.queueTimeoutMs,
                    second.dispatchWaitUs,
                    second.adaptiveBatch,
                    second.warningIntervalMs,
                    second.statsIntervalSeconds, second.latencySampleInterval,
                    second.healthCheckIntervalMs, second.healthCheckTimeoutMs,
                    second.healthCheckMaxInFlight, second.healthCheckFailureThreshold,
                    second.healthCheckSuccessThreshold, second.passiveFailureThreshold, second.logLevel);
}

AppConfig readReloadConfig(const std::string& path) {
    //非阻塞打开后校验同一个 fd，避免文件被替换为 FIFO 时阻塞重载和退出。
    UniqueFd file(::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK));
    if (!file.valid()) {
        throw std::system_error(errno, std::generic_category(), "cannot open config file: " + path);
    }
    struct stat original;
    if (::fstat(file.get(), &original) != 0 || !S_ISREG(original.st_mode)) {
        throw std::runtime_error("config reload requires a regular file: " + path);
    }
    std::string contents;
    char buffer[4096];
    for (off_t remaining = original.st_size; remaining > 0;) {
        const auto size = static_cast<std::size_t>(std::min(remaining, static_cast<off_t>(sizeof(buffer))));
        const auto readBytes = ::read(file.get(), buffer, size);
        if (readBytes < 0 && errno == EINTR) {
            continue;
        }
        if (readBytes <= 0) {
            throw std::runtime_error("cannot read complete config file: " + path);
        }
        contents.append(buffer, static_cast<std::size_t>(readBytes));
        remaining -= readBytes;
    }
    //读取前后核对大小和修改时间，发现变化时拒绝本次重载。
    struct stat current;
    if (::fstat(file.get(), &current) != 0 || current.st_size != original.st_size ||
        current.st_mtim.tv_sec != original.st_mtim.tv_sec || current.st_mtim.tv_nsec != original.st_mtim.tv_nsec) {
        throw std::runtime_error("config file changed during reload: " + path);
    }
    std::istringstream input(contents);
    return parseConfig(input);
}

}

AppConfig ConfigLoader::load(const std::string& path) {
    std::ifstream input(path.c_str());
    if (!input) {
        throw std::runtime_error("cannot open config file: " + path);
    }
    return parseConfig(input);
}

std::vector<BackendConfig> ConfigLoader::loadBackendUpdate(const std::string& path, const AppConfig& startup) {
    auto config = readReloadConfig(path);
    if (!sameStartupSettings(config, startup)) {
        throw std::runtime_error("reload cannot change server or health check settings");
    }
    return std::move(config.backends);
}

}
