#ifndef FLUXGATE_NET_H
#define FLUXGATE_NET_H

#include <chrono>
#include <cstdint>
#include <string>
#include <sys/socket.h>
#include <vector>
#include "fluxgate/UniqueFd.h"

namespace fluxgate {

/** @brief 已解析的 TCP 地址，可同时容纳 IPv4 和 IPv6 sockaddr。 */
struct ResolvedEndpoint {
    sockaddr_storage address;
    socklen_t length;
    std::string text; //用于日志显示的 ip:port。
};

/** @brief 非阻塞 connect() 的返回结果。 */
struct ConnectResult {
    int fd;          //新建的后端 Socket，所有权转交给调用者。
    bool connecting; //true 表示 connect 返回 EINPROGRESS，需等待 EPOLLOUT 完成。
};

void setTcpNoDelay(int fd);  //设置 TCP_NODELAY，降低小包交互延迟。

/** @brief 将单调时钟截止时间换算为 poll 的毫秒等待值。 */
int pollTimeoutUntil(std::chrono::steady_clock::time_point deadline, int maximumMs);

/** @brief 向非阻塞 eventfd 发通知，已有待处理通知也视为成功。 */
bool notifyEventFd(int fd);

/** @brief 创建非阻塞监听 Socket，可预设 TCP_NODELAY 和 TCP_DEFER_ACCEPT。 */
int createListenSocket(const std::string& host, std::uint16_t port, int backlog,
                       bool noDelay = false, int deferAcceptSeconds = 0);
int createListenSocket(const ResolvedEndpoint& endpoint, int backlog,
                       bool noDelay = false, int deferAcceptSeconds = 0);

/** @brief 一次性创建同一地址的独立业务监听，任一失败时释放整组。 */
std::vector<UniqueFd> createWorkerListeners(ResolvedEndpoint endpoint, std::size_t count, int backlog,
                                            int deferAcceptSeconds);

/** @brief 使用 getaddrinfo 将主机名和端口解析为 sockaddr。 */
ResolvedEndpoint resolveTcpEndpoint(const std::string& host, std::uint16_t port);

/** @brief 判断该监听地址是否覆盖同端口的 127.0.0.1。 */
bool listenerCoversIpv4Loopback(const ResolvedEndpoint& endpoint);

/** @brief 发起非阻塞后端连接；立即成功或 EINPROGRESS 都视为正常结果。 */
ConnectResult connectNonBlocking(const ResolvedEndpoint& endpoint);

bool isSocketResourceError(int error) noexcept;
bool isConnectResourceError(int error) noexcept;

/** @brief 将 accept 得到的客户端 sockaddr 转换为 ip:port 文本。 */
std::string peerAddress(const sockaddr_storage& address);

}

#endif
