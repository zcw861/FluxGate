//隔离容量实验的C++对照后端，只识别工具发出的固定GET请求。每个进程独占一个事件循环。
#include <cerrno>
#include <cstdint>
#include <iostream>
#include <netinet/in.h>
#include <signal.h>
#include <stdexcept>
#include <string>
#include <sys/epoll.h>
#include <sys/signalfd.h>
#include <system_error>
#include <unordered_map>
#include <utility>
#include "ShortTrace.h"
#include "base/UniqueFd.h"
#include "net/Net.h"

namespace {
using fluxgate::UniqueFd;
using fixture::ShortTrace;
constexpr std::size_t maxHeader = 512;

int checked(int rc, const char* name) {
    if (rc < 0) {
        throw std::system_error(errno, std::generic_category(), name);
    }
    return rc;
}

unsigned number(const std::string& value, unsigned maximum) {
    if (value.empty() || value.size() > 5 || value.find_first_not_of("0123456789") != std::string::npos) {
        throw std::invalid_argument("expected a decimal number");
    }
    const unsigned long n = std::stoul(value);
    if (n > maximum) {
        throw std::invalid_argument("number out of range");
    }
    return static_cast<unsigned>(n);
}

std::string header(const char* type, std::size_t length, bool close) {
    return std::string("HTTP/1.1 200 OK\r\nContent-Type: ") + type + "\r\nContent-Length: " +
           std::to_string(length) + "\r\nConnection: " + (close ? "close" : "keep-alive") + "\r\n\r\n";
}

//与tools/soak_payload.py的逐字节校验保持一致。只构造一份，只读复用。
std::string payloadResponse() {
    constexpr std::size_t length = 256 * 1024;
    std::string data = header("application/octet-stream", length, false);
    data.reserve(data.size() + length);
    for (std::size_t i = 0; i < length; ++i) {
        data.push_back(static_cast<char>(i & 255U));
    }
    return data;
}

struct Connection {
    Connection(UniqueFd socket, unsigned port, ShortTrace& trace)
        : fd(std::move(socket)), peerPort(port), timing(trace) {}

    UniqueFd fd;
    unsigned peerPort;
    ShortTrace& timing;
    std::string input;
    std::string small;
    std::size_t sent = 0;
    bool payload = false;
    bool closeAfter = false;

    bool pending() const { return payload || !small.empty(); }

    bool prepare(const std::string& node) {
        const auto end = input.find("\r\n\r\n");
        if (end == std::string::npos) {
            return input.size() < maxHeader;
        }
        const auto received = timing.enabled() ? ShortTrace::now() : 0;
        //只允许压测工具的固定头部与简单路径，拒绝请求体、额外头字段及需要JSON转义的字符。
        const auto sep = input.find(' ', 4);
        if (input.compare(0, 5, "GET /") || sep >= end) {
            return false;
        }
        const auto path = input.substr(4, sep - 4);
        const auto suffix = input.substr(sep, end - sep);
        closeAfter = suffix == " HTTP/1.1\r\nHost: localhost\r\nConnection: close";
        if ((!closeAfter && suffix != " HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive") ||
            path.find_first_not_of("/abcdefghijklmnopqrstuvwxyz0123456789") != std::string::npos) {
            return false;
        }
        input.erase(0, end + 4);
        payload = path == "/fixture/payload";
        if (payload) {
            return !closeAfter;
        }
        const std::string body = "{\"backend\":\"" + node + "\",\"path\":\"" + path + "\"}";
        small = header("application/json", body.size(), closeAfter) + body;
        if (timing.enabled() && path.compare(0, 7, "/short/") == 0) {
            timing.record(path, peerPort, received);
        }
        return true;
    }

    //每次就绪最多读一段、发一次。未发完只订阅可写，慢读连接不会阻塞其他连接。
    bool step(const std::string& node, const std::string& large) {
        if (!pending()) {
            char buffer[maxHeader];
            const auto rc = ::recv(fd.get(), buffer, maxHeader - input.size(), 0);
            if (rc < 0) {
                return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR;
            }
            if (!rc) {
                return false;
            }
            input.append(buffer, static_cast<std::size_t>(rc));
            if (!prepare(node)) {
                return false;
            }
            if (!pending()) {
                return true;
            }
        }
        const auto& output = payload ? large : small;
        const auto rc = ::send(fd.get(), output.data() + sent, output.size() - sent, MSG_NOSIGNAL);
        if (rc < 0) {
            return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR;
        }
        if (!rc) {
            return false;
        }
        sent += static_cast<std::size_t>(rc);
        if (sent != output.size()) {
            return true;
        }
        if (closeAfter) {
            return false;
        }
        sent = 0;
        small.clear();
        payload = false;
        //多条请求可合在同一次recv中。已有完整的下一条时让EPOLLOUT继续推进。
        return input.empty() || prepare(node);
    }
};

void watch(int epoll, int operation, int fd, std::uint32_t events) {
    epoll_event event{};
    event.data.fd = fd;
    event.events = events;
    checked(::epoll_ctl(epoll, operation, fd, &event), "epoll_ctl");
}

void serve(const std::string& host, std::uint16_t port, const std::string& node, ShortTrace& timing) {
    sigset_t signals;
    ::sigemptyset(&signals);
    ::sigaddset(&signals, SIGTERM);
    ::sigaddset(&signals, SIGINT);
    checked(::sigprocmask(SIG_BLOCK, &signals, nullptr), "sigprocmask");
    const UniqueFd stop(checked(::signalfd(-1, &signals, SFD_NONBLOCK | SFD_CLOEXEC), "signalfd"));
    const UniqueFd listener(fluxgate::createListenSocket(host, port, 4096, true));
    const UniqueFd epoll(checked(::epoll_create1(EPOLL_CLOEXEC), "epoll_create1"));
    watch(epoll.get(), EPOLL_CTL_ADD, listener.get(), EPOLLIN);
    watch(epoll.get(), EPOLL_CTL_ADD, stop.get(), EPOLLIN);
    const std::string large = payloadResponse();
    std::unordered_map<int, Connection> clients;
    sockaddr_in local{};
    socklen_t size = sizeof(local);
    checked(::getsockname(listener.get(), reinterpret_cast<sockaddr*>(&local), &size), "getsockname");
    std::cout << node << " listening on " << host << ":" << ntohs(local.sin_port) << std::endl;

    for (;;) {
        epoll_event events[256];
        const int count = ::epoll_wait(epoll.get(), events, 256, -1);
        if (count < 0 && errno == EINTR) {
            continue;
        }
        checked(count, "epoll_wait");
        for (int i = 0; i < count; ++i) {
            const int fd = events[i].data.fd;
            if (fd == stop.get()) {
                return;
            }
            if (fd == listener.get()) {
                //水平触发会继续通知未接完的连接。限制每批接入，给已经在收发的会话留机会。
                for (int n = 0; n < 64; ++n) {
                    sockaddr_in source{};
                    socklen_t length = sizeof(source);
                    UniqueFd peer(::accept4(fd, timing.enabled() ? reinterpret_cast<sockaddr*>(&source) : nullptr,
                                            timing.enabled() ? &length : nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
                    if (!peer.valid()) {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) {
                            break;
                        }
                        if (errno == EINTR || errno == ECONNABORTED) {
                            continue;
                        }
                        checked(-1, "accept4");
                    }
                    const int key = peer.get();
                    watch(epoll.get(), EPOLL_CTL_ADD, key, EPOLLIN);
                    clients.emplace(key, Connection(std::move(peer), ntohs(source.sin_port), timing));
                }
                continue;
            }
            //当前线程只会移除正在处理的连接。UniqueFd关闭最后一个引用时内核会撤销监听。
            auto entry = clients.find(fd);
            auto& c = entry->second;
            const bool wasWriting = c.pending();
            if ((events[i].events & EPOLLERR) || !c.step(node, large)) {
                clients.erase(entry);
            } else if (wasWriting != c.pending()) {
                watch(epoll.get(), EPOLL_CTL_MOD, fd, c.pending() ? EPOLLOUT : EPOLLIN);
            }
        }
    }
}
}

int main(int argc, char** argv) {
    try {
        if ((argc != 4 && argc != 5) || (std::string(argv[1]) != "127.0.0.1" && std::string(argv[1]) != "10.73.9.2")) {
            throw std::invalid_argument("expected loopback or isolated backend IP, port, node number and optional trace file");
        }
        const unsigned index = number(argv[3], 16);
        if (!index) {
            throw std::invalid_argument("expected a node number in 1..16");
        }
        ShortTrace timing(argc == 5 ? argv[4] : nullptr);
        serve(argv[1], static_cast<std::uint16_t>(number(argv[2], 65535)), "node-" + std::to_string(index), timing);
        timing.save();
    } catch (const std::exception& error) {
        std::cerr << error.what() << std::endl;
        return 1;
    }
}
