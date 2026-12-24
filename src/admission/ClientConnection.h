#ifndef FLUXGATE_CLIENTCONNECTION_H
#define FLUXGATE_CLIENTCONNECTION_H

#include <chrono>
#include <string>
#include <utility>
#include "admission/ConnectionBudget.h"
#include "base/UniqueFd.h"

namespace fluxgate {

//接入方只交接客户端连接及其额度，不需要了解后端选择或双向转发实现。
struct ClientConnection {
    ConnectionBudget::Permit permit; //声明在 fd 之前，确保析构时先关 fd。
    ConnectionBudget::Permit sourcePermit; //来源表持有预算，令牌与连接一起跨线程移动。
    UniqueFd fd;
    std::string address;
    //排队超时与采样共用起点。只有抽中的连接写直方图，两个字段由SPSC一起发布。
    std::chrono::steady_clock::time_point dispatchedAt{};
    bool latencySampled = false;

    bool sampled() const noexcept { return latencySampled; }

    ClientConnection() = default;
    ClientConnection(ConnectionBudget::Permit reservation, UniqueFd socket, std::string peer) noexcept
        : permit(std::move(reservation)), fd(std::move(socket)), address(std::move(peer)) {}

    ClientConnection(ClientConnection&&) noexcept = default;
    ClientConnection& operator=(ClientConnection&& other) noexcept {
        fd = std::move(other.fd);
        sourcePermit = std::move(other.sourcePermit);
        permit = std::move(other.permit);
        address = std::move(other.address);
        dispatchedAt = other.dispatchedAt; //复用槽位时未采样连接也必须覆盖旧时间戳。
        latencySampled = other.latencySampled;
        return *this;
    }
};

}

#endif
