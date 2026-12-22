#ifndef FLUXGATE_SOURCETABLE_H
#define FLUXGATE_SOURCETABLE_H

#include <array>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <limits>
#include <list>
#include <map>
#include <netinet/in.h>
#include <tuple>
#include <utility>
#include "fluxgate/ConnectionBudget.h"
#include "fluxgate/NonCopyable.h"
#include "fluxgate/TokenBucket.h"

namespace fluxgate {

//仅Acceptor修改索引和最近访问顺序。按地址聚合，不能把临时端口作为来源身份。
class SourceTable : private NonCopyable {
    using Clock = TokenBucket::Clock;
    using Key = std::pair<std::array<unsigned char, 16>, std::uint32_t>;
    using Order = std::list<Key>;

public:
    struct Entry {
        TokenBucket rate;
        //观察模式也要跟踪超限连接。策略上限由唯一增加额度的Acceptor判断。
        ConnectionBudget clients{std::numeric_limits<std::size_t>::max()};
        Clock::time_point seen;
        Order::iterator position;

        Entry(std::size_t perSecond, std::size_t burst, Clock::time_point now, Order::iterator it)
            : rate(perSecond, burst), seen(now), position(it) {}
    };

    SourceTable(std::size_t capacity, std::chrono::seconds idle, std::size_t rate, std::size_t burst)
        : capacity_(capacity), idle_(idle), rate_(rate), burst_(burst) {}

    Entry* lookup(const sockaddr_storage& address, Clock::time_point now) {
        expire(now);
        const auto key = addressKey(address);
        auto found = entries_.find(key);
        if (found != entries_.end()) {
            auto& entry = found->second;
            order_.splice(order_.end(), order_, entry.position);
            entry.seen = now;
            return &entry;
        }
        //不能驱逐尚未过期的地址，否则可通过轮换地址重置令牌桶。
        if (entries_.size() >= capacity_) {
            return nullptr;
        }

        const auto it = order_.insert(order_.end(), key);
        try {
            return &entries_.emplace(std::piecewise_construct, std::forward_as_tuple(key),
                                     std::forward_as_tuple(rate_, burst_, now, it)).first->second;
        } catch (...) {
            order_.erase(it);
            throw;
        }
    }

private:
    static Key addressKey(const sockaddr_storage& address) noexcept {
        Key key{};
        if (address.ss_family == AF_INET) {
            //与IPv4映射IPv6共用同一键，避免同一地址占用两份额度。
            const auto& v4 = reinterpret_cast<const sockaddr_in&>(address);
            key.first[10] = key.first[11] = 0xff;
            std::memcpy(key.first.data() + 12, &v4.sin_addr, sizeof(v4.sin_addr));
        } else {
            const auto& v6 = reinterpret_cast<const sockaddr_in6&>(address);
            std::memcpy(key.first.data(), &v6.sin6_addr, sizeof(v6.sin6_addr));
            if (!IN6_IS_ADDR_V4MAPPED(&v6.sin6_addr)) {
                key.second = v6.sin6_scope_id;
            }
        }
        return key;
    }

    void expire(Clock::time_point now) {
        //突发接入后大量条目可能同时过期，限制单次维护成本。
        for (unsigned i = 0; i < 8 && !order_.empty(); ++i) {
            const auto oldest = entries_.find(order_.front());
            if (now - oldest->second.seen < idle_) {
                break;
            }
            //Worker只负责释放，仍有连接的条目不可销毁，移到队尾避免挡住其他过期来源。
            if (!oldest->second.clients.unused()) {
                oldest->second.seen = now;
                order_.splice(order_.end(), order_, order_.begin());
                continue;
            }
            entries_.erase(oldest);
            order_.pop_front();
        }
    }

    const std::size_t capacity_;
    const std::chrono::seconds idle_;
    const std::size_t rate_;
    const std::size_t burst_;
    Order order_;
    std::map<Key, Entry> entries_;
};

}

#endif
