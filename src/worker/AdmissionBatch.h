#ifndef FLUXGATE_ADMISSIONBATCH_H
#define FLUXGATE_ADMISSIONBATCH_H

#include <algorithm>
#include <cstddef>

namespace fluxgate {

//配置保证maxEvents至少为16。就绪事件只影响本轮接管量，不影响队列是否可读。
inline std::size_t admissionBatch(std::size_t maxEvents, std::size_t ready, std::size_t pending) noexcept {
    const auto ceiling = std::min<std::size_t>(32, maxEvents);
    if (ready >= ceiling) {
        return 8;
    }
    if (!ready && pending > 16) {
        return ceiling;
    }
    return 16;
}

}

#endif
