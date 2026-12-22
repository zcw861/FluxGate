#ifndef FLUXGATE_SESSIONPOOL_H
#define FLUXGATE_SESSIONPOOL_H

#include <cstddef>
#include <memory>
#include <new>
#include <utility>
#include "fluxgate/NonCopyable.h"
#include "fluxgate/ProxySession.h"

namespace fluxgate {

//一个池只由所属Worker访问，池的寿命覆盖所有活动会话。空闲栈中没有存活的对象。
class SessionPool : private NonCopyable {
    struct Destroy {
        SessionPool* pool;
        void operator()(ProxySession* session) const noexcept {
            session->~ProxySession(); //先归还fd、租约、额度及缓冲，再保留裸存储。
            pool->recycle(session);
        }
    };

public:
    using Handle = std::unique_ptr<ProxySession, Destroy>;

    SessionPool(std::size_t limit, MemoryCounters& memory)
        : limit_(limit), memory_(memory), slots_(limit ? new void*[limit] : nullptr) {}

    ~SessionPool() {
        while (size_) {
            ::operator delete(slots_[--size_]);
        }
        memory_.cachedSessions.store(0, std::memory_order_relaxed);
    }

    template<class... Args>
    Handle create(Args&&... args) {
        void* storage;
        if (size_) {
            storage = slots_[--size_];
            memory_.cachedSessions.store(size_, std::memory_order_relaxed);
            MemoryCounters::add(memory_.sessionReuses);
        } else {
            storage = ::operator new(sizeof(ProxySession));
            MemoryCounters::add(memory_.sessionAllocations);
        }
        try {
            //定位new重新初始化全部标志，旧会话的事件仍按旧编号过滤。
            return Handle(::new (storage) ProxySession(std::forward<Args>(args)...), Destroy{this});
        } catch (...) {
            recycle(storage); //构造失败时只回收存储，不能析构未完成的对象。
            throw;
        }
    }

private:
    void recycle(void* storage) noexcept {
        if (size_ == limit_) {
            ::operator delete(storage);
            return;
        }
        slots_[size_++] = storage;
        memory_.cachedSessions.store(size_, std::memory_order_relaxed);
    }

    const std::size_t limit_;
    MemoryCounters& memory_;
    std::unique_ptr<void*[]> slots_;
    std::size_t size_ = 0;
};

}

#endif
