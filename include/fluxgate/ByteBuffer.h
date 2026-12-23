#ifndef FLUXGATE_BYTEBUFFER_H
#define FLUXGATE_BYTEBUFFER_H

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <memory>
#include <new>
#include <utility>
#include "fluxgate/BufferBudget.h"
#include "fluxgate/SessionMemory.h"

namespace fluxgate {

/**
 * @brief 用于非阻塞Socket转发的有界字节缓冲区。
 *
 * 缓冲区通过 readIndex_ 和 writeIndex_ 区分“待发送数据”和“剩余可写空间”。
 * 默认固定容量。分级模式先复用已释放的头部空间，确实写满时才尝试扩大。
 */
class ByteBuffer {
public:
    //初始容量由Worker在建连前统一预留。reservation覆盖两个方向的整个生命周期。
    explicit ByteBuffer(std::size_t limit, MemoryCounters* counters = nullptr, std::size_t initial = 0,
                        BufferBudget::Reservation* reservation = nullptr)
        : limit_(limit), initial_(initial ? std::min(initial, limit) : limit), capacity_(initial_),
          storage_(new char[capacity_]),
          readIndex_(0), writeIndex_(0), counters_(counters), reservation_(reservation) {
        if (counters_) {
            counters_->allocated(capacity_);
        }
    }

    ~ByteBuffer() {
        if (counters_) {
            counters_->released(capacity_);
        }
    }

    /** @brief 当前等待发送的字节数。 */
    std::size_t readableBytes() const { return writeIndex_ - readIndex_; }

    /** @brief 当前可直接写入的尾部空间。 */
    std::size_t writableBytes() const { return capacity_ - writeIndex_; }

    bool empty() const { return readableBytes() == 0; }
    bool full() const { return readableBytes() == capacity_; }
    bool canGrow() const noexcept { return capacity_ < limit_; }

    /** @brief 返回待发送数据起始地址，供 send() 使用。 */
    const char* readData() const { return storage_.get() + readIndex_; }

    /** @brief 返回可写区域起始地址，供 recv() 使用。 */
    char* writeData() { return storage_.get() + writeIndex_; }

    /** @brief recv() 成功后推进写游标。调用者必须保证 bytes 不超过 writableBytes()。 */
    void hasWritten(std::size_t bytes) { writeIndex_ += bytes; }

    /**
     * @brief send() 成功后丢弃已经发送的数据。
     * 当全部数据发送完成时同时把两个游标归零，避免索引持续向后增长。
     */
    void consume(std::size_t bytes) {
        readIndex_ += bytes;
        if (readIndex_ == writeIndex_) {
            //恰好填满初始档的下一批还会触发扩容，不能把它算作小批。
            if (capacity_ > initial_) {
                smallDrains_ = !compacted_ && writeIndex_ < initial_ ? smallDrains_ + 1 : 0;
            }
            compacted_ = false;
            readIndex_ = 0;
            writeIndex_ = 0;
            if (smallDrains_ == 8) {
                smallDrains_ = 0;
                resizeStorage(initial_);
            }
        }
    }

    /**
     * @brief 在尾部没有空间时压缩缓冲区。
     * 只移动尚未发送的数据。无法扩容时保持满状态，交由现有EPOLLOUT路径排空。
     */
    void makeWritable() {
        if (writableBytes() != 0) {
            return;
        }
        if (readIndex_ > 0) {
            const std::size_t length = readableBytes();
            std::memmove(storage_.get(), readData(), length);
            compacted_ = true; //这批数据曾填满存储，不能只看压缩后的尾部。
            readIndex_ = 0;
            writeIndex_ = length;
        } else if (capacity_ < limit_) {
            //只有两个游标分别位于头尾时才升档。非标准上限同样严格截断。
            const std::size_t next = capacity_ < 16384 ? 16384 : (capacity_ < 65536 ? 65536 : limit_);
            resizeStorage(std::min(limit_, next));
        }
    }

private:
    //只在整块写满或已排空时调用，此时readIndex_为零。
    void resizeStorage(std::size_t target) noexcept {
        //替换时新旧块短暂共存，必须预占新块全额，预算不足只阻止换档。
        if (reservation_ && !reservation_->acquire(target)) {
            if (counters_) {
                MemoryCounters::add(counters_->resizeDenied);
            }
            return;
        }
        std::unique_ptr<char[]> replacement(new (std::nothrow) char[target]);
        if (!replacement) {
            if (reservation_) {
                reservation_->release(target);
            }
            return;
        }
        if (writeIndex_) {
            std::memcpy(replacement.get(), storage_.get(), writeIndex_);
        }
        storage_ = std::move(replacement);
        if (reservation_) {
            reservation_->release(capacity_); //原数组已释放，才允许其他Worker使用这份额度。
        }
        if (counters_) {
            counters_->allocated(target, capacity_);
        }
        capacity_ = target;
    }

    const std::size_t limit_;
    const std::size_t initial_;
    std::size_t capacity_;
    std::unique_ptr<char[]> storage_; //只读取recv已写入的有效区间。
    std::size_t readIndex_;     //第一个未发送字节的位置。
    std::size_t writeIndex_;    //下一个可写字节的位置。
    MemoryCounters* counters_;  //所属Worker的统计分片，寿命覆盖全部会话。
    BufferBudget::Reservation* reservation_;
    unsigned smallDrains_ = 0;
    bool compacted_ = false;
};

}

#endif
