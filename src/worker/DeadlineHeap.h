#ifndef FLUXGATE_DEADLINEHEAP_H
#define FLUXGATE_DEADLINEHEAP_H

#include <cassert>
#include <chrono>
#include <cstddef>
#include <vector>
#include "base/NonCopyable.h"

namespace fluxgate {

//每个工作线程独占一个最小堆。每条活动记录只有一个位置，读写续期不会追加旧记录。
//Position指定记录中保存堆下标的字段。加入后记录地址必须稳定，销毁前先从堆移除。
template<class Record, std::size_t Record::*Position>
class DeadlineHeap : private NonCopyable {
public:
    using Time = std::chrono::steady_clock::time_point;

    Time next() const noexcept {
        return heap_.empty() ? Time::max() : heap_.front().deadline;
    }

    Record* due(Time now) const noexcept {
        return !heap_.empty() && heap_.front().deadline <= now ? heap_.front().record : nullptr;
    }

    std::size_t size() const noexcept { return heap_.size(); }

    void add(Record& record, Time deadline) {
        //唯一可能分配内存的步骤。扩容失败时原堆与所有记录的下标保持不变。
        const Slot slot{deadline, &record};
        heap_.push_back(slot);
        rise(heap_.size() - 1, slot);
    }

    void postponeFirst(Time deadline) noexcept {
        //成功建连和收发只会推迟期限。旧提醒到点后原位更新，向下调整一次。
        assert(!heap_.empty() && deadline > heap_.front().deadline);
        sink(0, Slot{deadline, heap_.front().record});
    }

    void remove(Record& record) noexcept {
        //任意会话都可能先断开。尾项填空后既可能早于父项，也可能晚于子项。
        const std::size_t index = record.*Position;
        assert(index < heap_.size() && heap_[index].record == &record);
        const Slot tail = heap_.back();
        heap_.pop_back();
        if (index == heap_.size()) {
            return;
        }
        if (index && tail.deadline < heap_[(index - 1) / 2].deadline) {
            rise(index, tail);
        } else {
            sink(index, tail);
        }
    }

private:
    struct Slot {
        Time deadline;
        Record* record;
    };

    void place(std::size_t index, Slot slot) noexcept {
        heap_[index] = slot;
        slot.record->*Position = index;
    }

    void rise(std::size_t index, Slot slot) noexcept {
        while (index) {
            const auto parent = (index - 1) / 2;
            if (heap_[parent].deadline <= slot.deadline) {
                break;
            }
            place(index, heap_[parent]);
            index = parent;
        }
        place(index, slot);
    }

    void sink(std::size_t index, Slot slot) noexcept {
        //只移动被选中的子项，最后落位一次，同时更新每个移动记录的反向下标。
        while (index < heap_.size() / 2) {
            auto child = index * 2 + 1;
            if (child + 1 < heap_.size() && heap_[child + 1].deadline < heap_[child].deadline) {
                ++child;
            }
            if (slot.deadline <= heap_[child].deadline) {
                break;
            }
            place(index, heap_[child]);
            index = child;
        }
        place(index, slot);
    }

    std::vector<Slot> heap_;
};

}

#endif
