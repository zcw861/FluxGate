//用人工时刻核对最小堆，精确触发纳秒边界和一天以上的跳时，无需等待墙上时钟。
#include <chrono>
#include <cstdint>
#include <iostream>
#include <random>
#include <stdexcept>
#include <unordered_map>
#include <vector>
#include "worker/DeadlineHeap.h"

namespace {

using Time = std::chrono::steady_clock::time_point;
using namespace std::chrono;

struct Record {
    std::size_t position;
    Time deadline;
    std::size_t id;
};
using Heap = fluxgate::DeadlineHeap<Record, &Record::position>;

void require(bool ok, const char* message) {
    if (!ok) {
        throw std::runtime_error(message);
    }
}

void checkPrecisionAndReuse() {
    const auto start = Time{} + hours(1);
    Heap heap;
    Record pending{0, start + milliseconds(50), 1};
    Record idle{0, start + hours(24), 2};
    heap.add(idle, idle.deadline);
    heap.add(pending, pending.deadline);
    require(!heap.due(pending.deadline - nanoseconds(1)), "early connect timeout");
    require(heap.due(pending.deadline) == &pending, "missing connect deadline");

    //旧建连提醒到点前已经转入转发。续期后应让更早结束的另一条连接排在前面。
    pending.deadline += hours(24);
    heap.postponeFirst(pending.deadline);
    require(!heap.due(idle.deadline - nanoseconds(1)) && heap.due(idle.deadline) == &idle,
            "earlier idle deadline missed");
    heap.remove(idle);
    heap.remove(pending);
    require(heap.next() == Time::max() && !heap.due(Time::max()), "stale timer in empty heap");

    //复用同一个对象和标识。反复推迟之前的提醒，堆里始终只有一项。
    const auto previous = pending.deadline;
    pending.deadline = previous + milliseconds(1);
    heap.add(pending, pending.deadline);
    for (int i = 0; i < 100000; ++i) {
        require(heap.size() == 1 && !heap.due(previous) && heap.due(pending.deadline) == &pending,
                "renewal duplicated or lost a timer");
        pending.deadline += nanoseconds(1);
        heap.postponeFirst(pending.deadline);
    }
    heap.remove(pending);
}

void checkSameDeadline() {
    const auto expiry = Time{} + seconds(1);
    Heap heap;
    std::vector<Record> all(100000);
    for (auto& item : all) {
        item.deadline = expiry;
        heap.add(item, expiry);
    }
    require(!heap.due(expiry - nanoseconds(1)), "same-deadline batch fired early");
    std::size_t closed = 0;
    while (auto* item = heap.due(expiry)) {
        require(item->deadline == expiry, "same session expired twice");
        item->deadline = Time::max();
        heap.remove(*item);
        ++closed;
    }
    require(closed == all.size() && !heap.size(), "partial same-deadline batch");
}

//把堆的每次决定与整表遍历对照。扩容重排哈希桶、任意删除、重复使用编号和延迟续期交替发生。
void checkAgainstScan() {
    std::unordered_map<std::size_t, Record> records;
    Heap heap;
    Time now = Time{} + hours(12);
    std::mt19937 random(1616U);
    const auto sweep = [&] {
        while (auto* record = heap.due(now)) {
            if (record->deadline > now) {
                heap.postponeFirst(record->deadline);
                continue;
            }
            const auto id = record->id;
            require(&records.at(id) == record, "stale session reference");
            heap.remove(*record);
            records.erase(id);
        }
        Time first = Time::max();
        std::vector<bool> seen(heap.size());
        for (const auto& pair : records) {
            const auto& item = pair.second;
            require(item.position < heap.size() && !seen[item.position], "invalid heap index");
            seen[item.position] = true;
            require(item.deadline > now, "overdue session left behind");
            if (item.deadline < first) {
                first = item.deadline;
            }
        }
        require(heap.size() == records.size() && heap.next() > now && heap.next() <= first,
                "incorrect next wakeup or timer count");
    };
    for (int i = 0; i < 50000; ++i) {
        const std::size_t id = random() % 257;
        const auto found = records.find(id);
        if (found == records.end()) {
            const auto deadline = now + milliseconds(1 + random() % 4000);
            auto& node = records.emplace(id, Record{0, deadline, id}).first->second;
            heap.add(node, deadline);
        } else if (random() % 3 == 0) {
            heap.remove(found->second);
            records.erase(found);
        } else {
            //仅业务记录后移，保留旧提醒，模拟热连接的多次读写。
            found->second.deadline += milliseconds(random() % 2000);
        }
        if (i % 197 == 0) {
            records.rehash(257 + random() % 400);
        }
        now += microseconds(random() % 10000);
        sweep();
    }
    now += hours(48);
    sweep();
    require(records.empty(), "timers not drained after a long pause");
}

}

int main() {
    try {
        checkPrecisionAndReuse();
        checkSameDeadline();
        checkAgainstScan();
    } catch (const std::exception& error) {
        std::cerr << "deadline heap failure: " << error.what() << '\n';
        return 1;
    }
    return 0;
}
