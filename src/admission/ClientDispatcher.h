#ifndef FLUXGATE_CLIENTDISPATCHER_H
#define FLUXGATE_CLIENTDISPATCHER_H

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <memory>
#include <vector>
#include "admission/ClientConnection.h"
#include "admission/DispatchHistory.h"
#include "metrics/Metrics.h"

namespace fluxgate {

//由唯一Acceptor持有，工作线程列表在运行期不变。测试可注入有确定消费顺序的队列。
template<typename WorkerType>
class ClientDispatcher {
public:
    ClientDispatcher(const std::vector<std::unique_ptr<WorkerType> >& workers, std::size_t acceptBatch,
                     int waitUs, Metrics& metrics)
        : workers_(workers),
          metrics_(metrics),
          batchSize_(std::max<std::size_t>(1, std::min<std::size_t>(16, acceptBatch / workers.size()))),
          nextWorker_(0),
          remaining_(batchSize_),
          waitThreshold_(waitUs),
          history_(waitUs && workers.size() > 1 ? workers.size() : 0),
          wakeState_(workers.size(), WakeState::Idle) {
        workersToWake_.reserve(workers.size());
    }

    bool dispatch(ClientConnection& client) {
        const auto started = client.dispatchedAt;
        bool shifted = false;
        if (!history_.empty() && remaining_ == batchSize_) {
            //只在批次边界比较相邻队列。深度是调度提示，入队结果才决定连接归属。
            const auto depth = workers_[nextWorker_]->pendingConnections();
            const auto adjacent = nextWorker_ + 1 == workers_.size() ? 0 : nextWorker_ + 1;
            if (depth && history_[nextWorker_].preferNext(depth, history_[adjacent],
                    workers_[adjacent]->pendingConnections(), started, waitThreshold_)) {
                advance();
                shifted = true;
            }
        }
        for (std::size_t tried = 0; tried < workers_.size(); ++tried) {
            if (workers_[nextWorker_]->tryEnqueue(client)) {
                if (!history_.empty()) {
                    history_[nextWorker_].record(started);
                    if (shifted && tried == 0 && metrics_.latencyEnabled()) {
                        metrics_.onDispatchShift();
                    }
                }
                auto& state = wakeState_[nextWorker_];
                if (state == WakeState::Idle) {
                    state = WakeState::Pending;
                    workersToWake_.push_back(nextWorker_);
                } else if (state == WakeState::Notified) {
                    state = WakeState::PendingAgain;
                }
                if (--remaining_ == 0) {
                    //一个 Worker 的首批任务填满后即可与 Acceptor 并行接管连接。
                    if (state == WakeState::Pending) {
                        workers_[nextWorker_]->wake();
                        state = WakeState::Notified;
                    }
                    advance();
                }
                return true;
            }
            advance();
        }
        return false;
    }

    void wakeWorkers() {
        for (const auto index : workersToWake_) {
            //仅有提前通知且之后未追加连接时，可以省去本批的末尾唤醒。
            if (wakeState_[index] != WakeState::Notified) {
                workers_[index]->wake();
            }
            wakeState_[index] = WakeState::Idle;
        }
        workersToWake_.clear();
    }

private:
    //有限的连续接入保留 Worker 的局部性，达到额度或当前队列不可用时向后轮转。
    void advance() {
        if (++nextWorker_ == workers_.size()) {
            nextWorker_ = 0;
        }
        remaining_ = batchSize_;
    }

    const std::vector<std::unique_ptr<WorkerType> >& workers_;
    Metrics& metrics_;
    const std::size_t batchSize_;
    std::size_t nextWorker_;
    std::size_t remaining_;
    const std::chrono::microseconds waitThreshold_;
    std::vector<DispatchHistory> history_;
    enum class WakeState { Idle, Pending, Notified, PendingAgain };
    std::vector<WakeState> wakeState_;
    std::vector<std::size_t> workersToWake_;
};

}

#endif
