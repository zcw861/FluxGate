#ifndef FLUXGATE_CLIENTACCEPTOR_H
#define FLUXGATE_CLIENTACCEPTOR_H

#include <mutex>
#include <sys/socket.h>
#include "admission/AdmissionBackoff.h"
#include "admission/ClientConnection.h"
#include "admission/SourceTable.h"
#include "admission/TokenBucket.h"
#include "base/NonCopyable.h"
#include "config/Config.h"

namespace fluxgate {

class Metrics;

//一次accept4只消耗一份批次预算。拒绝和EINTR也要让出处理存量I/O的机会。
enum class AcceptResult { Ready, Skip, Stop };

class ClientAcceptor : private NonCopyable {
public:
    ClientAcceptor(const AppConfig& config, Metrics& metrics, ConnectionBudget& budget,
                   AdmissionBackoff& backoff, bool concurrent);

    //调用方每次传入空对象。成功后连同全局和来源额度一起移交，其他路径按作用域释放。
    AcceptResult acceptOne(int listener, ClientConnection& client);

private:
    bool reserve(ClientConnection& client, const sockaddr_storage& address);

    const AppConfig& config_;
    Metrics& metrics_;
    ConnectionBudget& budget_;
    AdmissionBackoff& backoff_;
    const bool trackSources_;
    const bool lockPolicy_;
    std::mutex policyMutex_;
    TokenBucket globalRate_;
    SourceTable sources_; //所有Worker回收最后一个来源令牌后，才允许销毁来源表。
};

}

#endif
