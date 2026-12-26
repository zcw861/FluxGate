#ifndef FLUXGATE_TEST_RECEIVE_STAMP_H
#define FLUXGATE_TEST_RECEIVE_STAMP_H

#include <cstring>
#include <sys/socket.h>
#include <time.h>

namespace burst {

//仅用于回环实验客户端发出的8字节请求。保留内核随首次成功读取返回的时间戳原值。
//SO_TIMESTAMPNS给出实时时钟，离线阶段校准到单调时钟，缺失时由核验程序判该轮无效。
inline ssize_t receive(int fd, void* data, std::size_t length, int flags, long long& stamp) {
    iovec buffer{data, length};
    alignas(cmsghdr) unsigned char control[CMSG_SPACE(sizeof(timespec))]{};
    msghdr message{};
    message.msg_iov = &buffer;
    message.msg_iovlen = 1;
    message.msg_control = control;
    message.msg_controllen = sizeof(control);
    const auto rc = ::recvmsg(fd, &message, flags);
    if (rc > 0 && !(message.msg_flags & MSG_CTRUNC)) {
        for (auto* header = CMSG_FIRSTHDR(&message); header; header = CMSG_NXTHDR(&message, header)) {
            if (header->cmsg_level == SOL_SOCKET && header->cmsg_type == SCM_TIMESTAMPNS &&
                header->cmsg_len >= CMSG_LEN(sizeof(timespec))) {
                timespec value{};
                std::memcpy(&value, CMSG_DATA(header), sizeof(value));
                stamp = value.tv_sec * 1000000000LL + value.tv_nsec;
                break;
            }
        }
    }
    return rc;
}

}

#endif
