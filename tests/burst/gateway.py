"""将回环实验的内核接收时刻、工作线程和两个端点按请求关联。"""

from collections import defaultdict
import csv
import time

from traffic import require


def calibrate():
    # 选取前后两次单调读钟间隔最小的一组，限制线程被抢占造成的偏差。
    samples = []
    for _ in range(16):
        begin = time.monotonic_ns()
        wall = time.time_ns()
        end = time.monotonic_ns()
        samples.append((end - begin, wall - (begin + end) // 2))
    span, offset = min(samples)
    return dict(span_ns=span, offset_ns=offset)


def clock_offset(before, after):
    require(max(before["span_ns"], after["span_ns"]) <= 2000, "clock calibration interrupted")
    require(abs(before["offset_ns"] - after["offset_ns"]) <= 2000, "realtime clock changed during the run")
    return (before["offset_ns"] + after["offset_ns"]) // 2


def stages(client, peer, incoming, outgoing, offset):
    _, _, begin, sent, received, _ = client
    _, _, _, data, _, reply = peer
    opened, first_read, returned, listener_wake, kernel_stamp, read_wake = incoming
    dialed, reply_read, forwarded, _, _, _ = outgoing
    arrival = kernel_stamp - offset
    require(kernel_stamp > 0 and 0 < listener_wake <= opened and begin <= opened <= dialed <= first_read,
            "invalid gateway accept or connect timing")
    require(sent <= arrival <= first_read and opened <= read_wake <= first_read,
            "invalid packet timestamp or event order")
    require(first_read <= forwarded <= data <= reply <= reply_read <= returned <= received,
            "invalid order while forwarding")
    # 数据可能在accept前到达，也可能在工作线程已经被其他就绪事件唤醒后到达。
    # 只拆分从该次接收时间戳到实际读包的交集，不能把工作线程处理其他连接的时间再算一遍。
    ready = max(arrival, opened)
    processing = max(ready, read_wake)
    return dict(begin_to_accept=opened - begin,
                batch_before_accept=opened - max(listener_wake, begin),
                kernel_to_read=first_read - arrival,
                data_before_accept=ready - arrival,
                ready_to_poll_return=processing - ready,
                in_batch_before_read=first_read - processing,
                read_to_forward=forwarded - first_read,
                forward_to_peer=data - forwarded,
                peer_to_gateway=reply_read - reply,
                read_to_return=returned - reply_read,
                return_to_client=received - returned)


def peer_stages(sent, opened, data, stamp, offset, forward_to_peer=None):
    # 客户端和网关都在send之前记时。数据可能在回显端调用accept前已进入本机内核。
    arrival = stamp - offset
    require(stamp > 0 and sent <= arrival <= data, "invalid peer receive timestamp")
    ready = max(arrival, opened)
    result = dict(send_to_peer_kernel=arrival - sent, peer_kernel_to_read=data - arrival,
                  peer_before_accept=ready - arrival, peer_after_accept=data - ready)
    if forward_to_peer is not None:
        # 同时跟踪网关时，还能验证到达时刻位于首次转发和对端读完之间。
        forwarded = data - forward_to_peer
        require(forwarded <= arrival, "peer packet arrived before gateway forwarding")
        result["forward_to_peer_kernel"] = arrival - forwarded
    return result


class GatewayTimeline:
    def __init__(self, directory, port, offset):
        self.offset = offset
        self.backend_port = port
        self.records = defaultdict(list)
        for file in directory.glob("gateway-*.csv"):
            with file.open(newline="") as source:
                for row in csv.reader(source):
                    endpoint, port, *times = map(int, row)
                    require(len(times) == 6, "incomplete gateway event")
                    self.records[endpoint, port].append(times)

    def lookup(self, endpoint, port, start, end):
        matches = [r for r in self.records[endpoint, port] if start <= r[0] <= end]
        require(len(matches) == 1, f"expected one matching endpoint for {endpoint}/{port}")
        return matches[0]

    def measure(self, client, peer):
        # 只查本次建连窗口里的端口，排除已有连接、管理请求与端口复用的旧记录。
        incoming = self.lookup(9, client[1], client[2], client[5])
        outgoing = self.lookup(self.backend_port, peer[1], client[2], client[5])
        return stages(client, peer, incoming, outgoing, self.offset)
