"""回环突发实验。已有连接、忙连接和两路新建分别在独立进程中运行。"""

import csv
import errno
import json
import os
import selectors
import socket
import time


now = time.monotonic_ns
WIDTH = 256
PERIOD_NS = 62_500_000
ADDRESS = "127.0.0.1"


def require(ok, message):
    if not ok:
        raise AssertionError(message)


def exchange(pair, frame):
    # 这两端都属于本轮实验，中间必须经过真实网关。逐次核对方向和内容。
    for sender, receiver in (pair, pair[::-1]):
        sender.sendall(frame)
        data = bytearray()
        while len(data) < len(frame):
            chunk = receiver.recv(len(frame) - len(data))
            require(chunk, "unexpected EOF on a held connection")
            data.extend(chunk)
        require(data == frame, "unexpected data on a held connection")


def echo(start, stop, pair):
    samples = []
    while not stop.is_set():
        data = bytes([len(samples) % 256])
        stamp = now()
        exchange(pair, data)
        samples.append([stamp, now() - stamp])
        time.sleep(0.0005)
    return samples


def busy(start, stop, pairs):
    blocks = [bytes([n + 1]) * 16384 for n in range(len(pairs))]
    count = 0
    while not stop.is_set():
        for pair, block in zip(pairs, blocks):
            exchange(pair, block)
            count += len(block)
    return count


def load(start, stop, port, first, total):
    # 两个进程分别发送偶数和奇数编号。每次最多启动8个，随后处理已就绪套接字。
    index = first
    samples = []
    with selectors.EpollSelector() as poll:
        while len(samples) < total // 2:
            require(now() - start < 10_000_000_000, "load client timeout")
            for _ in range(8):
                due = start + index // WIDTH * PERIOD_NS
                if index >= total or now() < due:
                    break
                peer = socket.socket()
                peer.setblocking(False)
                begin = now()
                rc = peer.connect_ex((ADDRESS, port))
                require(rc in (0, errno.EINPROGRESS), f"connect failed {rc}")
                poll.register(peer, selectors.EVENT_WRITE, [index, begin, 0, 0, bytearray(), 0])
                index += 2
            delay = (start + index // WIDTH * PERIOD_NS - now()) / 1e9
            timeout = max(0, min(0.05, delay)) if index < total else 0.05
            for key, mask in poll.select(timeout):
                peer = key.fileobj
                seq, begin, sent, received, data, local_port = key.data
                if mask & selectors.EVENT_WRITE:
                    require(peer.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR) == 0, "connect failed")
                    frame = seq.to_bytes(8, "big")
                    key.data[5] = peer.getsockname()[1]
                    key.data[2] = now()
                    require(peer.send(frame) == 8, "short client write")
                    peer.shutdown(socket.SHUT_WR)
                    poll.modify(peer, selectors.EVENT_READ, key.data)
                else:
                    buf = peer.recv(9)
                    if buf:
                        data.extend(buf)
                        require(len(data) <= 8, "oversized response")
                        if len(data) == 8:
                            key.data[3] = now()
                        continue
                    done = now()
                    require(data == seq.to_bytes(8, "big"), "missing or mismatched response")
                    samples.append([seq, local_port, begin, sent, received, done])
                    poll.unregister(peer)
                    peer.close()
    return samples


def python_peer(start, stop, listener, total):
    # 与C++后端使用相同协议。收到完整8字节后继续等待EOF，避免把半关闭延迟藏起来。
    listener.setblocking(False)
    results = {}
    with selectors.EpollSelector() as poll:
        poll.register(listener, selectors.EVENT_READ, None)
        while len(results) < total:
            require(now() - start < 10_000_000_000, "backend timeout")
            for key, _ in poll.select(0.05):
                peer = key.fileobj
                if peer is listener:
                    for _ in range(64):
                        try:
                            child, remote = listener.accept()
                        except BlockingIOError:
                            break
                        stamp = now()
                        child.setblocking(False)
                        poll.register(child, selectors.EVENT_READ, [remote[1], stamp, 0, bytearray()])
                    continue
                port, opened, received, data = key.data
                chunk = peer.recv(9)
                if chunk:
                    data.extend(chunk)
                    require(len(data) <= 8, "oversized frame")
                    if len(data) == 8:
                        key.data[2] = now()
                    continue
                eof = now()
                seq = int.from_bytes(data, "big")
                require(len(data) == 8 and seq < total and seq not in results, "invalid sequence")
                poll.unregister(peer)
                with peer:
                    peer.settimeout(2)
                    results[seq] = [seq, port, opened, received, eof, now()]
                    peer.sendall(data)
                    peer.shutdown(socket.SHUT_WR)
    return [results[i] for i in range(total)]


def execute(role, cpus, output, start_pipe, stop, target, params):
    os.sched_setaffinity(0, cpus)
    start = start_pipe.recv()
    delay = (start - now()) / 1e9
    if delay > 0:
        time.sleep(delay)
    rows = target(start, stop, *params)
    # 时间窗口结束后再序列化，保留单调时钟原值供网关侧关联。
    if role == "peer":
        with (output / "peer.csv").open("x", newline="") as out:
            csv.writer(out).writerows(rows)
    else:
        (output / (role + ".json")).write_text(json.dumps(rows) + "\n")
