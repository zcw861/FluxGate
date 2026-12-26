"""C++隔离后端的接口回归。使用与容量测试相同的请求和逐字节响应。"""

import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
from acceptance import LOOPBACK, managed_process, wait_until
from soak_payload import PAYLOAD, REQUEST


def request(path, close=False):
    connection = "close" if close else "keep-alive"
    return f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: {connection}\r\n\r\n".encode()


def expect(peer, path, close=False):
    binary = path == "/fixture/payload"
    body = PAYLOAD if binary else f'{{"backend":"node-2","path":"{path}"}}'.encode()
    kind = "application/octet-stream" if binary else "application/json"
    connection = "close" if close else "keep-alive"
    header = (f"HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {len(body)}\r\n"
              f"Connection: {connection}\r\n\r\n").encode()
    data = header + body
    received = bytearray()
    while len(received) < len(data):
        part = peer.recv(len(data) - len(received))
        if not part:
            raise AssertionError(f"truncated response for {path}")
        received.extend(part)
    if received != data or (close and peer.recv(1)):
        raise AssertionError(f"incorrect response for {path}")


def exercise(port):
    address = LOOPBACK, port
    # 将大包连接的接收窗口收窄，暂停读回时另一条连接仍需正常响应。
    with socket.socket() as slow, socket.create_connection(address, timeout=2) as live:
        slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
        slow.settimeout(3)
        slow.connect(address)
        slow.sendall(REQUEST * 16)
        live.sendall(request("/warmup/9")[:-1])
        live.sendall(b"\n" + request("/hold/9/0"))
        expect(live, "/warmup/9")
        expect(live, "/hold/9/0")
        for _ in range(16):
            expect(slow, "/fixture/payload")
        live.sendall(request("/short/0/1", True))
        live.shutdown(socket.SHUT_WR)
        expect(live, "/short/0/1", True)

    for bad in (b"x" * 512, request('/short/"'), b"invalid\r\n\r\n"):
        with socket.create_connection(address, timeout=2) as peer:
            peer.sendall(bad)
            if peer.recv(1):
                raise AssertionError("unexpected reply to invalid request")
    with socket.create_connection(address, timeout=2) as peer:
        peer.sendall(request("/short/2", True))
        expect(peer, "/short/2", True)


def main(binary):
    for args in (("0.0.0.0", "0", "2"), (LOOPBACK, "65536", "1"), (LOOPBACK, "0", "0")):
        if not subprocess.run([binary, *args], timeout=2, capture_output=True).returncode:
            raise AssertionError(f"accepted invalid options {args}")
    with tempfile.TemporaryDirectory() as folder:
        log = Path(folder) / "upstream.log"
        with managed_process([binary, LOOPBACK, "0", "2"], log) as server:
            wait_until(lambda: "listening on" in log.read_text() or server.poll() is not None, "startup")
            if server.poll() is not None:
                raise AssertionError(log.read_text())
            exercise(int(log.read_text().splitlines()[0].rsplit(":", 1)[1]))
            server.terminate()
            if server.wait(timeout=3):
                raise AssertionError(log.read_text())

        # 只应记录短请求。时间必须落在发压端的实测区间内，端口用于匹配网关上游连接。
        trace = Path(folder) / "trace.json"
        with managed_process([binary, LOOPBACK, "0", "2", str(trace)], log) as server:
            wait_until(lambda: "listening on" in log.read_text() or server.poll() is not None, "startup")
            address = LOOPBACK, int(log.read_text().splitlines()[0].rsplit(":", 1)[1])
            samples = {}
            intervals = []
            for sequence in (0, 1):
                with socket.create_connection(address, timeout=2) as peer:
                    peer.sendall(request("/warmup/9"))
                    expect(peer, "/warmup/9")
                    path = f"/short/1/{sequence}"
                    samples[path] = peer.getsockname()[1]
                    start = time.monotonic_ns()
                    peer.sendall(request(path, True))
                    expect(peer, path, True)
                    intervals.append((start, time.monotonic_ns()))
            server.terminate()
            if server.wait(timeout=3):
                raise AssertionError(log.read_text())
        data = json.loads(trace.read_text())
        if data["ports"] != samples or data["gc_ns"] or len(data["requests"]) != 2:
            raise AssertionError(data)
        for i, (shard, seq, received, reply) in enumerate(data["requests"]):
            if (shard, seq) != (1, i) or not intervals[i][0] <= received <= reply <= intervals[i][1]:
                raise AssertionError(data)


if __name__ == "__main__":
    main(sys.argv[1])
