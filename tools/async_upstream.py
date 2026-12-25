#!/usr/bin/env python3
"""FluxGate 压力测试使用的轻量异步 HTTP/1.1 后端。

该服务支持 keep-alive，并在单个 asyncio 事件循环中处理大量连接。它用于缺少 Nginx 时的
备用测试后端；正式吞吐对比仍建议使用 Nginx，避免 Python 运行时先成为瓶颈。
"""

import argparse
import asyncio
import json
import signal
import time
from contextlib import nullcontext
from typing import Dict, Optional


async def handle_client(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    node_name: str,
    payloads: Optional[Dict[str, bytes]] = None,
    idle_timeout: int = 30,
    trace=None,
) -> None:
    """在一条连接中循环读取 HTTP 请求并按 Connection 语义决定是否复用。"""
    try:
        while True:
            try:
                # 联合发压时首个心跳需等待统一起点，测试端可单独延长后端读超时。
                request = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=idle_timeout)
                if trace is not None:
                    received = time.monotonic_ns()
            except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, asyncio.TimeoutError):
                break

            lines = request.split(b"\r\n")
            first_line = lines[0].decode("ascii", errors="replace")
            parts = first_line.split(" ")
            path = parts[1] if len(parts) >= 2 else "/"
            version = parts[2] if len(parts) >= 3 else "HTTP/1.0"

            headers: Dict[bytes, bytes] = {}
            for raw_line in lines[1:]:
                if not raw_line or b":" not in raw_line:
                    continue
                key, value = raw_line.split(b":", 1)
                headers[key.strip().lower()] = value.strip().lower()

            connection = headers.get(b"connection", b"")
            should_close = connection == b"close" or (version != "HTTP/1.1" and connection != b"keep-alive")
            # 固定响应仅用于显式开启的大包夹具，普通请求继续逐条校验路径和后端。
            if payloads and path in payloads:
                body = payloads[path]
                content_type = b"application/octet-stream"
            else:
                body = json.dumps({"backend": node_name, "path": path}, separators=(",", ":")).encode("utf-8")
                content_type = b"application/json"
            connection_header = b"close" if should_close else b"keep-alive"

            response = (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: " + content_type + b"\r\n"
                + f"Content-Length: {len(body)}\r\n".encode("ascii")
                + b"Connection: " + connection_header + b"\r\n"
                + b"\r\n"
                + body
            )
            # 仅记录专用压测请求的数字编号，不保存业务正文。
            if trace is not None and path.startswith("/short/"):
                shard, _, seq = path[7:].partition("/")
                if (shard.isdecimal() and seq.isdecimal() and len(shard) <= 6 and len(seq) <= 6
                        and len(trace.requests) < 10000):
                    trace.ports[path] = writer.get_extra_info("peername")[1]
                    trace.requests.append((int(shard), int(seq), received, time.monotonic_ns()))
            writer.write(response)
            await writer.drain()
            if should_close:
                break
    except (ConnectionError, BrokenPipeError):
        # 压测客户端主动结束连接属于常见收尾路径，无需输出堆栈。
        pass
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except ConnectionError:
            pass


async def run_server(host: str, port: int, node_name: str, *, payloads=None, idle_timeout=30, trace=None,
                     warmup_gc=False) -> None:
    """启动 asyncio TCP 服务，并在 SIGINT/SIGTERM 到来时停止接受新连接。"""
    server = await asyncio.start_server(
        lambda reader, writer: handle_client(reader, writer, node_name, payloads, idle_timeout, trace),
        host,
        port,
        backlog=4096,
    )
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            # 某些非 Unix 事件循环不支持信号处理；FluxGate 本身仍限定 Linux。
            pass

    if warmup_gc:
        import gc

        def collect_once():
            # 仅用于隔离对照。回调由本进程事件循环执行，正式窗口仍使用正常的自动回收。
            loop.add_signal_handler(signal.SIGUSR1, lambda: None)
            start = time.monotonic()
            gc.collect()
            end = time.monotonic()
            print(f"warmup_gc {start} {end}", flush=True)

        loop.add_signal_handler(signal.SIGUSR1, collect_once)

    sockets = server.sockets or []
    addresses = ", ".join(str(sock.getsockname()) for sock in sockets)
    print(f"{node_name} listening on {addresses}", flush=True)

    async with server:
        await stop_event.wait()


def main() -> None:
    """解析命令行并启动异步后端。"""
    parser = argparse.ArgumentParser(description="FluxGate asynchronous benchmark upstream")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--name", required=True)
    parser.add_argument("--payloads", action="store_true", help="enable the fixed 256 KiB test response")
    parser.add_argument("--idle-timeout", type=int, default=30, help="seconds to wait for the next request")
    parser.add_argument("--trace-output", help="record short requests from the isolated test driver")
    parser.add_argument("--warmup-gc", action="store_true", help="allow the isolated driver to collect once")
    args = parser.parse_args()
    if args.idle_timeout <= 0:
        parser.error("idle-timeout must be positive")
    payloads = None
    if args.payloads:
        from soak_payload import PAYLOAD, PAYLOAD_PATH
        payloads = {PAYLOAD_PATH: PAYLOAD}
    recorder = nullcontext()
    if args.trace_output:
        from soak_trace import Recorder
        recorder = Recorder(args.trace_output)
    with recorder as trace:
        asyncio.run(run_server(args.host, args.port, args.name, payloads=payloads,
                               idle_timeout=args.idle_timeout, trace=trace, warmup_gc=args.warmup_gc))


if __name__ == "__main__":
    main()
