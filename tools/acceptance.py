"""Shared loopback fixtures for release acceptance tools."""

import argparse
from contextlib import ExitStack, contextmanager
from http.client import HTTPConnection
import json
from pathlib import Path
import re
import socket
import subprocess
import time


LOOPBACK = "127.0.0.1"
ROOT = Path(__file__).resolve().parents[1]


def reserve_ports(count):
    with ExitStack() as resources:
        sockets = [resources.enter_context(socket.socket()) for _ in range(count)]
        for sock in sockets:
            sock.bind((LOOPBACK, 0))
        return [sock.getsockname()[1] for sock in sockets]


@contextmanager
def managed_process(command, log, *, stop_signal=None):
    with log.open("wb") as output:
        process = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
        try:
            yield process
        finally:
            if process.poll() is None:
                if stop_signal is None:
                    process.terminate()
                else:
                    process.send_signal(stop_signal)
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)


def wait_until(check, description, timeout=8):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.02)
    raise AssertionError(description)


def http_get(port, path):
    connection = HTTPConnection(LOOPBACK, port, timeout=1)
    try:
        connection.request("GET", path)
        response = connection.getresponse()
        return response.status, response.read().decode("utf-8")
    finally:
        connection.close()


def gateway_metrics(port):
    status, body = http_get(port, "/metrics")
    if status != 200:
        raise AssertionError(f"metrics returned HTTP {status}")
    # 保留整型计数精度，直方图的秒数可能包含小数或科学计数法。
    return {key: int(value) if value.isdecimal() else float(value) for key, value in
            (line.rsplit(" ", 1) for line in body.splitlines() if line and not line.startswith("#"))}


def wait_tcp(process, port):
    def ready():
        if process.poll() is not None:
            raise AssertionError(f"process exited with {process.returncode} before listening on {port}")
        try:
            with socket.create_connection((LOOPBACK, port), timeout=0.2):
                return True
        except OSError:
            return False

    wait_until(ready, f"port {port} did not start listening")


# 只开放测量所需的数值项，避免覆盖回环地址、端口或插入新的配置段。
SERVER_OPTIONS = {
    "admission_rate", "admission_burst", "admission_observe_only", "source_rate", "source_burst",
    "source_table_capacity", "source_idle_seconds", "source_max_connections", "max_connecting",
    "buffer_initial_size", "buffer_budget_bytes", "session_cache_per_worker", "latency_sample_interval",
    "dispatch_wait_us", "queue_timeout_ms", "adaptive_batch", "pending_per_worker",
}


def server_option(value):
    key, _, number = value.partition("=")
    if key not in SERVER_OPTIONS or not re.fullmatch(r"[0-9]+", number):
        raise argparse.ArgumentTypeError("expected a supported server option KEY=INTEGER")
    return key, int(number)


def add_gateway_arguments(parser, *, compare=False, default_limit=4096):
    group = parser.add_argument_group("FluxGate")
    group.add_argument("--workers", type=int, default=4, help="gateway worker count (default: 4)")
    group.add_argument("--reuse-port", choices=("auto", "0", "1"), default="auto",
                       help="auto uses the binary default; 0/1 force single/per-worker listening")
    if compare:
        group.add_argument("--previous-reuse-port", choices=("auto", "0", "1"),
                           help="override --reuse-port only for the previous version")
    group.add_argument("--max-connections", type=int, default=default_limit)
    group.add_argument("--server-option", action="append", type=server_option, default=[], metavar="KEY=INTEGER",
                       help="repeat for limits, memory, sampling or scheduling: " + ", ".join(sorted(SERVER_OPTIONS)))


def gateway_options(parser, args, *, previous=False):
    if not 1 <= args.workers <= 128:
        parser.error("workers must be in 1..128")
    if not 1 <= args.max_connections <= 1000000:
        parser.error("max-connections must be in 1..1000000")
    options = dict(args.server_option)
    if len(options) != len(args.server_option):
        parser.error("duplicate server option")
    mode = (args.previous_reuse_port if previous else None) or args.reuse_port
    if mode == "1" and (options.get("dispatch_wait_us") or options.get("queue_timeout_ms")):
        parser.error("reuse-port=1 conflicts with dispatch_wait_us and queue_timeout_ms")
    return dict(workers=args.workers, limit=args.max_connections, reuse_port=mode, options=options)


def check_gateway(binary, config, log):
    # 旧版本不输出监听模式，保留原文和空值，避免按当前版本的规则推断旧版行为。
    with log.open("wb") as output:
        subprocess.run([binary, "--check", "-c", config], stdout=output, stderr=subprocess.STDOUT,
                       timeout=15, check=True)
    report = log.read_text(encoding="utf-8")
    workers = re.search(r"(\d+) worker\(s\)", report)
    mode = re.search(r"reuse_port=([01])\b", report)
    return {"workers": int(workers[1]) if workers else None, "reuse_port": int(mode[1]) if mode else None}


def gateway_config(port, management, backend_ports, *, workers=4, limit=4096, timeout_ms=5000, backlog=4096,
                   reuse_port="auto", options=None, buffer_size=65536, idle_seconds=60):
    header = (f"[server]\nlisten_host = {LOOPBACK}\nlisten_port = {port}\nmanagement_port = {management}\n"
              f"workers = {workers}\nbacklog = {backlog}\nmax_connections = {limit}\n"
              f"buffer_size = {buffer_size}\nconnect_timeout_ms = 3000\nidle_timeout_seconds = {idle_seconds}\n"
              f"shutdown_timeout_ms = {timeout_ms}\nstats_interval_seconds = 0\nlog_level = info\n")
    # 省略auto可让尚不支持reuse_port的旧版继续读取同一套配置。
    if reuse_port != "auto":
        header += f"reuse_port = {reuse_port}\n"
    for key, value in (options or {}).items():
        header += f"{key} = {value}\n"
    return header + "".join(f"\n[backend node-{n}]\nhost = {LOOPBACK}\nport = {backend}\n"
                            for n, backend in enumerate(backend_ports, 1))


def final_gateway_metrics(log):
    matches = re.findall(r"final metrics (.+)", log.read_text(encoding="utf-8"))
    if not matches:
        raise AssertionError(f"final metrics were missing from {log}")
    return {key: int(value) for key, value in re.findall(r"(\w+)=(\d+)", matches[-1])}


async def http_exchange(reader, writer, path, *, keepalive=True):
    connection = "keep-alive" if keepalive else "close"
    writer.write(f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: {connection}\r\n\r\n".encode("ascii"))
    await writer.drain()
    raw = await reader.readuntil(b"\r\n\r\n")
    lines = raw.split(b"\r\n")
    if lines[0].split()[:2] != [b"HTTP/1.1", b"200"]:
        raise AssertionError(f"unexpected HTTP response: {lines[0]!r}")
    headers = dict(line.lower().split(b":", 1) for line in lines[1:] if b":" in line)
    size = int(headers[b"content-length"])
    if not 0 < size <= 4096:
        raise AssertionError(f"unexpected response length: {size}")
    body = json.loads(await reader.readexactly(size))
    if body["path"] != path:
        raise AssertionError(f"response payload does not match {path}")
    return body["backend"]
