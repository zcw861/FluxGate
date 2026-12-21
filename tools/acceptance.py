"""Shared loopback fixtures for release acceptance tools."""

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


def gateway_config(port, management, backend_ports, *, workers=4, limit=4096, timeout_ms=5000, backlog=4096):
    header = (f"[server]\nlisten_host = {LOOPBACK}\nlisten_port = {port}\nmanagement_port = {management}\n"
              f"workers = {workers}\nbacklog = {backlog}\nmax_connections = {limit}\n"
              f"buffer_size = 65536\nconnect_timeout_ms = 3000\nidle_timeout_seconds = 60\n"
              f"shutdown_timeout_ms = {timeout_ms}\nstats_interval_seconds = 0\nlog_level = info\n")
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
