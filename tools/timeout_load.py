#!/usr/bin/env python3
"""在本机回环让空闲连接分段到期，同时测量持续收发的已有连接。"""

import argparse
from contextlib import ExitStack
import csv
import hashlib
import json
import os
from pathlib import Path
import select
import socket
import time

from acceptance import (LOOPBACK, check_gateway, final_gateway_metrics, gateway_config, gateway_metrics,
                        managed_process, reserve_ports, wait_tcp, wait_until)
from soak_resources import client_source, inspect_resources
import isolated_loopback
import tcp_stats
import worker_stats


SECOND = 1_000_000_000
MILLISECOND = 1_000_000
REQUEST = b"GET /live HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n"
# 匹配fluxgate_test_upstream的固定响应。节点编号限定为一位，完整收到后才能发下一条请求。
REPLIES = set()
for node in range(1, 9):
    payload = f'{{"backend":"node-{node}","path":"/live"}}'.encode()
    REPLIES.add(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: " +
                str(len(payload)).encode() + b"\r\nConnection: keep-alive\r\n\r\n" + payload)
REPLY_SIZE = len(next(iter(REPLIES)))


def save(path, data):
    path.write_text(json.dumps(data, indent=2, default=str) + "\n", encoding="utf-8")


def wait_for(target):
    delay = target - time.monotonic_ns()
    if delay > 0:
        time.sleep(delay / SECOND)


def open_client(port, index):
    peer = socket.socket()
    try:
        peer.settimeout(5)
        peer.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        peer.setsockopt(socket.IPPROTO_IP, socket.IP_BIND_ADDRESS_NO_PORT, 1)
        peer.bind(client_source(index, 8))
        peer.connect((LOOPBACK, port))
        return peer
    except BaseException:
        peer.close()
        raise


def open_idle(args, stack, port):
    # 前100条每10毫秒一条，随后按固定速率分批建立剩余连接。不发送业务字节，
    # 以便把所有转发字节同探测请求逐一核对。记录真实建立区间，不能假设排队耗时为零。
    peers = []
    start = time.monotonic_ns()
    for i in range(100):
        wait_for(start + i * 10 * MILLISECOND)
        peers.append(stack.enter_context(open_client(port, i)))
    wait_for(start + SECOND)
    wave = time.monotonic_ns()
    for i in range(args.idle - 100):
        if i % 128 == 0:
            wait_for(wave + i * SECOND // args.rate)
        peers.append(stack.enter_context(open_client(port, i + 100)))
    return peers, start, wave


def probe(peers, start, stop, period):
    # 每条连接最多一个在途请求。按就绪顺序读回，避免先等一个慢响应再给其他响应计时。
    # 始终保留原计划时刻。上一批晚到时补发，排队等待仍会进入按计划计时的分位数。
    rows = []
    sockets = {p.fileno(): p for p in peers}
    with select.epoll() as poll:
        for fd in sockets:
            poll.register(fd, select.EPOLLIN)
        for planned in range(start, stop, period):
            wait_for(planned)
            sent = {}
            pending = {}
            for fd, peer in sockets.items():
                sent[fd] = time.monotonic_ns()
                peer.sendall(REQUEST)
                pending[fd] = b""
            while pending:
                ready = poll.poll(3)
                if not ready:
                    raise TimeoutError("existing connections stopped receiving replies")
                for fd, _ in ready:
                    if fd not in pending:
                        raise RuntimeError("unexpected extra response or premature close")
                    block = sockets[fd].recv(REPLY_SIZE - len(pending[fd]))
                    if not block:
                        raise RuntimeError("existing connection closed during timeout sweep")
                    pending[fd] += block
                    if len(pending[fd]) == REPLY_SIZE:
                        received = time.monotonic_ns()
                        if pending.pop(fd) not in REPLIES:
                            raise ValueError("unexpected upstream reply")
                        rows.append((planned, sent[fd], received, fd))
    return rows


def summarize(rows, sparse, wave):
    # 稀疏段和集中段按客户端建连起点加配置时限估计，实际回收可能稍后发生。
    groups = {"quiet": [], "sparse": [], "wave": []}
    for planned, sent, received, _ in rows:
        if not planned <= sent <= received:
            raise ValueError("invalid probe timestamps")
        phase = "quiet" if planned < sparse else "sparse" if planned < wave else "wave"
        groups[phase].append((received - sent, received - planned))
    result = {}
    for phase, pairs in groups.items():
        if not pairs:
            raise ValueError(f"no probe requests for {phase}")
        elapsed, scheduled = zip(*pairs)
        # 第ceil(0.99*N)个样本。用整数下标避免在整百位置多取一项。
        ix = len(pairs) - 1 - len(pairs) // 100
        result[phase] = dict(requests=len(pairs), p99_ms=sorted(elapsed)[ix] / MILLISECOND,
                             max_ms=max(elapsed) / MILLISECOND, planned_p99_ms=sorted(scheduled)[ix] / MILLISECOND)
    return result


def counters(metrics, workers):
    def total(suffix):
        return sum(metrics[f'fluxgate_worker_timeout_{suffix}{{worker="{i}"}}'] for i in range(workers))
    if 'fluxgate_worker_timeout_seconds_count{worker="0"}' not in metrics:
        return {}
    return dict(examined=total("examined_total"), expired=total("expired_total"),
                batches=total("seconds_count"), work_ms=total("seconds_sum") * 1000)


def sample(process, admin, paths):
    status = Path(f"/proc/{process.pid}/status").read_text().splitlines()
    rss = next(int(s.split()[1]) for s in status if s.startswith("VmRSS:"))
    return dict(ts=time.monotonic_ns(), rss_kib=rss, workers=[worker_stats.snapshot(path) for path in paths],
                metrics=gateway_metrics(admin))


def exercise(args, stack, process, port, admin):
    paths = worker_stats.worker_paths(process, args.workers)
    idle, first, wave = open_idle(args, stack, port)
    live = [stack.enter_context(open_client(port, args.idle + i)) for i in range(args.active)]
    total = args.idle + len(live)
    deadline = args.timeout * SECOND
    start = first + deadline - args.quiet_seconds * SECOND
    forwarding = 'fluxgate_sessions{state="forwarding"}'
    wait_until(lambda: gateway_metrics(admin)[forwarding] == total, "not all connections reached forwarding")
    ready = time.monotonic_ns()
    if ready >= start:
        raise RuntimeError("ramp used the quiet interval, increase --timeout")
    before = sample(process, admin, paths)
    save(args.output / "before.json", before)
    if time.monotonic_ns() >= start:
        raise RuntimeError("setup overlapped the quiet interval, increase --timeout")
    stop = ready + deadline + SECOND // 2
    rows = probe(live, start, stop, args.period_ms * MILLISECOND)
    with (args.output / "requests.csv").open("w", newline="") as target:
        csv.writer(target).writerows(rows)
    wait_until(lambda: gateway_metrics(admin)[forwarding] == len(live), "idle sessions did not expire")
    after = sample(process, admin, paths)
    save(args.output / "after.json", after)
    counts = counters(after["metrics"], args.workers)
    if counts and (counts["expired"] != args.idle or counts["examined"] < args.idle):
        raise RuntimeError(f"unexpected expiry counters {counts}")
    for peer in idle:
        if peer.recv(1):
            raise RuntimeError("idle client received unexpected payload")
    # 在热连接上确认完整的双向半关闭，避免把主动停机时的回收算成超时。
    for peer in live:
        peer.shutdown(socket.SHUT_WR)
        if peer.recv(1):
            raise RuntimeError("extra data after last request")
    wait_until(lambda: not gateway_metrics(admin)["fluxgate_connections_in_use"], "session budget leaked")
    reclaimed = gateway_metrics(admin)
    save(args.output / "reclaimed.json", reclaimed)
    if any(reclaimed[key] for key in ("fluxgate_buffer_bytes", "fluxgate_pending_connections",
                                      "fluxgate_connections_in_use")):
        raise RuntimeError("resources retained after session cleanup")
    workers = [worker_stats.delta(x, y) for x, y in zip(before["workers"], after["workers"])]
    return dict(idle=args.idle, active=len(live), first_ns=first, wave_ns=wave, ready_ns=ready, start_ns=start,
                stop_ns=stop, requests=len(rows), rss_kib=before["rss_kib"], workers=workers,
                cpu_ms=sum(w["cpu_ns"] for w in workers) / MILLISECOND, timeouts=counts,
                phases=summarize(rows, first + deadline, wave + deadline))


def affinity(cpus):
    return ["taskset", "-c", ",".join(map(str, cpus))] if cpus else []


def check_isolated_tcp(tcp, out):
    # 任意一项不可读取也不能把该轮当作已验证的隔离对照。保留失败时的原始计数。
    for name in ("time_wait_start", "time_wait_overflows", "listen_drops", "listen_overflows"):
        if tcp.get(name) != 0:
            raise RuntimeError(f"invalid isolated TCP counter {name}={tcp.get(name)}, see {out}/tcp.json")


def run(args, network=None):
    out = args.output
    out.mkdir(parents=True, exist_ok=False)
    if network is not None:
        save(out / "network.json", network)
    total = args.idle + args.active
    resources = inspect_resources(total, client_pairs=8, backend_count=8, short_per_second=0, buffer_size=4096)
    hashes = {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in (args.binary, args.backend)}
    save(out / "environment.json", dict(arguments=vars(args), binaries=hashes, resources=resources))
    if not resources["ok"] or 0 <= resources["fd_soft"] < resources["fd_required"]:
        raise RuntimeError(f"insufficient resources, see {out / 'environment.json'}")

    port, admin, *backends = reserve_ports(10)
    config = out / "fluxgate.conf"
    text = gateway_config(port, admin, backends, workers=args.workers, limit=total + 16, timeout_ms=1000,
                          options={"latency_sample_interval": args.sample}, buffer_size=4096, idle_seconds=args.timeout)
    config.write_text(text, encoding="utf-8")
    effective = check_gateway(args.binary, config, out / "check.log")
    log = out / "gateway.log"
    peers = []
    with tcp_stats.observe(out) as tcp, ExitStack() as stack:
        for i, backend in enumerate(backends, 1):
            command = affinity(args.backend_cpus) + [args.backend, LOOPBACK, str(backend), str(i)]
            child = stack.enter_context(managed_process(command, out / f"backend-{i}.log"))
            peers.append(child)
            wait_tcp(child, backend)
        command = affinity(args.gateway_cpus) + [args.binary, "-c", config]
        proxy = stack.enter_context(managed_process(command, log))
        wait_until(lambda: "FluxGate listening" in log.read_text(), "gateway failed to start")
        with ExitStack() as clients:
            result = exercise(args, clients, proxy, port, admin)
    if proxy.returncode or any(proc.returncode for proc in peers):
        raise RuntimeError("unexpected process exit")
    final = final_gateway_metrics(log)
    expected = dict(accepted=total, active=0, connections_in_use=0, rejected=0, connect_failures=0, connecting=0,
                    closed_idle_timeout=args.idle, closed_end_of_stream=args.active,
                    c2b_bytes=result["requests"] * len(REQUEST), b2c_bytes=result["requests"] * REPLY_SIZE)
    if any(final[key] != value for key, value in expected.items()):
        raise RuntimeError(f"incomplete or misclassified traffic {final}")
    if network is not None:
        check_isolated_tcp(tcp, out)
    result.update(effective=effective, tcp=tcp)
    save(out / "result.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--backend", type=Path, required=True, help="path to fluxgate_test_upstream")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--fresh-network", action="store_true",
                        help="use a private loopback with a TIME_WAIT limit of at least 262144")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--idle", type=int, default=4096)
    parser.add_argument("--active", type=int, default=8)
    parser.add_argument("--timeout", type=int, default=4, help="idle timeout in seconds, allow time for ramp")
    parser.add_argument("--quiet-seconds", type=int, default=1,
                        help="probe this long before the first expected idle timeout")
    parser.add_argument("--rate", type=int, default=20000, help="target connections/s during the main ramp")
    parser.add_argument("--period-ms", type=int, default=2)
    parser.add_argument("--sample", type=int, default=1024)
    parser.add_argument("--gateway-cpus", type=int, nargs="+")
    parser.add_argument("--backend-cpus", type=int, nargs="+")
    args = parser.parse_args()
    if not (101 <= args.idle <= 100000 and 1 <= args.active <= 128 and 1 <= args.workers <= 128 and
            3 <= args.timeout <= 120 and 1 <= args.period_ms <= 100 and 1 <= args.rate <= 100000 and
            0 <= args.sample <= 1000000):
        parser.error("invalid load, timing, worker count or sampling interval")
    # 前100条占用一秒。余下的建连时间加平稳采样时段必须短于第一条的空闲期限。
    if args.quiet_seconds < 1 or (args.idle - 100) / args.rate >= args.timeout - 1 - args.quiet_seconds:
        parser.error("increase --timeout or --rate to leave a quiet interval after ramp")
    if (args.timeout + 1) * 1000 * args.active > 2_000_000 * args.period_ms:
        parser.error("too many raw probe samples, use fewer active sessions or increase --period-ms")
    if args.fresh_network:
        result = isolated_loopback.launch("timeout", dict(arguments=vars(args)))
    else:
        result = run(args)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
