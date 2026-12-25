#!/usr/bin/env python3
"""Keep a declared number of sessions live while measuring a FluxGate binary on loopback."""

import argparse
import asyncio
from collections import Counter
from contextlib import ExitStack
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import signal
import socket
import sys
import time

from acceptance import (LOOPBACK, ROOT, add_gateway_arguments, check_gateway, final_gateway_metrics,
                        gateway_config, gateway_metrics, gateway_options, http_exchange,
                        managed_process, reserve_ports, wait_tcp)
from baseline import process_sample
from merge_soak import heartbeat_count, summarize
from soak_resources import client_source, inspect_resources
from soak_pacing import paced_requests
from soak_metrics import check_totals, reclaimed, sessions
from soak_payload import payload_load
from soak_driver import short_driver


def log_event(output, event, **fields):
    line = json.dumps({"time": datetime.now().astimezone().isoformat(), "event": event, **fields})
    output.write(line + "\n")
    print(line, flush=True)


async def exchange(reader, writer, path, histogram, *, keepalive=True, started=None):
    if started is None:
        started = time.monotonic()
    async with asyncio.timeout(5):
        owner = await http_exchange(reader, writer, path, keepalive=keepalive)
    histogram[math.ceil((time.monotonic() - started) * 1000)] += 1
    return owner


async def connect_client(host, port, source):
    if source is None:
        return await asyncio.open_connection(host, port)
    # bind到指定地址时让内核在知道目标端点后才选择端口，避免前一轮连接占住整组源端口。
    if not hasattr(socket, "IP_BIND_ADDRESS_NO_PORT"):
        return await asyncio.open_connection(host, port, local_addr=source)
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.setblocking(False)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_BIND_ADDRESS_NO_PORT, 1)
        sock.bind(source)
        await asyncio.get_running_loop().sock_connect(sock, (host, port))
        return await asyncio.open_connection(sock=sock)
    except BaseException:
        sock.close()
        raise


async def open_sessions(port, count, clients, client_addresses, *, host=LOOPBACK, owners=None):
    # 同一事件循环在两次await之间独占迭代器。限制创建的协程数，避免所有会话一起排队。
    indices = iter(range(count))

    async def connect():
        for index in indices:
            async with asyncio.timeout(8):
                source = client_source(index, client_addresses)
                reader, writer = await connect_client(host, port, source)
                clients.append((index, reader, writer))
                owner = await http_exchange(reader, writer, f"/warmup/{index}")
                # 单后端退出测试按最初归属核对原连接，普通压测无需额外保存映射。
                if owners is not None:
                    owners[index] = owner

    async with asyncio.TaskGroup() as tasks:
        for _ in range(min(128, count)):
            tasks.create_task(connect())


async def heartbeats(clients, *, started, duration, period, histogram):
    lag = Counter()
    # 一条时间线均匀安排所有会话。单个事件循环会在两次await之间独占取号和计数。
    count = len(clients)
    ticks = iter(range(heartbeat_count(duration, count, period)))
    busy = set()
    available = 1

    async def send():
        nonlocal available
        for tick in ticks:
            due = started + tick * period / count
            delay = due - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            sequence, position = divmod(tick, count)
            index, reader, writer = clients[position]
            delay = time.monotonic() - due
            lag[max(0, math.ceil(delay * 1000))] += 1
            if index in busy or delay >= period:
                raise AssertionError(f"live session {index} missed a heartbeat interval")

            # 只在全部协程都将等待回包时补充一个。已完成的协程继续取号，避免每次都新建任务。
            available -= 1
            if not available:
                available += 1
                tasks.create_task(send())
            busy.add(index)
            try:
                await exchange(reader, writer, f"/hold/{index}/{sequence}", histogram)
            finally:
                busy.remove(index)
                available += 1

    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(send())
    # 计划时间到实际开始发出请求的延误，与发送到收到回复的往返时间分开报告。
    return {**summarize(lag), "max_ms": max(lag, default=None)}


async def churn(port, *, started, duration, rate, burst, histogram, client_addresses=1, count=0, host=LOOPBACK,
                trace=None, shard=0):
    sent_lag, scheduled = Counter(), Counter()

    async def request(sequence):
        due = started + (sequence // burst * burst) / rate
        began = time.monotonic()
        sent_lag[max(0, math.ceil((began - due) * 1000))] += 1
        async with asyncio.timeout(5):
            # 短连接续用长连接分配后的地址，避免一个来源承担全部突发。
            source = client_source(count + sequence % burst, client_addresses)
            reader, writer = await connect_client(host, port, source)
            try:
                if trace is None:
                    await exchange(reader, writer, f"/short/{sequence}", histogram, keepalive=False, started=began)
                else:
                    path = f"/short/{shard}/{sequence}"
                    sent = time.monotonic_ns()
                    owner = await exchange(reader, writer, path, histogram, keepalive=False, started=began)
                    trace.requests.append((sequence, owner, round(began * 1e9), sent, time.monotonic_ns()))
                    trace.ports[path] = writer.get_extra_info("sockname")[1]
                scheduled[max(0, math.ceil((time.monotonic() - due) * 1000))] += 1
            finally:
                writer.close()
                await writer.wait_closed()

    report = await paced_requests(request, started=started, duration=duration, rate=rate, burst=burst)
    # 一批任务同时就绪，各个请求实际开始时间仍可能相差数十毫秒。
    return {**report, "short_dispatch_lag": summarize(sent_lag), "short_from_due": summarize(scheduled)}


def snapshot(gateway, backends, admin):
    sample = process_sample(Path(f"/proc/{gateway.pid}"))
    sample.pop("time")
    sample["load"] = process_sample(Path("/proc/self"))
    sample["backends"] = [process_sample(Path(f"/proc/{backend.pid}")) for backend in backends]
    sample.update(sessions(gateway_metrics(admin)))
    return sample


async def observe(args, started, deadline, gateway, backends, admin, live, short, output):
    due = last = started
    while True:
        await asyncio.sleep(max(0, due - time.monotonic()))
        now = time.monotonic()
        gap = now - last
        if gap > args.sample_interval * 2:
            raise AssertionError(f"sample gap {gap:.2f}s interrupted the steady run")
        elapsed = now - started
        sample = await asyncio.to_thread(snapshot, gateway, backends, admin)
        log_event(output, "sample", elapsed_seconds=round(elapsed, 3),
                  long=summarize(live), short=None if args.separate_short else summarize(short), **sample)
        if sample["forwarding"] < args.connections or any(sample[key] for key in (
            "rejected", "connect_failures", "accept_exhaustion", "backoff", "resize_denied"
        )):
            raise AssertionError("steady load lost forwarding sessions or reported admission errors")
        if now >= deadline:
            return
        last = now
        due = min(now + args.sample_interval, deadline)


async def verify_reclaim(process, backends, admin, baseline_fds, output):
    until = time.monotonic() + 5
    while True:
        sample = await asyncio.to_thread(snapshot, process, backends, admin)
        if reclaimed(sample, baseline_fds):
            return sample
        if time.monotonic() >= until:
            log_event(output, "reclaim_timeout", **sample)
            raise AssertionError("connections or buffers still in use after closing clients")
        await asyncio.sleep(0.05)


async def close_sessions(clients):
    # 分批关闭并释放引用，控制大量会话同时退出时等待任务和回调的内存开销。
    while clients:
        batch = clients[-512:]
        del clients[-512:]
        for _, _, writer in batch:
            writer.close()
        await asyncio.gather(*(writer.wait_closed() for _, _, writer in batch), return_exceptions=True)


async def run(args, output):
    current = asyncio.current_task()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, current.cancel)
    port, admin, *backend_ports = reserve_ports(2 + args.backend_count)
    config = args.output / "fluxgate.conf"
    config.write_text(gateway_config(port, admin, backend_ports, **args.gateway), encoding="utf-8")
    effective = check_gateway(args.binary, config, args.output / "check.log")
    log_event(output, "checked", effective_gateway=effective)
    gateway_log = args.output / "gateway.log"
    with ExitStack() as resources:
        backends = []
        for index, backend_port in enumerate(backend_ports, 1):
            backend = resources.enter_context(managed_process([
                "taskset", "-c", args.backend_cpus, sys.executable, str(ROOT / "tools/async_upstream.py"),
                "--port", str(backend_port), "--name", f"node-{index}",
                *(["--payloads"] if args.large_sessions or args.slow_sessions else []),
            ], args.output / f"backend-{index}.log"))
            wait_tcp(backend, backend_port)
            backends.append(backend)
        gateway = resources.enter_context(managed_process([
            "taskset", "-c", args.gateway_cpus, str(args.binary), "-c", str(config),
        ], gateway_log))
        wait_tcp(gateway, admin)
        baseline = await asyncio.to_thread(snapshot, gateway, backends, admin)
        baseline_fds = baseline["fd_count"]
        log_event(output, "baseline", **baseline)
        settings = dict(duration=args.duration, rate=args.short_per_second, burst=args.short_burst,
                        client_addresses=args.client_addresses, count=args.connections)
        driver = resources.enter_context(short_driver(port, settings)) if args.separate_short else None
        clients = []
        live, short = Counter(), Counter()
        try:
            opening = time.monotonic()
            await open_sessions(port, args.connections, clients, args.client_addresses)
            setup_seconds = time.monotonic() - opening
            log_event(output, "steady_started", revision=args.revision,
                      setup_seconds=setup_seconds, target_seconds=args.duration, connections=len(clients),
                      gateway_pid=gateway.pid, backend_pids=[backend.pid for backend in backends],
                      data_port=port, management_port=admin, initial_gateway_fds=baseline_fds)
            # 大包与慢读从总连接数中划分，保留全部连接在clients里供统一关闭。
            regular = args.connections - args.large_sessions - args.slow_sessions
            boundary = regular + args.large_sessions
            normal = clients[:regular] if regular < args.connections else clients
            large, slow = clients[regular:boundary], clients[boundary:]
            # 所有连接和初始记录均已准备好，心跳、短连接和资源采样共用一个起点。
            started = time.monotonic() + (0.05 if driver else 0)
            deadline = started + args.duration
            async with asyncio.TaskGroup() as tasks:
                large_load = tasks.create_task(payload_load(large, started=started, duration=args.duration, slow=False))
                slow_load = tasks.create_task(payload_load(slow, started=started, duration=args.duration, slow=True))
                heartbeat = tasks.create_task(heartbeats(normal, started=started, duration=args.duration,
                                                         period=args.heartbeat_interval, histogram=live))
                pacing = tasks.create_task(driver(started, short) if driver else
                                           churn(port, started=started, histogram=short, **settings))
                await observe(args, started, deadline, gateway, backends, admin, live, short, output)
            elapsed = time.monotonic() - started
            del normal, large, slow
        finally:
            closing = time.monotonic()
            await close_sessions(clients)
        released = await verify_reclaim(gateway, backends, admin, baseline_fds, output)
        reclaim_seconds = time.monotonic() - closing
        log_event(output, "reclaimed", reclaim_seconds=reclaim_seconds, **released)
    final = final_gateway_metrics(gateway_log)
    if gateway.returncode != 0:
        raise AssertionError(f"gateway exited with {gateway.returncode}")
    check_totals(final, args.connections + sum(short.values()))
    result = {"revision": args.revision, "duration_seconds": round(elapsed, 3), "connections": args.connections,
              "effective_gateway": effective, "gateway": args.gateway, "preflight": args.preflight,
              **pacing.result(), "short_burst": args.short_burst, "heartbeat_lag": heartbeat.result(),
              "heartbeat_sessions": regular, "large": large_load.result(), "slow": slow_load.result(),
              "long": summarize(live), "short": summarize(short), "initial_gateway_fds": baseline_fds,
              "setup_seconds": setup_seconds, "reclaim_seconds": reclaim_seconds,
              "baseline": baseline, "reclaimed": released,
              "final_gateway_fds": released["fd_count"], "gateway_exit_code": gateway.returncode, "final_metrics": final}
    (args.output / "summary.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    if not result["short_target_met"]:
        log_event(output, "underloaded", **result)
        raise AssertionError(f"short request target missed by {result['short_deficit']}")
    log_event(output, "completed", **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--revision")
    parser.add_argument("--preflight-only", action="store_true", help="show resource estimates without starting any process")
    parser.add_argument("--client-addresses", type=int, default=1, help="number of loopback source addresses")
    parser.add_argument("--backend-count", type=int, default=2)
    add_gateway_arguments(parser, default_limit=None)
    parser.add_argument("--connections", type=int, default=10000)
    parser.add_argument("--duration", type=int, default=86400)
    parser.add_argument("--large-sessions", type=int, default=0, help="held sessions reading 256 KiB once per second")
    parser.add_argument("--slow-sessions", type=int, default=0, help="held sessions reading the same body 4 KiB at a time")
    parser.add_argument("--heartbeat-interval", type=int, default=10)
    parser.add_argument("--sample-interval", type=int, default=60)
    parser.add_argument("--short-per-second", type=int, default=20)
    parser.add_argument("--separate-short", action="store_true", help="run short traffic in a separate load process")
    parser.add_argument("--short-burst", type=int, default=1, help="requests per batch at the specified average rate")
    parser.add_argument("--gateway-cpus", default="0-3")
    parser.add_argument("--backend-cpus", default="4-5")
    args = parser.parse_args()
    if not 1 <= args.connections <= 100000 or args.duration < 1 or args.sample_interval < 1:
        parser.error("use 1–100000 connections and positive duration/sample interval")
    if min(args.large_sessions, args.slow_sessions) < 0 or args.large_sessions + args.slow_sessions >= args.connections:
        parser.error("use nonnegative payload counts and keep at least one regular session")
    if not 1 <= args.client_addresses <= 16 or not 2 <= args.backend_count <= 16:
        parser.error("use 1–16 client addresses and 2–16 backend endpoints")
    if not 1 <= args.heartbeat_interval <= 20 or args.short_per_second < 0:
        parser.error("use a heartbeat interval of 1–20 seconds and a nonnegative short-connection rate")
    if args.separate_short and not args.short_per_second:
        parser.error("--separate-short requires a positive short rate")
    if not 1 <= args.short_burst <= min(256, max(1, args.short_per_second)):
        parser.error("short-burst must be in 1–256 and no larger than the enabled rate")
    if not args.preflight_only and not (args.binary and args.output and args.revision):
        parser.error("normal runs require --binary, --revision and --output")
    if args.max_connections is None:
        args.max_connections = max(4096, args.connections + 2000)
    args.gateway = gateway_options(parser, args)
    options = args.gateway["options"]
    initial = options.get("buffer_initial_size", 0)
    if initial and not 4096 <= initial <= 65536:
        parser.error("buffer_initial_size must be 0 or 4096–65536")
    plan = inspect_resources(args.connections, client_pairs=args.client_addresses, backend_count=args.backend_count,
                             short_per_second=args.short_per_second, short_burst=args.short_burst,
                             source_max_connections=options.get("source_max_connections", 0),
                             admission_observe_only=options.get("admission_observe_only", 0),
                             buffer_initial_size=initial,
                             buffer_budget_bytes=options.get("buffer_budget_bytes", 0))
    if args.max_connections < plan["peak_sessions"]:
        plan["errors"].append(f"max-connections below required peak {plan['peak_sessions']}")
        plan["ok"] = False
    plan["deferred_source_port"] = args.client_addresses > 1 and hasattr(socket, "IP_BIND_ADDRESS_NO_PORT")
    args.preflight = plan
    if args.output:
        args.output = args.output.resolve()
        args.output.mkdir(parents=True)
        (args.output / "preflight.json").write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")
    if args.preflight_only or not plan["ok"]:
        print(json.dumps(plan, indent=2), flush=True)
        return 0 if plan["ok"] else 2
    args.binary = args.binary.resolve(strict=True)
    # 只调整当前测试进程及其子进程的软上限。预检失败和只读模式都不写入。
    if 0 <= plan["fd_soft"] < plan["fd_required"]:
        resource.setrlimit(resource.RLIMIT_NOFILE, (plan["fd_required"], plan["fd_hard"]))
    with (args.output / "events.jsonl").open("w", encoding="utf-8", buffering=1) as output:
        log_event(output, "starting", revision=args.revision, binary_sha256=hashlib.sha256(args.binary.read_bytes()).hexdigest(),
                  settings={key: str(value) if isinstance(value, Path) else value for key, value in vars(args).items()},
                  load_pid=os.getpid(), load_cpus=sorted(os.sched_getaffinity(0)),
                  fd_limit=resource.getrlimit(resource.RLIMIT_NOFILE)[0])
        try:
            asyncio.run(run(args, output))
        except BaseException as error:
            log_event(output, "failed", error=repr(error))
            raise


if __name__ == "__main__":
    raise SystemExit(main())
