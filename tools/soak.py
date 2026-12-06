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
import sys
import time

from acceptance import (LOOPBACK, ROOT, final_gateway_metrics, gateway_config, gateway_metrics,
                        http_exchange, managed_process, reserve_ports, wait_tcp)
from baseline import process_sample


def log_event(output, event, **fields):
    line = json.dumps({"time": datetime.now().astimezone().isoformat(), "event": event, **fields})
    output.write(line + "\n")
    print(line, flush=True)


def summarize(histogram):
    count = sum(histogram.values())
    if not count:
        return {"requests": 0, "p99_ms_upper_bound": None}
    rank = math.ceil(count * 0.99)
    for milliseconds, observations in sorted(histogram.items()):
        rank -= observations
        if rank <= 0:
            return {"requests": count, "p99_ms_upper_bound": milliseconds}


async def exchange(reader, writer, path, histogram, *, keepalive=True, started=None):
    if started is None:
        started = time.monotonic()
    async with asyncio.timeout(5):
        await http_exchange(reader, writer, path, keepalive=keepalive)
    histogram[math.ceil((time.monotonic() - started) * 1000)] += 1


async def open_sessions(port, count, clients):
    limit = asyncio.Semaphore(128)

    async def connect(index):
        async with limit, asyncio.timeout(8):
            reader, writer = await asyncio.open_connection(LOOPBACK, port)
            clients.append((index, reader, writer))
            await http_exchange(reader, writer, f"/warmup/{index}")

    async with asyncio.TaskGroup() as tasks:
        for index in range(count):
            tasks.create_task(connect(index))


async def heartbeat(index, reader, writer, *, started, deadline, period, count, histogram):
    due = started + period * index / count
    sequence = 0
    while due < deadline:
        await asyncio.sleep(max(0, due - time.monotonic()))
        if time.monotonic() - due >= period:
            raise AssertionError(f"live session {index} missed a heartbeat interval")
        await exchange(reader, writer, f"/hold/{index}/{sequence}", histogram)
        sequence += 1
        due += period


async def churn(port, *, started, deadline, rate, histogram):
    due = started
    sequence = 0
    while due < deadline:
        await asyncio.sleep(max(0, due - time.monotonic()))
        began = time.monotonic()
        async with asyncio.timeout(5):
            reader, writer = await asyncio.open_connection(LOOPBACK, port)
            try:
                await exchange(reader, writer, f"/short/{sequence}", histogram, keepalive=False, started=began)
            finally:
                writer.close()
                await writer.wait_closed()
        sequence += 1
        due = max(due + 1 / rate, time.monotonic())


def snapshot(gateway, backends, admin):
    sample = process_sample(Path(f"/proc/{gateway.pid}"))
    sample.pop("time")
    sample["backends"] = [process_sample(Path(f"/proc/{backend.pid}")) for backend in backends]
    metrics = gateway_metrics(admin)
    sample["in_use"] = metrics["fluxgate_connections_in_use"]
    sample["forwarding"] = metrics['fluxgate_sessions{state="forwarding"}']
    sample["connect_failures"] = metrics["fluxgate_upstream_connect_failures_total"]
    sample["rejected"] = sum(value for name, value in metrics.items()
                             if name.startswith("fluxgate_connections_rejected_total{"))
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
                  long=summarize(live), short=summarize(short), **sample)
        if sample["forwarding"] < args.connections or sample["rejected"] or sample["connect_failures"]:
            raise AssertionError("steady load lost forwarding sessions or reported admission errors")
        if now >= deadline:
            return
        last = now
        due = min(now + args.sample_interval, deadline)


async def verify_reclaim(process, admin, baseline_fds):
    async with asyncio.timeout(5):
        while True:
            metrics = await asyncio.to_thread(gateway_metrics, admin)
            current_fds = process_sample(Path(f"/proc/{process.pid}"))["fd_count"]
            if metrics["fluxgate_connections_in_use"] == 0 and current_fds <= baseline_fds + 4:
                return current_fds
            await asyncio.sleep(0.05)


async def run(args, output):
    current = asyncio.current_task()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, current.cancel)
    port, admin, *backend_ports = reserve_ports(4)
    config = args.output / "fluxgate.conf"
    config.write_text(gateway_config(port, admin, backend_ports, limit=max(4096, args.connections + 2000)), encoding="utf-8")
    gateway_log = args.output / "gateway.log"
    with ExitStack() as resources:
        backends = []
        for index, backend_port in enumerate(backend_ports, 1):
            backend = resources.enter_context(managed_process([
                "taskset", "-c", args.backend_cpus, sys.executable, str(ROOT / "tools/async_upstream.py"),
                "--port", str(backend_port), "--name", f"node-{index}",
            ], args.output / f"backend-{index}.log"))
            wait_tcp(backend, backend_port)
            backends.append(backend)
        gateway = resources.enter_context(managed_process([
            "taskset", "-c", args.gateway_cpus, str(args.binary), "-c", str(config),
        ], gateway_log))
        wait_tcp(gateway, admin)
        baseline_fds = process_sample(Path(f"/proc/{gateway.pid}"))["fd_count"]
        clients = []
        live, short = Counter(), Counter()
        try:
            await open_sessions(port, args.connections, clients)
            started = time.monotonic()
            deadline = started + args.duration
            log_event(output, "steady_started", revision=args.revision,
                      target_seconds=args.duration, connections=len(clients),
                      gateway_pid=gateway.pid, backend_pids=[backend.pid for backend in backends],
                      data_port=port, management_port=admin, initial_gateway_fds=baseline_fds)
            async with asyncio.TaskGroup() as tasks:
                for index, reader, writer in clients:
                    tasks.create_task(heartbeat(index, reader, writer, started=started, deadline=deadline,
                                                period=args.heartbeat_interval, count=args.connections, histogram=live))
                if args.short_per_second:
                    tasks.create_task(churn(port, started=started, deadline=deadline,
                                            rate=args.short_per_second, histogram=short))
                await observe(args, started, deadline, gateway, backends, admin, live, short, output)
            elapsed = time.monotonic() - started
        finally:
            for _, _, writer in clients:
                writer.close()
            await asyncio.gather(*(writer.wait_closed() for _, _, writer in clients), return_exceptions=True)
        final_fds = await verify_reclaim(gateway, admin, baseline_fds)
    final = final_gateway_metrics(gateway_log)
    if gateway.returncode != 0 or any(final[key] for key in (
        "connections_in_use", "active", "rejected", "connect_failures", "closed_io_error", "closed_drain_deadline",
    )):
        raise AssertionError(f"gateway did not reclaim its sessions: {final}")
    result = {"revision": args.revision, "duration_seconds": round(elapsed, 3), "connections": args.connections,
              "long": summarize(live), "short": summarize(short), "initial_gateway_fds": baseline_fds,
              "final_gateway_fds": final_fds, "gateway_exit_code": gateway.returncode, "final_metrics": final}
    (args.output / "summary.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    log_event(output, "completed", **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--connections", type=int, default=10000)
    parser.add_argument("--duration", type=int, default=86400)
    parser.add_argument("--heartbeat-interval", type=int, default=10)
    parser.add_argument("--sample-interval", type=int, default=60)
    parser.add_argument("--short-per-second", type=int, default=20)
    parser.add_argument("--gateway-cpus", default="0-3")
    parser.add_argument("--backend-cpus", default="4-5")
    args = parser.parse_args()
    if not 1 <= args.connections <= 20000 or args.duration < 1 or args.sample_interval < 1:
        parser.error("use 1–20000 connections and positive duration/sample interval")
    if not 1 <= args.heartbeat_interval <= 20 or args.short_per_second < 0:
        parser.error("use a heartbeat interval of 1–20 seconds and a nonnegative short-connection rate")
    args.binary = args.binary.resolve(strict=True)
    args.output = args.output.resolve()
    args.output.mkdir(parents=True)
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    needed = 2 * args.connections + 4096
    resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, needed), hard))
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
    main()
