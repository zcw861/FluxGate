#!/usr/bin/env python3
"""Run one scheduled load client against a FluxGate test gateway and async_upstream."""

import argparse
import asyncio
from collections import Counter
import ipaddress
import json
import os
from pathlib import Path
import resource
import signal
import time

from baseline import process_sample
from merge_soak import summarize
from soak import churn, heartbeats, log_event, open_sessions
from soak_resources import inspect_resources


def lab_address(value):
    address = ipaddress.IPv4Address(value)
    networks = ("127.0.0.0/8", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
    if not any(address in ipaddress.IPv4Network(net) for net in networks):
        raise argparse.ArgumentTypeError("use a loopback or private IPv4 test gateway")
    return str(address)


async def run(args, output):
    current = asyncio.current_task()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, current.cancel)
    clients = []
    live, short = Counter(), Counter()
    start = args.start_at
    # 所有机器使用同一计划窗口。建立连接的时间排除在统计外，错过起点整轮作废。
    await asyncio.sleep(max(0, start - time.time() - 20))
    try:
        async with asyncio.timeout(max(0, start - time.time())):
            await open_sessions(args.port, args.connections, clients, 1, host=args.host)
        log_event(output, "ready", connections=len(clients))
        offset = time.time() - time.monotonic()
        started = start - offset
        if time.monotonic() >= started:
            raise RuntimeError("sessions not ready before scheduled start")
        await asyncio.sleep(max(0, started - time.monotonic()))
        lag = time.monotonic() - started
        if lag > 0.05:
            raise RuntimeError(f"scheduled start missed by {lag:.3f}s")
        deadline = started + args.duration
        before = process_sample(Path("/proc/self"))
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(heartbeats(clients, started=started, deadline=deadline,
                                         period=args.heartbeat_interval, histogram=live))
            pacing = tasks.create_task(churn(args.port, started=started, duration=args.duration,
                                             rate=args.short_per_second, burst=args.short_burst,
                                             histogram=short, host=args.host))
            await asyncio.sleep(max(0, deadline - time.monotonic()))
        elapsed = time.monotonic() - started
        after = process_sample(Path("/proc/self"))
        shift = time.time() - time.monotonic() - offset
        if abs(shift) > 0.05:
            raise RuntimeError(f"wall clock adjustment of {shift:.3f}s")
        if not pacing.result()["short_target_met"]:
            log_event(output, "underloaded", **pacing.result(), short=summarize(short))
            raise RuntimeError("missed scheduled requests")
    finally:
        for _, _, writer in clients:
            writer.close()
        await asyncio.gather(*(writer.wait_closed() for _, _, writer in clients), return_exceptions=True)

    result = {"run_id": args.run_id, "shard": args.shard, "shards": args.shards,
              "host": args.host, "port": args.port, "connections": len(clients),
              "window_start_unix": start, "window_end_unix": start + args.duration,
              "start_lag_ms": round(lag * 1000, 3), "clock_shift_ms": round(shift * 1000, 3),
              "elapsed_seconds": elapsed, "load_start": before, "load_end": after,
              "heartbeat_interval": args.heartbeat_interval, "short_per_second": args.short_per_second,
              "short_burst": args.short_burst, **pacing.result(),
              "long": summarize(live), "short": summarize(short),
              "long_histogram_ms": dict(live), "short_histogram_ms": dict(short)}
    (args.output / "summary.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    log_event(output, "completed", **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", type=lab_address, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--shard", type=int, required=True)
    parser.add_argument("--shards", type=int, required=True)
    parser.add_argument("--start-at", type=int, required=True, help="same future Unix timestamp on all clients")
    parser.add_argument("--duration", type=int, required=True)
    parser.add_argument("--connections", type=int, required=True)
    parser.add_argument("--heartbeat-interval", type=int, default=10)
    parser.add_argument("--short-per-second", type=int, default=20)
    parser.add_argument("--short-burst", type=int, default=1)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not args.run_id.strip() or not 0 <= args.shard < args.shards or not 1 <= args.port <= 65535:
        parser.error("specify a run ID, valid client index and gateway port")
    if args.start_at <= time.time() or args.duration < 1 or not 1 <= args.connections <= 100000:
        parser.error("use a future start time, positive duration and 1–100000 connections")
    if not 1 <= args.heartbeat_interval <= 20 or args.short_per_second < 0:
        parser.error("use a heartbeat interval of 1–20 seconds and a nonnegative rate")
    if not 1 <= args.short_burst <= min(256, max(1, args.short_per_second)):
        parser.error("short-burst must be 1–256 and no larger than the enabled rate")

    # 客户端只持有连接的一端。网关、后端和其他发压机要在各自机器上单独检查。
    plan = inspect_resources(args.connections, short_per_second=args.short_per_second, short_burst=args.short_burst)
    needed = plan["peak_sessions"] + 64
    if plan["peak_sessions"] > plan["ports_per_pair"] or 0 <= plan["fd_hard"] < needed:
        parser.error("insufficient client ports or file descriptors, split the workload across more hosts")
    args.output.mkdir(parents=True)
    if 0 <= plan["fd_soft"] < needed:
        resource.setrlimit(resource.RLIMIT_NOFILE, (needed, plan["fd_hard"]))
    with (args.output / "events.jsonl").open("x", encoding="utf-8", buffering=1) as output:
        log_event(output, "starting", argv={**vars(args), "output": str(args.output)},
                  cpus=sorted(os.sched_getaffinity(0)), ports=plan["ports_per_pair"], fd_required=needed)
        try:
            asyncio.run(run(args, output))
        except BaseException as error:
            log_event(output, "failed", error=repr(error))
            raise


if __name__ == "__main__":
    main()
