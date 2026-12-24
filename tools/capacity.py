#!/usr/bin/env python3
"""Measure versioned FluxGate binaries and Nginx Stream against the same local backends."""

import argparse
import asyncio
from contextlib import ExitStack, contextmanager
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import socket
from statistics import median
import subprocess
from threading import Event, Thread
import time

from acceptance import (LOOPBACK, add_gateway_arguments, check_gateway, gateway_config,
                        gateway_options, managed_process, reserve_ports, wait_tcp)
from baseline import process_sample, result_value


PROFILES = {
    "keepalive": ((16, 64, 128), 5),
    "short": ((32, 128, 256), 80),
    "large": ((8, 32, 64), 100),
    "slow": ((8, 32, 64), 500),
    "mixed": ((16, 64, 128), 5),
}
VARIANTS = ("direct", "previous", "current", "stream")
MIB = 1024 ** 2


class ClockAdjustment(Exception):
    """ApacheBench wall-clock measurements cannot be used for this attempt."""

    def __init__(self, shift_ms, reason=None):
        super().__init__(shift_ms)
        self.reason = reason


def read_ab_latencies(path, elapsed_seconds, clock_shift_ms):
    # 测量期间时钟可能先跳变再回拨，首尾偏差很小也会产生不可能的单请求耗时。
    # 按各发压进程自己的测试区间检查，给TSV整数毫秒舍入留1ms。异常时整轮重跑。
    if not math.isfinite(elapsed_seconds) or elapsed_seconds <= 0:
        raise ClockAdjustment(clock_shift_ms, f"{path.name} invalid duration {elapsed_seconds}s")
    limit_ms = elapsed_seconds * 1000 + 1
    with path.open(encoding="utf-8") as points:
        for row in csv.DictReader(points, delimiter="\t"):
            value = float(row["ttime"])
            if not 0 <= value <= limit_ms:
                raise ClockAdjustment(clock_shift_ms,
                                      f"{path.name} ttime={value}ms outside {elapsed_seconds}s run")
            yield value


def nginx_config(path, contents, *, workers=1, module=None):
    lines = []
    if module:
        lines.append(f"load_module {json.dumps(str(module))};")
    lines += [f"worker_processes {workers};", f"pid {json.dumps(str(path.with_suffix('.pid')))};",
              "error_log stderr warn;", "events { worker_connections 4096; }", contents]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def nginx_command(path, cpu):
    return ["taskset", "-c", cpu, "nginx", "-p", f"{path.parent}/", "-c", path, "-g", "daemon off;"]


def backend_config(path, port, body_root):
    nginx_config(path, f"""http {{
    log_format capacity '$status $request_length $bytes_sent';
    access_log {json.dumps(str(path.with_suffix('.access')))} capacity buffer=64k;
    keepalive_timeout 60s;
    keepalive_requests 100000;
    sendfile on;
    server {{
        listen {LOOPBACK}:{port} backlog=4096;
        location = /small {{ return 200 '{'x' * 39}'; }}
        location = /large {{ root {json.dumps(str(body_root))}; }}
    }}
}}""")


def stream_config(path, port, backends, module, workers):
    upstreams = " ".join(f"server {LOOPBACK}:{backend};" for backend in backends)
    nginx_config(path, f"""stream {{
    upstream app {{ least_conn; {upstreams} }}
    server {{
        listen {LOOPBACK}:{port} backlog=4096;
        proxy_pass app;
        proxy_buffer_size 64k;
        proxy_connect_timeout 3s;
        proxy_timeout 60s;
        proxy_half_close on;
        proxy_next_upstream off;
    }}
}}""", workers=workers, module=module)


def process_group(processes):
    pids = []
    for process in processes:
        pids.append(process.pid)
        pids.extend(int(pid) for pid in Path(f"/proc/{process.pid}/task/{process.pid}/children").read_text().split())
    return [Path(f"/proc/{pid}") for pid in pids]


def sample_group(group):
    samples = [process_sample(path) for path in group]
    return {field: sum(sample[field] for sample in samples) for field in ("cpu_seconds", "rss_kib", "fd_count")}


@contextmanager
def observe(proxy, backends):
    stop = Event()
    groups = {"proxy": process_group(proxy), "backends": process_group(backends)}
    samples = []
    def sample():
        samples.append({"time": time.monotonic(), **{name: sample_group(group) for name, group in groups.items()}})
    def poll():
        while not stop.wait(0.02):
            sample()

    sample()
    thread = Thread(target=poll)
    thread.start()
    try:
        yield samples
    finally:
        stop.set()
        thread.join()
        sample()


def read_ab_run(out, index, expected, clock_shift_ms):
    """核对一条发压进程的摘要与逐请求结果，缺样本时不能用剩余的快请求判定达标。"""
    raw = (out / f"ab-{index}.log").read_text(encoding="utf-8")
    elapsed = result_value(raw, "Time taken for tests:", float)
    completed = result_value(raw, "Complete requests:", int)
    failed = result_value(raw, "Failed requests:", int)
    non_2xx = result_value(raw, "Non-2xx responses:", int, optional=True)
    if completed > expected or failed > completed or non_2xx > completed:
        raise ValueError(f"invalid ApacheBench counts in {out}/ab-{index}.log")
    path = out / f"latency-{index}.tsv"
    samples = list(read_ab_latencies(path, elapsed, clock_shift_ms))
    if len(samples) != completed:
        raise ValueError(f"{path}: {len(samples)} samples for {completed} completed requests")
    failures = min(expected, expected - completed + failed + non_2xx)
    return elapsed, failures, samples


def ab_profile(out, ports, profile, concurrency, load_cpus):
    path = "/large" if profile == "large" else "/small"
    counts = {"keepalive": (20000, 20000), "short": (6000, 6000),
              "large": (1000, 1000), "mixed": (20000, 2400)}[profile]
    children, launched = [], []
    clock_offset = time.time_ns() - time.monotonic_ns()
    with ExitStack() as resources:
        for i, port in enumerate(ports):
            keepalive = profile in ("keepalive", "large") or (profile == "mixed" and i == 0)
            command = ["taskset", "-c", str(load_cpus[i]), "ab", "-q", "-r", "-s", "8", "-n", str(counts[i]),
                       "-c", str(concurrency // 2), "-g", str(out / f"latency-{i}.tsv")]
            if keepalive:
                command.append("-k")
            command.append(f"http://{LOOPBACK}:{port}{path}")
            launched.append(time.monotonic())
            children.append(resources.enter_context(managed_process(command, out / f"ab-{i}.log")))
        for child in children:
            child.wait(timeout=30)
    clock_shift_ms = (time.time_ns() - time.monotonic_ns() - clock_offset) / 1e6
    if abs(clock_shift_ms) > 2:
        raise ClockAdjustment(clock_shift_ms)
    if any(child.returncode != 0 for child in children):
        raise AssertionError(f"ApacheBench failed, see {out}")

    attempts, failures, latencies = 0, 0, []
    ends = []
    for i, expected in enumerate(counts):
        elapsed, failed, samples = read_ab_run(out, i, expected, clock_shift_ms)
        ends.append(launched[i] + elapsed)
        attempts += expected
        failures += failed
        latencies.extend(samples)
    # Use ApacheBench's load interval and launch skew, excluding exit polling and TSV writes.
    return attempts, failures, latencies, max(ends) - launched[0], clock_shift_ms


async def slow_profile(out, ports, concurrency):
    async def connection(index):
        measurements = []
        for _ in range(4):
            start = time.monotonic()
            try:
                async with asyncio.timeout(6):
                    with socket.socket() as sock:
                        sock.setblocking(False)
                        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
                        await asyncio.get_running_loop().sock_connect(sock, (LOOPBACK, ports[index % 2]))
                        reader, writer = await asyncio.open_connection(sock=sock, limit=8192)
                        try:
                            writer.write(b"GET /large HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                            await writer.drain()
                            header = await reader.readuntil(b"\r\n\r\n")
                            if b"200 OK" not in header or b"content-length: 262144" not in header.lower():
                                raise AssertionError("unexpected large response headers")
                            for chunk in range(64):
                                if await reader.readexactly(4096) != b"x" * 4096:
                                    raise AssertionError(f"response payload changed at chunk {chunk}")
                                await asyncio.sleep(0.002)
                        finally:
                            writer.close()
                            await writer.wait_closed()
                measurements.append({"latency_ms": (time.monotonic() - start) * 1000})
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, AssertionError) as error:
                measurements.append({"error": repr(error)})
        return measurements

    started = time.monotonic()
    records = [row for group in await asyncio.gather(*(connection(i) for i in range(concurrency))) for row in group]
    duration = time.monotonic() - started
    (out / "slow.jsonl").write_text("".join(json.dumps(row) + "\n" for row in records), encoding="utf-8")
    values = [row["latency_ms"] for row in records if "latency_ms" in row]
    return len(records), len(records) - len(values), values, duration


def run_case(args, profile, concurrency, variant, out, body_root):
    out.mkdir()
    clock_shift_ms = None
    effective = None
    *backend_ports, proxy_port, admin = reserve_ports(4)
    configs = [out / f"backend-{i}.conf" for i in range(2)]
    with ExitStack() as resources:
        backends = []
        for i, (config, port) in enumerate(zip(configs, backend_ports)):
            backend_config(config, port, body_root)
            process = resources.enter_context(managed_process(nginx_command(config, str(args.backend_cpus[i])), out / f"backend-{i}.log",
                                                               stop_signal=signal.SIGQUIT))
            wait_tcp(process, port)
            backends.append(process)
        proxy = []
        ports = backend_ports if variant == "direct" else [proxy_port, proxy_port]
        if variant != "direct":
            config = out / "proxy.conf"
            gateway_cpus = ",".join(map(str, args.gateway_cpus))
            if variant == "stream":
                stream_config(config, proxy_port, backend_ports, args.stream_module, args.workers)
                process = resources.enter_context(managed_process(nginx_command(config, gateway_cpus), out / "proxy.log",
                                                                   stop_signal=signal.SIGQUIT))
            else:
                options = args.previous_settings if variant == "previous" else args.current_settings
                settings = gateway_config(proxy_port, admin, backend_ports, **options)
                if variant == "deferred":
                    settings = settings.replace("[server]\n", "[server]\ndefer_accept_seconds = 1\n", 1)
                config.write_text(settings, encoding="utf-8")
                binary = args.previous if variant == "previous" else args.current
                effective = check_gateway(binary, config, out / "check.log")
                process = resources.enter_context(managed_process([
                    "taskset", "-c", gateway_cpus, binary, "-c", config,
                ], out / "proxy.log"))
            # 通过管理口测启动，避免业务探针抢占首个限流令牌。
            wait_tcp(process, proxy_port if variant == "stream" else admin)
            proxy.append(process)

        if profile == "mixed":
            for i in range(256):
                resources.enter_context(socket.create_connection((LOOPBACK, ports[i % len(ports)]), timeout=3))

        with observe(proxy, backends) as samples:
            if profile == "slow":
                attempts, failures, latencies, duration = asyncio.run(slow_profile(out, ports, concurrency))
            else:
                attempts, failures, latencies, duration, clock_shift_ms = ab_profile(out, ports, profile, concurrency,
                                                                                      args.load_cpus)

    received = sent = 0
    for config in configs:
        for line in config.with_suffix(".access").read_text(encoding="utf-8").splitlines():
            status, request_bytes, response_bytes = map(int, line.split())
            if status == 200:
                received += request_bytes
                sent += response_bytes
    latencies.sort()
    metrics = {"profile": profile, "concurrency": concurrency, "variant": variant, "duration_seconds": duration,
               "clock_shift_ms": clock_shift_ms,
               "attempts": attempts, "failures": failures, "failure_ratio": failures / attempts,
               "successful_rps": (attempts - failures) / duration,
               "p99_ms": latencies[math.ceil(len(latencies) * .99) - 1] if latencies else None,
               "upstream_request_mib_s": received / duration / MIB, "upstream_response_mib_s": sent / duration / MIB}
    if effective is not None:
        metrics["effective_gateway"] = effective
    for role in ("proxy", "backends"):
        metrics[f"{role}_cpu_seconds"] = samples[-1][role]["cpu_seconds"] - samples[0][role]["cpu_seconds"]
        metrics[f"{role}_peak_rss_kib"] = max(row[role]["rss_kib"] for row in samples)
        metrics[f"{role}_peak_fds"] = max(row[role]["fd_count"] for row in samples)
    if attempts > failures:
        metrics["proxy_cpu_us_per_success"] = metrics["proxy_cpu_seconds"] * 1e6 / (attempts - failures)
    else:
        metrics["proxy_cpu_us_per_success"] = None
    (out / "resources.json").write_text(json.dumps(samples, indent=2) + "\n", encoding="utf-8")
    return metrics


def summarize(rows):
    grouped = {}
    for row in rows:
        key = (row["profile"], row["concurrency"], row["variant"])
        grouped.setdefault(key, []).append(row)
    results = []
    for (profile, concurrency, variant), runs in grouped.items():
        numeric = ("successful_rps", "p99_ms", "upstream_request_mib_s", "upstream_response_mib_s",
                   "proxy_cpu_seconds", "proxy_cpu_us_per_success", "proxy_peak_rss_kib", "proxy_peak_fds",
                   "backends_cpu_seconds")
        medians = {key: median(run[key] for run in runs if run[key] is not None)
                   for key in numeric if any(run[key] is not None for run in runs)}
        ceiling = PROFILES[profile][1]
        qualifies = all(run["failure_ratio"] <= 0.001 and run["p99_ms"] is not None and run["p99_ms"] <= ceiling for run in runs)
        p99_values = [run["p99_ms"] for run in runs if run["p99_ms"] is not None]
        results.append({"profile": profile, "concurrency": concurrency, "variant": variant, "runs": len(runs),
                        "failures": sum(run["failures"] for run in runs), "p99_limit_ms": ceiling,
                        "worst_p99_ms": max(p99_values, default=None),
                        "qualifies": qualifies, **medians})
    boundaries = []
    for profile in PROFILES:
        for variant in VARIANTS + ("deferred",):
            eligible = [item for item in results if item["profile"] == profile and item["variant"] == variant and item["qualifies"]]
            if eligible:
                boundaries.append(max(eligible, key=lambda item: item["successful_rps"]))
    return {"results": results, "highest_measured_qualifying_loads": boundaries}


def clock_checked_case(args, profile, concurrency, variant, out, body_root, invalid):
    for attempt in range(3):
        attempt_dir = out.with_name(f"{out.name}-retry{attempt}") if attempt else out
        try:
            result = run_case(args, profile, concurrency, variant, attempt_dir, body_root)
            result["directory"] = attempt_dir.name
            return result
        except ClockAdjustment as error:
            shift, = error.args
            record = {"directory": attempt_dir.name, "clock_shift_ms": shift}
            if error.reason:
                record["reason"] = error.reason
            invalid.write(json.dumps(record) + "\n")
            reason = error.reason or f"wall clock shift of {shift:.1f}ms"
            print(f"{attempt_dir.name}: invalid timing ({reason})", flush=True)
    raise RuntimeError(f"wall time changed in three consecutive attempts for {out.name}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous", type=Path, required=True)
    parser.add_argument("--current", type=Path, required=True)
    parser.add_argument("--stream-module", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=3)
    add_gateway_arguments(parser, compare=True)
    parser.add_argument("--gateway-cpus", nargs="+", type=int, default=[6, 7])
    parser.add_argument("--backend-cpus", nargs=2, type=int, default=[8, 9])
    parser.add_argument("--load-cpus", nargs=2, type=int, default=[10, 11])
    parser.add_argument("--include-deferred", action="store_true", help="also test TCP_DEFER_ACCEPT for short HTTP requests")
    args = parser.parse_args()
    args.current_settings = gateway_options(parser, args)
    args.previous_settings = gateway_options(parser, args, previous=True)
    if args.rounds < 1:
        parser.error("rounds must be positive")
    cpus = args.gateway_cpus + args.backend_cpus + args.load_cpus
    if len(set(cpus)) != len(cpus) or not set(cpus) <= os.sched_getaffinity(0):
        parser.error("assign distinct available Linux CPUs to the gateway, backends and load generators")
    os.sched_setaffinity(0, args.load_cpus)
    for name in ("previous", "current", "stream_module"):
        setattr(args, name, getattr(args, name).resolve(strict=True))
    args.output = args.output.resolve()
    args.output.mkdir(parents=True)
    body_root = args.output / "fixtures"
    body_root.mkdir()
    (body_root / "large").write_bytes(b"x" * (256 * 1024))
    metadata = {name: {"file": str(getattr(args, name)), "sha256": hashlib.sha256(getattr(args, name).read_bytes()).hexdigest()}
                for name in ("previous", "current", "stream_module")}
    (args.output / "environment.json").write_text(json.dumps({"binaries": metadata, "rounds": args.rounds,
        "gateway": {"previous": args.previous_settings, "current": args.current_settings},
        "nginx_stream_workers": args.workers,
        "gateway_cpus": args.gateway_cpus, "backend_cpus": args.backend_cpus, "load_cpus": args.load_cpus,
        "include_deferred": args.include_deferred, "nginx": subprocess.getoutput("nginx -v")}, indent=2) + "\n",
        encoding="utf-8")
    rows = []
    with ((args.output / "runs.jsonl").open("w", encoding="utf-8", buffering=1) as raw,
          (args.output / "clock-adjustments.jsonl").open("w", encoding="utf-8", buffering=1) as invalid):
        for round_id in range(1, args.rounds + 1):
            for profile, (concurrencies, _) in PROFILES.items():
                variants = VARIANTS
                if args.include_deferred and profile == "short":
                    variants += ("deferred",)
                for i, concurrency in enumerate(concurrencies):
                    offset = (round_id + i) % len(variants)
                    for variant in variants[offset:] + variants[:offset]:
                        out = args.output / f"{round_id}-{profile}-{concurrency}-{variant}"
                        result = clock_checked_case(args, profile, concurrency, variant, out, body_root, invalid)
                        result["round"] = round_id
                        rows.append(result)
                        raw.write(json.dumps(result) + "\n")
                        print(f"{round_id} {profile} {concurrency} {variant} "
                              f"{result['successful_rps']:.0f} req/s P99={result['p99_ms']}ms failures={result['failures']}", flush=True)
    summary = summarize(rows)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
