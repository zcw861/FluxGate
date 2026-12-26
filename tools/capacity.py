#!/usr/bin/env python3
"""Measure versioned FluxGate binaries and Nginx Stream against the same local backends."""

import argparse
import asyncio
from contextlib import ExitStack, contextmanager, nullcontext
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import sys
import socket
from statistics import median
import subprocess
from threading import Event, Thread
import time

from acceptance import (LOOPBACK, add_gateway_arguments, check_gateway, gateway_config,
                        gateway_options, managed_process, reserve_ports, wait_tcp)
from baseline import process_sample, result_value
import tcp_stats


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
        location = /warm {{ access_log off; return 200 '{'x' * 39}'; }}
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


def read_ab_run(out, index, expected, clock_shift_ms, *, wall_seconds=None):
    """核对一条发压进程的摘要与逐请求结果，缺样本时不能用剩余的快请求判定达标。"""
    raw = (out / f"ab-{index}.log").read_text(encoding="utf-8")
    # 系统实时时钟可能在发压期间回拨又恢复，首尾偏差很小也可能得到负总时长。
    elapsed = result_value(raw, "Time taken for tests:", float, signed=True)
    completed = result_value(raw, "Complete requests:", int)
    failed = result_value(raw, "Failed requests:", int)
    non_2xx = result_value(raw, "Non-2xx responses:", int, optional=True)
    if completed > expected or failed > completed or non_2xx > completed:
        raise ValueError(f"invalid ApacheBench counts in {out}/ab-{index}.log")
    # 父进程从启动前到子进程退出后的单调时钟区间是实际发压时长的上界。
    # 正向跳变也可能制造不可能的总时长，沿用首尾校时检查的2毫秒容差。
    if wall_seconds is not None and elapsed > wall_seconds + 0.002:
        raise ClockAdjustment(clock_shift_ms, f"ab-{index} duration {elapsed}s exceeds process wall {wall_seconds}s")
    path = out / f"latency-{index}.tsv"
    samples = list(read_ab_latencies(path, elapsed, clock_shift_ms))
    if len(samples) != completed:
        raise ValueError(f"{path}: {len(samples)} samples for {completed} completed requests")
    failures = min(expected, expected - completed + failed + non_2xx)
    return elapsed, failures, samples


def ab_jobs(ports, profile, concurrency, load_cpus):
    """各发压进程的目标、CPU、请求数和并发。比较发压能力时保持总负载与两端比例。"""
    counts = {"keepalive": (20000, 20000), "short": (6000, 6000),
              "large": (1000, 1000), "mixed": (20000, 2400)}[profile]
    drivers = len(load_cpus)
    if len(ports) != 2 or (drivers != 2 and (drivers != 4 or profile != "short")):
        raise ValueError("four load processes are only supported for two-target short runs")
    if concurrency < drivers or concurrency % drivers:
        raise ValueError("concurrency must divide evenly across load processes")
    # 直连时交替指向两个后端，经网关时两个端口相同。每个进程使用独立计时文件。
    return [(ports[i % 2], cpu, counts[i % 2] // (drivers // 2), concurrency // drivers)
            for i, cpu in enumerate(load_cpus)]


def ab_profile(out, ports, profile, concurrency, load_cpus, *, warmup=False):
    path = "/warm" if warmup else ("/large" if profile == "large" else "/small")
    jobs = ab_jobs(ports, profile, concurrency, load_cpus)
    children, launched, finished = [], [], []
    clock_offset = time.time_ns() - time.monotonic_ns()
    with ExitStack() as resources:
        for i, (port, cpu, requests, clients) in enumerate(jobs):
            keepalive = profile in ("keepalive", "large") or (profile == "mixed" and i == 0)
            command = ["taskset", "-c", str(cpu), "ab", "-q", "-r", "-s", "8", "-n", str(requests),
                       "-c", str(clients), "-g", str(out / f"latency-{i}.tsv")]
            if keepalive:
                command.append("-k")
            command.append(f"http://{LOOPBACK}:{port}{path}")
            launched.append(time.monotonic())
            children.append(resources.enter_context(managed_process(command, out / f"ab-{i}.log")))
        for child in children:
            child.wait(timeout=30)
            finished.append(time.monotonic())
    clock_shift_ms = (time.time_ns() - time.monotonic_ns() - clock_offset) / 1e6
    if abs(clock_shift_ms) > 2:
        raise ClockAdjustment(clock_shift_ms)
    if any(child.returncode != 0 for child in children):
        raise AssertionError(f"ApacheBench failed, see {out}")

    attempts, failures, latencies = 0, 0, []
    ends = []
    for i, (_, _, expected, _) in enumerate(jobs):
        elapsed, failed, samples = read_ab_run(out, i, expected, clock_shift_ms,
                                               wall_seconds=finished[i] - launched[i])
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


def run_case(args, profile, concurrency, variant, out, body_root, *, observer=None):
    out.mkdir()
    clock_shift_ms = None
    effective = None
    *backend_ports, proxy_port, admin = reserve_ports(4)
    configs = [out / f"backend-{i}.conf" for i in range(2)]
    with tcp_stats.observe(out) as tcp, ExitStack() as resources:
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

        if args.warmup:
            # 相同进程先承受一轮完整短连接。单独路径关闭访问日志，预热流量不计入正式带宽。
            warm = out / "warmup"
            warm.mkdir()
            if ab_profile(warm, ports, profile, concurrency, args.load_cpus, warmup=True)[1]:
                raise RuntimeError(f"warmup failed, see {warm}")

        # 可选的调度观测在发压区间外设置线程布局和读取指标，不改变原有负载和计时。
        probe = observer(proxy, backends, admin, out) if observer else nullcontext()
        with probe as details, observe(proxy, backends) as samples:
            if profile == "slow":
                attempts, failures, latencies, duration = asyncio.run(slow_profile(out, ports, concurrency))
            else:
                attempts, failures, latencies, duration, clock_shift_ms = ab_profile(out, ports, profile, concurrency,
                                                                                      args.load_cpus)

    received = sent = served = 0
    for config in configs:
        for line in config.with_suffix(".access").read_text(encoding="utf-8").splitlines():
            status, request_bytes, response_bytes = map(int, line.split())
            if status == 200:
                served += 1
                received += request_bytes
                sent += response_bytes
    latencies.sort()
    metrics = {"profile": profile, "concurrency": concurrency, "variant": variant, "duration_seconds": duration,
               "clock_shift_ms": clock_shift_ms,
               "attempts": attempts, "failures": failures, "failure_ratio": failures / attempts,
               "successful_rps": (attempts - failures) / duration,
               "p99_ms": latencies[math.ceil(len(latencies) * .99) - 1] if latencies else None,
               "upstream_request_mib_s": received / duration / MIB, "upstream_response_mib_s": sent / duration / MIB}
    metrics["tcp"] = tcp
    if details is not None:
        metrics["scheduler"] = details
        metrics["upstream"] = dict(responses=served, request_bytes=received, response_bytes=sent)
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


def summarize(rows, *, warmup=False):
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
    summary = {"results": results, "highest_measured_qualifying_loads": boundaries,
               "mode": "warm" if warmup else "cold", "qualified": all(r["qualifies"] for r in results)}
    # 256并发冷启动有单独的优化目标，不能用中位数掩盖个别轮次变慢，也不替代容量标准。
    summary["cold_start_goal_met"] = {
        r["variant"]: r["qualifies"] and r["worst_p99_ms"] <= 30 for r in results
        if not warmup and r["profile"] == "short" and r["concurrency"] == 256}
    summary["comparisons"] = compare_versions(summary)
    return summary


def fresh_case(args, profile, concurrency, variant, out, body_root, *, schedule=None):
    from isolated_loopback import measure
    reply = measure(args, profile, concurrency, variant, out, body_root, schedule)
    if "result" not in reply:
        raise ClockAdjustment(reply["clock_shift_ms"], reply["reason"])
    return reply["result"]


def clock_checked_case(args, profile, concurrency, variant, out, body_root, invalid, *, runner=None):
    run = runner or (fresh_case if getattr(args, "fresh_network", False) else run_case)
    for attempt in range(3):
        attempt_dir = out.with_name(f"{out.name}-retry{attempt}") if attempt else out
        try:
            result = run(args, profile, concurrency, variant, attempt_dir, body_root)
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


def compare_versions(summary):
    """相同负载下比较中位数。吞吐越高越好，延迟差为正表示变慢。"""
    indexed = {(r["profile"], r["concurrency"], r["variant"]): r for r in summary["results"]}
    pairs = []
    for (profile, concurrency, variant), current in indexed.items():
        old = indexed.get((profile, concurrency, "previous"))
        if variant != "current" or old is None:
            continue
        old_rate = old["successful_rps"]
        delta = 100 * (current["successful_rps"] / old_rate - 1) if old_rate else None
        latency = None
        if "p99_ms" in old and "p99_ms" in current:
            latency = current["p99_ms"] - old["p99_ms"]
        pairs.append({"profile": profile, "concurrency": concurrency, "throughput_change_pct": delta,
                      "p99_change_ms": latency, "lost_qualification": old["qualifies"] and not current["qualifies"]})
    return pairs


def write_report(path, rows, summary):
    lines = ["# 容量对照", "", "每轮按同一路径合并两路发压的请求，P99表示覆盖99%请求的耗时。"
             "汇总取各轮中位数，任一轮失败率高于0.1%或延迟超线即标为未达标。", "",
             "| 负载 | 并发 | 路径 | 轮数 | 成功请求/秒 | P99(ms) | 最差P99(ms) | 失败 | 达标 |",
             "|---|---:|---|---:|---:|---:|---:|---:|---|"]
    for r in summary["results"]:
        lines.append(f"| {r['profile']} | {r['concurrency']} | {r['variant']} | {r['runs']} | "
                     f"{r['successful_rps']:.1f} | {r.get('p99_ms', '—')} | {r['worst_p99_ms']} | "
                     f"{r['failures']} | {'是' if r['qualifies'] else '否'} |")
    lines.insert(2, "同进程预热后测量。" if summary["mode"] == "warm" else "每个组合重新启动，未执行预热。")
    overflow = [row["directory"] for row in rows if row.get("tcp", {}).get("time_wait_overflows")]
    unknown = sum(row.get("tcp", {}).get("time_wait_overflows") is None for row in rows)
    if overflow or unknown:
        lines += ["", "## TCP环境提示", "",
                  f"{len(overflow)}轮出现TIME_WAIT记录溢出，{unknown}轮缺少有效溢出计数。"
                  "计数覆盖整个网络命名空间。明细见逐轮目录中的tcp.json，容量判断仍按失败率与P99执行。"]
    if summary["cold_start_goal_met"]:
        lines += ["", "## 256并发短连接冷启动逐轮P99不超过30ms且容量达标", ""]
        for name, met in summary["cold_start_goal_met"].items():
            lines.append(f"- {name} {'达到' if met else '未达到'}")
    if summary["comparisons"]:
        lines += ["", "## 当前版相对对照版", "", "吞吐变化为负表示下降，延迟差为正表示变慢。", "",
                  "| 负载 | 并发 | 吞吐变化 | P99差(ms) | 从达标变为未达标 |", "|---|---:|---:|---:|---|"]
        for pair in summary["comparisons"]:
            delta = pair["throughput_change_pct"]
            value = f"{delta:+.2f}%" if delta is not None else "—"
            lines.append(f"| {pair['profile']} | {pair['concurrency']} | {value} | {pair['p99_change_ms']} | "
                         f"{'是' if pair['lost_qualification'] else '否'} |")
    lines += ["", "## 每轮数据", "", "监听列为网关实际报告的值，1为多监听，0为单监听，未报告时留空。", "",
              "| 轮次 | 原始目录 | 线程 | 监听 | 成功请求/秒 | P99(ms) | 失败 |", "|---:|---|---:|---:|---:|---:|---:|"]
    for r in rows:
        config = r.get("effective_gateway", {})
        worker, mode = config.get("workers"), config.get("reuse_port")
        lines.append(f"| {r['round']} | [{r['directory']}]({r['directory']}/) | {worker or ''} | "
                     f"{mode if mode is not None else ''} | {r['successful_rps']:.1f} | {r['p99_ms']} | {r['failures']} |")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def binary_info(path, build):
    record = {"file": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    revision = path.parent.parent / "REVISION"
    if path.parent.name == "bin" and revision.is_file():
        record["revision"] = revision.read_text(encoding="utf-8").strip()
    commands = (build or path.parent) / "compile_commands.json"
    if commands.is_file():
        # 只取程序入口的编译命令，不拷贝可能含环境变量的整份CMake缓存。
        entries = json.loads(commands.read_text(encoding="utf-8"))
        record["compile"] = next((item for item in entries if Path(item["file"]).name == "main.cpp"), None)
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--current", type=Path)
    parser.add_argument("--previous-build", type=Path)
    parser.add_argument("--current-build", type=Path)
    parser.add_argument("--stream-module", type=Path)
    parser.add_argument("--profiles", nargs="+", choices=PROFILES, default=list(PROFILES))
    parser.add_argument("--variants", nargs="+", choices=VARIANTS, default=list(VARIANTS))
    parser.add_argument("--require-qualified", action="store_true", help="exit 1 after saving any failed capacity check")
    parser.add_argument("--warmup", action="store_true", help="run one excluded round before each short test")
    parser.add_argument("--fresh-network", action="store_true", help="use a new Linux loopback namespace per attempt")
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
    if len(set(args.profiles)) != len(args.profiles) or len(set(args.variants)) != len(args.variants):
        parser.error("duplicate profiles or variants")
    if args.warmup and args.profiles != ["short"]:
        parser.error("--warmup requires --profiles short")
    if args.include_deferred and ("current" not in args.variants or "short" not in args.profiles):
        parser.error("--include-deferred requires current and short")
    cpus = args.gateway_cpus + args.backend_cpus + args.load_cpus
    if len(set(cpus)) != len(cpus) or not set(cpus) <= os.sched_getaffinity(0):
        parser.error("assign distinct available Linux CPUs to the gateway, backends and load generators")
    os.sched_setaffinity(0, args.load_cpus)
    metadata = {}
    for variant in args.variants:
        if variant == "direct":
            continue
        name = "stream_module" if variant == "stream" else variant
        path = getattr(args, name)
        build = getattr(args, name + "_build", None)
        if not path or not path.is_file():
            parser.error(f"{variant} requires --{name.replace('_', '-')} FILE")
        if build and not (build / "compile_commands.json").is_file():
            parser.error(f"missing compile_commands.json in {build}")
        path = path.resolve()
        setattr(args, name, path)
        metadata[name] = binary_info(path, build)
    args.output = args.output.resolve()
    args.output.mkdir(parents=True)
    body_root = args.output / "fixtures"
    body_root.mkdir()
    (body_root / "large").write_bytes(b"x" * (256 * 1024))
    (args.output / "environment.json").write_text(json.dumps({"binaries": metadata, "rounds": args.rounds,
        "gateway": {"previous": args.previous_settings, "current": args.current_settings},
        "nginx_stream_workers": args.workers, "kernel": os.uname().release, "argv": sys.argv,
        "profiles": args.profiles, "variants": args.variants, "warmup": args.warmup, "fresh_network": args.fresh_network,
        "gateway_cpus": args.gateway_cpus, "backend_cpus": args.backend_cpus, "load_cpus": args.load_cpus,
        "include_deferred": args.include_deferred, "nginx": subprocess.getoutput("nginx -v")}, indent=2) + "\n",
        encoding="utf-8")
    rows = []
    with ((args.output / "runs.jsonl").open("w", encoding="utf-8", buffering=1) as raw,
          (args.output / "clock-adjustments.jsonl").open("w", encoding="utf-8", buffering=1) as invalid):
        for round_id in range(1, args.rounds + 1):
            for profile in args.profiles:
                concurrencies, _ = PROFILES[profile]
                variants = tuple(args.variants)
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
    summary = summarize(rows, warmup=args.warmup)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    write_report(args.output / "REPORT.md", rows, summary)
    if args.require_qualified and not summary["qualified"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
