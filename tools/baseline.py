"""Measure a running FluxGate against a controlled HTTP backend on Linux."""

import argparse
import contextlib
import hashlib
import json
import os
import pathlib
import platform
import re
import shutil
import socket
import statistics
import subprocess
import time
import urllib.parse


def open_fd_count(proc):
    # 支持该计数的Linux内核直接给出当前打开数。FDSize是描述符表的容量，不能替代实际数量。
    directory = proc / "fd"
    count = directory.stat().st_size
    if count:
        return count
    # 较旧的内核返回0。此时才枚举名称，避免为每个描述符创建Path对象。
    return len(os.listdir(directory))


def process_sample(proc):
    stat = (proc / "stat").read_text().rsplit(")", maxsplit=1)[1].split()
    status = (proc / "status").read_text()
    return {
        "time": time.monotonic(),
        "cpu_seconds": (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK"),
        "rss_kib": int(re.search(r"^VmRSS:\s+(\d+)", status, re.MULTILINE)[1]),
        "fd_count": open_fd_count(proc),
    }


def collect_load(args, proc, name, keepalive, idle_count):
    with contextlib.ExitStack() as idle_connections:
        target = urllib.parse.urlsplit(args.url)
        port = 80 if target.port is None else target.port
        sockets = [
            idle_connections.enter_context(socket.create_connection((target.hostname, port), timeout=5))
            for _ in range(idle_count)
        ]
        if sockets:
            time.sleep(0.5)

        requests = args.requests if keepalive else args.short_requests
        command = [args.ab, "-r", "-s", "10", "-n", str(requests), "-c", str(args.concurrency)]
        if keepalive:
            command.append("-k")
        command.append(args.url)
        samples = [process_sample(proc)]
        raw = args.output / f"{name}.txt"
        with raw.open("w", encoding="utf-8") as output:
            process = subprocess.Popen(
                command, stdout=output, stderr=subprocess.STDOUT,
                env={**os.environ, "LC_ALL": "C"},
            )
            deadline = time.monotonic() + args.timeout
            try:
                while process.poll() is None:
                    try:
                        process.wait(timeout=0.25)
                    except subprocess.TimeoutExpired:
                        samples.append(process_sample(proc))
                    if process.poll() is None and time.monotonic() >= deadline:
                        raise TimeoutError(f"{name} exceeded {args.timeout}s")
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
        samples.append(process_sample(proc))
        if process.returncode:
            raise RuntimeError(f"{name} returned {process.returncode}; see {raw}")

        for idle in sockets:
            idle.setblocking(False)
            try:
                data = idle.recv(1, socket.MSG_PEEK)
            except BlockingIOError:
                continue
            raise RuntimeError(f"{name}: an idle connection returned unexpected data or EOF ({data!r})")

        raw_text = raw.read_text(encoding="utf-8")
        summary = {
            "command": command,
            "planned_requests": requests,
            "idle_connections": idle_count,
            "wall_seconds": samples[-1]["time"] - samples[0]["time"],
            "complete_requests": result_value(raw_text, "Complete requests:", int),
            "failed_requests": result_value(raw_text, "Failed requests:", int),
            "non_2xx_responses": result_value(raw_text, "Non-2xx responses:", int, optional=True),
            "keepalive_requests": result_value(raw_text, "Keep-Alive requests:", int, optional=True),
            "requests_per_second": result_value(raw_text, "Requests per second:", float),
            "p99_ms": result_value(raw_text, "99%", float),
            "gateway_cpu_seconds": samples[-1]["cpu_seconds"] - samples[0]["cpu_seconds"],
            "sampled_peak_rss_kib": max(sample["rss_kib"] for sample in samples),
            "sampled_peak_fds": max(sample["fd_count"] for sample in samples),
            "samples": samples,
        }
        (args.output / f"{name}.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        print(f"{name}: {summary['requests_per_second']:.2f} req/s, P99 {summary['p99_ms']:.1f} ms")
        return summary


def result_value(text, label, converter, optional=False, *, signed=False):
    # 只允许明确需要检查时钟回拨的字段带符号。请求数等字段仍按原约束解析。
    number = r"([+-]?[\d.]+)" if signed else r"([\d.]+)"
    match = re.search(r"^\s*" + re.escape(label) + r"\s+" + number, text, re.MULTILINE)
    if match is not None:
        return converter(match[1])
    if optional:
        return 0
    raise ValueError(f"ApacheBench output is missing {label}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pid", type=int, required=True, help="running FluxGate PID")
    parser.add_argument("--url", required=True, help="HTTP endpoint routed through FluxGate")
    parser.add_argument("--config", type=pathlib.Path, required=True, help="running gateway's config file")
    parser.add_argument("--commit", required=True, help="Git revision used to build the binary")
    parser.add_argument("--output", type=pathlib.Path, required=True, help="new results directory")
    parser.add_argument("--ab", default="ab", help="ApacheBench executable")
    parser.add_argument("--requests", type=int, default=100000)
    parser.add_argument("--short-requests", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--idle-connections", type=int, default=256)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=60)
    args = parser.parse_args()

    try:
        url = urllib.parse.urlsplit(args.url)
        port = 80 if url.port is None else url.port
    except ValueError as error:
        parser.error(str(error))
    if url.scheme != "http" or not url.hostname or not 1 <= port <= 65535:
        parser.error("--url must name an HTTP endpoint")
    if args.pid <= 0 or not 1 <= args.concurrency <= min(args.requests, args.short_requests):
        parser.error("provide a valid gateway PID and positive concurrency no greater than requests")
    if min(args.idle_connections, args.rounds, args.timeout) <= 0:
        parser.error("idle-connections, rounds, and timeout must be positive")
    if platform.system() != "Linux" or shutil.which(args.ab) is None:
        parser.error("Linux and ApacheBench (ab) are required")

    import resource

    proc = pathlib.Path(f"/proc/{args.pid}")
    fd_limit = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
    if fd_limit != resource.RLIM_INFINITY and fd_limit < args.idle_connections + args.concurrency + 32:
        parser.error("raise the benchmark process file descriptor limit")
    binary = proc / "exe"
    manifest = {
        "build_commit": args.commit,
        "binary_path": os.readlink(binary),
        "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "linux": platform.platform(),
        "runner_cpu_count": len(os.sched_getaffinity(0)),
        "gateway_cpus": sorted(os.sched_getaffinity(args.pid)),
        "gateway_pid": args.pid,
        "cpu_info": pathlib.Path("/proc/cpuinfo").read_text().split("\n\n", 1)[0],
        "gateway_limits": (proc / "limits").read_text(),
        "settings": {**vars(args), "output": str(args.output), "config": str(args.config)},
    }
    args.output.mkdir(parents=True, exist_ok=False)
    shutil.copyfile(args.config, args.output / "fluxgate.conf")
    (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    with (args.output / "warmup.txt").open("w", encoding="utf-8") as warmup:
        subprocess.run(
            [args.ab, "-q", "-k", "-n", "100", "-c", "5", args.url],
            stdout=warmup, stderr=subprocess.STDOUT, check=True, timeout=args.timeout,
        )
    workloads = {"keepalive": (True, 0), "mixed": (True, args.idle_connections), "short": (False, 0)}
    reports = {name: [] for name in workloads}
    for run in range(1, args.rounds + 1):
        for name, (keepalive, idle_count) in workloads.items():
            reports[name].append(collect_load(args, proc, f"{run:02}-{name}", keepalive, idle_count))

    metrics = ("requests_per_second", "p99_ms", "gateway_cpu_seconds", "sampled_peak_rss_kib", "sampled_peak_fds")
    summary = {}
    for name, runs in reports.items():
        summary[name] = {}
        for metric in metrics:
            values = [run[metric] for run in runs]
            summary[name][metric] = {"median": statistics.median(values), "min": min(values), "max": max(values)}
        summary[name]["failed_requests"] = sum(run["failed_requests"] for run in runs)
        summary[name]["non_2xx_responses"] = sum(run["non_2xx_responses"] for run in runs)
        summary[name]["keepalive_requests"] = sum(run["keepalive_requests"] for run in runs)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    for name, runs in reports.items():
        for number, run in enumerate(runs, start=1):
            if (run["complete_requests"] != run["planned_requests"] or run["failed_requests"]
                    or run["non_2xx_responses"]):
                raise RuntimeError(f"{number:02}-{name} contains incomplete or failed requests; see {args.output}")
            if name != "short" and run["keepalive_requests"] <= args.concurrency:
                raise RuntimeError(f"{number:02}-{name} did not reuse connections; see {args.output}")


if __name__ == "__main__":
    main()
