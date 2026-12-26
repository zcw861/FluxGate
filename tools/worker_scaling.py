#!/usr/bin/env python3
"""用本机HTTP短连接测量工作线程数量、核心布局和调度成本。"""

import argparse
from contextlib import contextmanager
from functools import partial
import json
import os
from pathlib import Path
import resource
from statistics import median
import sys
import time

from acceptance import final_gateway_metrics, gateway_metrics, wait_until
from capacity import binary_info, clock_checked_case, fresh_case, process_group, run_case
import worker_stats


def children_cpu():
    # 观测区间内只有发压子进程退出并被等待。网关与Nginx在区间结束后才退出。
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


def readings(groups):
    return {role: [worker_stats.snapshot(path) for path in paths] for role, paths in groups.items()}


def admitted(metrics, workers):
    return [metrics[f'fluxgate_worker_admitted_total{{worker="{i}"}}'] for i in range(workers)]


@contextmanager
def scheduler(proxy, backends, admin, directory, *, layout, count, placement, sample):
    workers = worker_stats.place_workers(proxy[0], layout, count, placement) if proxy else []
    groups = {"workers": workers, "backends": process_group(backends)}
    if proxy:
        groups["main"] = [Path(f"/proc/{proxy[0].pid}/task/{proxy[0].pid}")]
    before = readings(groups)
    load_start = children_cpu()
    start = time.monotonic_ns()
    data = {}
    yield data
    elapsed = time.monotonic_ns() - start
    data["load_cpu_seconds"] = children_cpu() - load_start
    after = readings(groups)
    data["observation_ns"] = elapsed
    for role, entries in before.items():
        data[role] = [worker_stats.delta(a, b) for a, b in zip(entries, after[role])]

    if proxy:
        def settled():
            m = gateway_metrics(admin)
            return m if m["fluxgate_connections_in_use"] == 0 and m["fluxgate_pending_connections"] == 0 else None

        metrics = wait_until(settled, "gateway sessions did not settle")
        (directory / "metrics.json").write_text(json.dumps(metrics, indent=2) + "\n")
        if sample:
            if metrics["fluxgate_latency_sample_interval"] != sample:
                raise ValueError("unexpected latency sampling interval")
            for row, value in zip(data["workers"], admitted(metrics, count)):
                row["admitted"] = value
    record = {"before": before, "after": after, "result": data}
    (directory / "scheduler.json").write_text(json.dumps(record, indent=2) + "\n")


def check_result(row, directory, count, sample, reuse_port):
    # 失败轮次必须保留，不能将被拒绝或缺失的请求计作更高的成功吞吐。
    if row["failures"]:
        return
    upstream = row["upstream"]
    if upstream["responses"] != row["attempts"]:
        raise ValueError(f"missing backend responses in {directory}")
    if not count:
        return
    effective = row["effective_gateway"]
    if effective["workers"] != count or (reuse_port != "auto" and effective["reuse_port"] != int(reuse_port)):
        raise ValueError(f"unexpected gateway configuration in {directory}")
    totals = final_gateway_metrics(directory / "proxy.log")
    # 发压进程收尾时可有已建连但未发送请求的连接。HTTP请求按后端的200响应核对，
    # TCP接管、关闭按实际连接数核对，两方向的转发字节必须与请求日志一致。
    accepted = totals["accepted"]
    row["accepted"] = accepted
    if (accepted < row["attempts"] or totals["closed_end_of_stream"] != accepted
            or totals["c2b_bytes"] != upstream["request_bytes"] or totals["b2c_bytes"] != upstream["response_bytes"]
            or any(totals[key] for key in ("active", "connecting", "rejected", "connect_failures", "connections_in_use"))):
        raise ValueError(f"incomplete connection lifecycle in {directory}")
    if sample and sum(w["admitted"] for w in row["scheduler"]["workers"]) != accepted:
        raise ValueError(f"worker admission count mismatch in {directory}")


def schedule(counts, placements, variants, rounds, direct):
    # 每轮轮换先测的线程数，奇偶轮调换相邻的策略和版本。保留每一轮，不挑最快的一次。
    for turn in range(rounds):
        shift = turn % len(counts)
        if direct and turn % 2 == 0:
            yield turn + 1, 0, "direct", "direct"
        for count in counts[shift:] + counts[:shift]:
            for placement in (placements if turn % 2 == 0 else placements[::-1]):
                for version in (variants if (turn + placements.index(placement)) % 2 == 0 else variants[::-1]):
                    yield turn + 1, count, placement, version
        if direct and turn % 2:
            yield turn + 1, 0, "direct", "direct"


def admission_spread(workers):
    """每轮先求接管最多和最少线程的差占平均接管数的百分比。未开启采样时不推算。"""
    if not workers or any("admitted" not in worker for worker in workers):
        return None
    counts = [worker["admitted"] for worker in workers]
    total = sum(counts)
    return (max(counts) - min(counts)) * len(counts) * 100 / total if total else None


def summary(rows):
    groups = {}
    for row in rows:
        key = (row["workers"], row["placement"], row["variant"])
        groups.setdefault(key, []).append(row)

    results = []
    for (count, placement, version), group in groups.items():
        latencies = [r["p99_ms"] for r in group]
        item = dict(workers=count, placement=placement, variant=version, rounds=len(group),
                    failures=sum(r["failures"] for r in group),
                    worst_p99_ms=max(latencies) if None not in latencies else None)
        for name in ("successful_rps", "p99_ms", "proxy_cpu_us_per_success", "load_cores", "backend_cores"):
            values = [row[name] for row in group]
            item[name] = median(values) if None not in values else None
        spread = [admission_spread(row["scheduler"]["workers"]) for row in group]
        item["admission_spread_pct"] = median(spread) if None not in spread else None
        for field in ("cpu_ns", "wait_ns", "voluntary", "involuntary", "migrations", "user_ns", "kernel_ns"):
            values = [[w.get(field) for w in row["scheduler"]["workers"]] for row in group]
            item[field] = median(sum(v) for v in values) if count and all(None not in v for v in values) else None
        results.append(item)
    return results


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--previous", type=Path, help="optional second named-worker build")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--workers", nargs="+", type=int, default=[1, 2, 4, 6, 8, 12])
    parser.add_argument("--placements", choices=worker_stats.PLACEMENTS, nargs="+", default=["free", "spread"])
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--concurrency", type=int, default=256)
    parser.add_argument("--reuse-port", choices=["0", "1", "auto"], default="1")
    parser.add_argument("--sample-interval", type=int, default=0, help="enable per-worker admission counters")
    parser.add_argument("--skip-direct", action="store_true")
    parser.add_argument("--fresh-network", action="store_true", help="use a new Linux loopback namespace per attempt")
    parser.add_argument("--allow-shared", action="store_true", help="permit gateway CPUs shared with test drivers")
    parser.add_argument("--gateway-cpus", nargs="+", type=int)
    parser.add_argument("--backend-cpus", nargs=2, type=int)
    parser.add_argument("--load-cpus", nargs="+", type=int, help="two or four distinct ApacheBench CPUs")
    parser.add_argument("--load-processes", type=int, choices=(2, 4),
                        help="default one per load CPU, use 4 with two CPUs to isolate process count")
    args = parser.parse_args()
    if args.rounds < 1 or not 0 <= args.sample_interval <= 1_000_000:
        parser.error("invalid round count or sampling interval")
    cpu_count = len(args.load_cpus) if args.load_cpus else 2
    if cpu_count not in (2, 4):
        parser.error("provide two or four load CPUs")
    args.load_processes = args.load_processes or cpu_count
    if args.load_processes < cpu_count:
        parser.error("provide at least one process per load CPU")
    if not args.load_processes <= args.concurrency <= 4096 or args.concurrency % args.load_processes:
        parser.error("concurrency must be divisible by the load process count and at most 4096")
    if any(n < 1 or n > 128 for n in args.workers):
        parser.error("workers must be in 1..128")
    allowed = sorted(os.sched_getaffinity(0))
    # 显式指定四路发压时，从剩余CPU分配两个后端，避免悄悄与发压进程共用。
    args.load_cpus = args.load_cpus or [cpu for cpu in allowed if cpu not in (args.backend_cpus or [])][-2:]
    args.backend_cpus = args.backend_cpus or [cpu for cpu in allowed if cpu not in args.load_cpus][-2:]
    test = args.backend_cpus + args.load_cpus
    args.gateway_cpus = args.gateway_cpus or [cpu for cpu in allowed if cpu not in test]
    if len(set(test)) != cpu_count + 2 or not args.gateway_cpus or not set(args.gateway_cpus + test) <= set(allowed):
        parser.error("use distinct backend and load CPUs and provide available gateway CPUs")
    if not args.allow_shared and set(test).intersection(args.gateway_cpus):
        parser.error("overlapping CPU assignments require --allow-shared")
    for items in (args.workers, args.placements, args.gateway_cpus):
        if len(items) != len(set(items)):
            parser.error("duplicate workers, placements or CPU identifiers")
    # 只允许显式指定的四路进程共用两个发压CPU。拓扑、进程到CPU的映射分别留档。
    args.driver_cpus = args.load_cpus * (args.load_processes // cpu_count)
    return args


def main():
    args = arguments()
    versions = {"current": args.binary.resolve(strict=True)}
    if args.previous:
        versions["previous"] = args.previous.resolve(strict=True)
    args.output = args.output.resolve()
    args.output.mkdir(parents=True)
    layout = worker_stats.topology(args.gateway_cpus)
    environment = dict(parameters=vars(args), kernel=os.uname().release, argv=sys.argv,
                       clock_ticks=os.sysconf("SC_CLK_TCK"),
                       topology=worker_stats.topology(os.sched_getaffinity(0)),
                       binaries={key: binary_info(path, None) for key, path in versions.items()})
    (args.output / "environment.json").write_text(json.dumps(environment, default=str, indent=2) + "\n")
    # 测试主进程与常规容量对照相同，限制在发压端，子进程由taskset单独分配。
    os.sched_setaffinity(0, args.load_cpus)
    cases = schedule(args.workers, args.placements, list(versions), args.rounds, not args.skip_direct)
    rows = []
    with (args.output / "runs.jsonl").open("x", buffering=1) as raw, \
            (args.output / "clock-adjustments.jsonl").open("x", buffering=1) as invalid:
        for turn, count, placement, variant in cases:
            folder = args.output / f"{turn}-{count}-{placement}-{variant}"
            settings = dict(workers=count, reuse_port=args.reuse_port, limit=4096,
                            options={"latency_sample_interval": args.sample_interval})
            case = argparse.Namespace(**versions, current_settings=settings, previous_settings=settings, warmup=False,
                                      gateway_cpus=args.gateway_cpus, backend_cpus=args.backend_cpus, load_cpus=args.driver_cpus)
            plan = dict(count=count, placement=placement, sample=args.sample_interval)
            if args.fresh_network:
                runner = partial(fresh_case, schedule=plan)
            else:
                runner = partial(run_case, observer=partial(scheduler, layout=layout, **plan))
            row = clock_checked_case(case, "short", args.concurrency, variant, folder, args.output, invalid,
                                     runner=runner)
            row.update(round=turn, workers=count, placement=placement)
            # 发压进程还花时间启动和写出结果。以包含这些操作的观测窗口归一化，
            # 不要除以只覆盖请求的短区间，避免将初始化和写文件的CPU开销全部计入请求。
            measured = row["scheduler"]
            window = measured["observation_ns"]
            row["load_cores"] = measured["load_cpu_seconds"] * 1e9 / window
            row["backend_cores"] = sum(b["cpu_ns"] for b in measured["backends"]) / window
            check_result(row, args.output / row["directory"], count, args.sample_interval, args.reuse_port)
            raw.write(json.dumps(row) + "\n")
            rows.append(row)
            print(row["directory"], round(row["successful_rps"]), row["p99_ms"], row["failures"], flush=True)
    (args.output / "summary.json").write_text(json.dumps(summary(rows), indent=2) + "\n")
    if any(row["failures"] for row in rows):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
