#!/usr/bin/env python3
"""离线核对10万连接集中突发实验。C++后端评估网关，Python自然回收只作对照。"""

import argparse
import json
from pathlib import Path
import re

from merge_soak import PAYLOAD_BYTES, checked_histogram, planned_window, unique_fields
from soak_metrics import check_totals, reclaimed, sessions


LIMIT_MS = 80
# 固定负载来自isolated_capacity.py。每个客户端分片留出一条大包或限速连接。
SHARDS = 8
PROFILE = {"connections": 100_000, "backends": 12, "duration": 15, "setup_window": 24, "burst": 256, "sample": 0}
EXPECTED = {"long": PROFILE["connections"] - SHARDS, "short": PROFILE["duration"] * PROFILE["burst"],
            "large": 4 * PROFILE["duration"], "slow": 4 * PROFILE["duration"]}


def load_json(path):
    with path.open(encoding="utf-8") as stream:
        record = json.load(stream, object_pairs_hook=unique_fields)
    if not isinstance(record, dict):
        raise ValueError(f"{path.name}须为JSON对象")
    return record


def digest(value):
    if not isinstance(value, str) or not re.fullmatch("[a-f0-9]{64}", value):
        raise ValueError("测试程序文件摘要缺失或无效")
    return value


def read_round(directory):
    env = load_json(directory / "environment.json")
    summary = load_json(directory / "summary.json")
    params = env["parameters"]
    if any(params[k] != v for k, v in PROFILE.items()) or env["checked"] != {"workers": 4, "reuse_port": 1}:
        raise ValueError("需要10万连接、4个工作线程多监听、每秒256条的正式突发组")
    if any(params[k] is not False for k in ("trace_gateway", "trace_short", "collect_after_warmup")):
        raise ValueError("计时诊断和提前回收的轮次须单独分析")

    # 根据启动记录和文件摘要识别后端，不能依赖用户为目录取的名字。
    upstream = None
    if isinstance(params["cpp_upstream"], str) and params["cpp_upstream"].strip():
        upstream = digest(env["upstream_sha256"])
    elif params["cpp_upstream"] is not None or "upstream_sha256" in env:
        raise ValueError("后端类型与摘要不一致")
    gateway = digest(env["binary_sha256"])
    cpus = tuple(params[k] for k in ("gateway_cpus", "load_cpus", "backend_cpus"))
    settings = (gateway, env["kernel"], cpus, (directory / "gateway.conf").read_text(encoding="utf-8"))

    kind, start, end = planned_window(summary)
    if (kind != "monotonic" or abs(end - start - PROFILE["duration"]) > 1e-6
            or summary["connections"] != PROFILE["connections"] or summary["shards"] != SHARDS
            or summary["heartbeat_sessions"] != EXPECTED["long"]):
        raise ValueError("计划窗口或各类连接数不匹配")
    run_id = summary["run_id"]
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("缺少轮次编号")

    # 复算原始桶与P99，不能把多轮延迟合并后掩盖某一轮超线。
    p99 = {}
    over = 0
    for name, requests in EXPECTED.items():
        histogram = checked_histogram(summary, name)
        if sum(histogram.values()) != requests:
            raise ValueError(f"{name}请求未全部完成")
        if name in ("large", "slow") and (summary[name]["sessions"] != 4 or
                                         summary[name]["bytes"] != requests * PAYLOAD_BYTES):
            raise ValueError(f"{name}会话数或字节数不匹配")
        p99[name] = summary[name]["p99_ms_upper_bound"]
        if name == "short":
            over = sum(n for ms, n in histogram.items() if ms > LIMIT_MS)
    accepted = PROFILE["connections"] + EXPECTED["short"]
    if not isinstance(summary["final"], dict) or not isinstance(summary["released"], dict):
        raise ValueError("缺少完整的最终计数或回收记录")
    check_totals(summary["final"], accepted)
    # 用同轮降载前后的文件描述符和网关计数复核回收，不以进程常驻内存是否回落作判断。
    baseline = load_json(directory / "baseline.json")
    after = load_json(directory / "after.json")
    state = sessions(after)
    if (after["fluxgate_connections_accepted_total"] != accepted or len(state["backend_active"]) != PROFILE["backends"]
            or any(state[k] for k in ("accept_exhaustion", "connect_failures", "rejected"))
            or state["resize_denied"] or not reclaimed({**summary["released"], **state}, baseline["fd_count"])):
        raise ValueError("连接、后端额度、缓冲或文件描述符未完整回收")
    return settings, upstream, {"run_id": run_id, "p99_ms": p99, "short_over_limit": over,
                                "within_limit": p99["short"] <= LIMIT_MS}


def report(directories):
    settings = upstream = None
    seen = set()
    groups = {"cpp": [], "python": []}
    for directory in directories:
        try:
            current, peer, row = read_round(directory)
            if row["run_id"] in seen:
                raise ValueError("轮次编号重复")
            if settings is not None and settings != current:
                raise ValueError("网关、内核、处理器分配或配置不一致")
            if peer and upstream and peer != upstream:
                raise ValueError("C++测试后端版本不一致")
        except (OSError, AssertionError, KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"{directory} 中的结果无效，{exc}") from exc
        seen.add(row["run_id"])
        settings = current
        upstream = peer or upstream
        groups["cpp" if peer else "python"].append(row)
    if not seen:
        raise ValueError("没有可用于汇总的轮次")
    result = {"binary_sha256": settings[0], "upstream_sha256": upstream, "limit_ms": LIMIT_MS,
              "qualified": all(row["within_limit"] for row in groups["cpp"]) if groups["cpp"] else None}
    for name, rows in groups.items():
        result[name] = {"rounds": rows, "rounds_over_limit": sum(not row["within_limit"] for row in rows),
                        "short_requests": len(rows) * EXPECTED["short"],
                        "short_over_limit": sum(row["short_over_limit"] for row in rows)}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directories", type=Path, nargs="+", help="每个参数对应一次完整的隔离突发输出目录")
    parser.add_argument("--require-qualified", action="store_true", help="缺少C++组或任一C++轮次超线时返回1")
    args = parser.parse_args()
    try:
        result = report(args.directories)
    except ValueError as exc:
        parser.error(str(exc))
    print(json.dumps(result, indent=2, ensure_ascii=False))
    if args.require_qualified and not result["qualified"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
