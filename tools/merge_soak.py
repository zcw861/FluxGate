#!/usr/bin/env python3
"""离线汇总同一轮长稳测试的客户端数据。每个发压端提供一个events.jsonl。"""

import argparse
from collections import Counter
import json
import math
from pathlib import Path


def summarize(histogram):
    """按请求数定位第99百分位，桶名是向上取整后的毫秒上界。"""
    count = sum(histogram.values())
    if not count:
        return {"requests": 0, "p99_ms_upper_bound": None}
    rank = count - count // 100  # 精确等于向上取整的count * 0.99。
    for ms, samples in sorted(histogram.items()):
        rank -= samples
        if rank <= 0:
            return {"requests": count, "p99_ms_upper_bound": ms}


def unique_fields(pairs):
    # JSON默认保留最后一次出现的值，重复的延迟桶会让累计样本悄悄丢失。
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"重复字段 {key}")
        result[key] = value
    return result


def completed(path):
    result = None
    with path.open(encoding="utf-8") as events:
        for number, line in enumerate(events, 1):
            if not line.strip():
                continue
            record = json.loads(line, object_pairs_hook=unique_fields)
            if not isinstance(record, dict) or not isinstance(record.get("event"), str):
                raise ValueError(f"第{number}行缺少事件类型")
            if result is not None or record["event"] == "failed":
                raise ValueError(f"第{number}行出现失败事件或完成后仍有记录")
            if record["event"] == "completed":
                result = record
    if result is None:
        raise ValueError("缺少completed事件")
    return result


def checked_histogram(record, kind):
    raw = record.get(f"{kind}_histogram_ms")
    summary = record.get(kind)
    if not isinstance(raw, dict) or not isinstance(summary, dict):
        raise ValueError(f"缺少{kind}延迟分布或摘要")
    histogram = {}
    for key, count in raw.items():
        if not key.isascii() or not key.isdecimal() or str(int(key)) != key:
            raise ValueError(f"{kind}延迟桶须为非负整数毫秒")
        if type(count) is not int or count < 0:
            raise ValueError(f"{kind}样本数须为非负整数")
        if count:
            histogram[int(key)] = count
    for field, expected in summarize(histogram).items():
        if field not in summary or type(summary[field]) is not type(expected) or summary[field] != expected:
            raise ValueError(f"{kind}.{field}与延迟分布不符")
    return histogram


def merge(paths):
    window = None
    connections = 0
    seen = set()
    totals = {"long": Counter(), "short": Counter()}
    for path in paths:
        try:
            record = completed(Path(path))
            run_id, shard, shards = record.get("run_id"), record.get("shard"), record.get("shards")
            start, end = record.get("window_start_unix"), record.get("window_end_unix")
            if not isinstance(run_id, str) or not run_id.strip():
                raise ValueError("缺少run_id")
            if type(shard) is not int or type(shards) is not int or not 0 <= shard < shards:
                raise ValueError("发压端编号须从0开始且小于总数")
            if not all(type(t) in (int, float) and math.isfinite(t) for t in (start, end)) or end <= start:
                raise ValueError("计划起止时间无效")
            # 计划窗口完全相同才允许合并，无法从整轮分布还原两个窗口的交集。
            # 轮次名误复用时，同一窗口也不能把两个不同网关的容量叠加。
            identity = (run_id, shards, start, end, record.get("host"), record.get("port"))
            if window is not None and window != identity:
                raise ValueError("轮次、发压端总数、计划窗口或目标网关不一致")
            window = identity
            if shard in seen:
                raise ValueError(f"重复的发压端编号 {shard}")
            seen.add(shard)
            if type(record.get("connections")) is not int or record["connections"] < 1:
                raise ValueError("连接数须为正整数")
            if (record.get("short_target_met", True) is not True
                    or record.get("short_deficit", 0) != 0):
                raise ValueError("发压端未发足计划请求数")
            connections += record["connections"]
            for kind, counts in totals.items():
                histogram = checked_histogram(record, kind)
                if kind == "long" and "heartbeat_interval" in record:
                    interval = record["heartbeat_interval"]
                    if type(interval) is not int or interval <= 0:
                        raise ValueError("心跳间隔须为正整数秒")
                    expected = math.ceil((end - start) * record["connections"] / interval)
                    if sum(histogram.values()) != expected:
                        raise ValueError("心跳完成数与计划不匹配")
                if kind == "short" and "target_short_requests" in record:
                    if record["target_short_requests"] != sum(histogram.values()):
                        raise ValueError("短连接完成数与计划不匹配")
                counts.update(histogram)
        except (ValueError, OverflowError) as error:
            raise ValueError(f"{path} - {error}") from error

    if window is None:
        raise ValueError("没有输入文件")
    run_id, shards, start, end, host, port = window
    if len(seen) != shards:
        raise ValueError("发压端报告不完整")
    result = {"scope": "clients", "host": host, "port": port, "run_id": run_id, "shards": shards, "connections": connections,
              "window_start_unix": start, "window_end_unix": end, "window_kind": "scheduled"}
    for kind, counts in totals.items():
        result[kind] = summarize(counts)
        result[f"{kind}_histogram_ms"] = dict(sorted(counts.items()))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, epilog=(
        "各端须使用相同轮次和计划时间窗口，编号从0开始。按毫秒桶累加请求再计算P99，"
        "即覆盖至少99%请求的耗时上界。结果仅代表客户端，网关资源数据需另行核对。"))
    parser.add_argument("events", nargs="+", type=Path, help="各发压端完整的events.jsonl文件")
    parser.add_argument("--output", type=Path, required=True, help="汇总JSON文件，须为新文件")
    args = parser.parse_args()
    try:
        result = merge(args.events)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(result, output, ensure_ascii=False, indent=2)
            output.write("\n")
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
