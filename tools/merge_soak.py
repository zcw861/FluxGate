#!/usr/bin/env python3
"""离线汇总同一轮长稳测试的客户端数据。每个发压端提供一个events.jsonl。"""

import argparse
from collections import Counter
import json
import math
from pathlib import Path


PAYLOAD_BYTES = 256 * 1024


def heartbeat_count(duration, connections, interval):
    """按整数秒计算左闭右开区间内的心跳数，避免浮点时刻相减多排最后一次。"""
    return (duration * connections + interval - 1) // interval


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


def planned_window(record):
    # 旧版只写Unix窗口。即使两个时钟的数值碰巧相等，也不能混合它们的统计。
    unix = "window_start_unix" in record or "window_end_unix" in record
    mono = "window_start_monotonic" in record or "window_end_monotonic" in record
    kind = "monotonic" if mono else "scheduled"
    if unix == mono or record.get("window_kind", kind) != kind:
        raise ValueError("须指定唯一且一致的计划时钟")
    suffix = "monotonic" if mono else "unix"
    start, end = record.get(f"window_start_{suffix}"), record.get(f"window_end_{suffix}")
    if not all(type(t) in (int, float) and math.isfinite(t) for t in (start, end)) or end <= start:
        raise ValueError("计划起止时间无效")
    return kind, start, end


def payload_counts(record, duration, totals):
    # 旧格式只含心跳与短连接。出现任一混合字段后，必须能还原完整的连接分组。
    fields = ("heartbeat_sessions", "large", "slow", "large_histogram_ms", "slow_histogram_ms")
    if not any(key in record for key in fields):
        return record["connections"], {}
    regular = record.get("heartbeat_sessions")
    if type(regular) is not int or regular < 1 or "heartbeat_interval" not in record:
        raise ValueError("缺少普通心跳连接数或心跳周期")
    sizes = {}
    for kind in ("large", "slow"):
        histogram = checked_histogram(record, kind)
        summary = record[kind]
        size = summary.get("sessions")
        if type(size) is not int or size < 0 or sum(histogram.values()) != size * duration:
            raise ValueError(f"{kind}每秒每连接应完成一次响应")
        if type(summary.get("bytes")) is not int or summary["bytes"] != size * duration * PAYLOAD_BYTES:
            raise ValueError(f"{kind}正文总字节数不匹配")
        sizes[kind] = size
        totals[kind].update(histogram)
    if regular + sum(sizes.values()) != record["connections"]:
        raise ValueError("普通心跳、大响应与慢读连接数相加不等于总连接数")
    return regular, sizes


def merge(paths):
    window = None
    connections = 0
    seen = set()
    totals = {kind: Counter() for kind in ("long", "short", "large", "slow")}
    sizes = Counter()
    for path in paths:
        try:
            record = completed(Path(path))
            run_id, shard, shards = record.get("run_id"), record.get("shard"), record.get("shards")
            clock, start, end = planned_window(record)
            if not isinstance(run_id, str) or not run_id.strip():
                raise ValueError("缺少run_id")
            if type(shard) is not int or type(shards) is not int or not 0 <= shard < shards:
                raise ValueError("发压端编号须从0开始且小于总数")
            # 单调时钟起点可以带小数，两个时间戳相减时只容忍浮点尾差。
            duration = round(end - start)
            if duration < 1 or not math.isclose(duration, end - start, rel_tol=0, abs_tol=1e-8):
                raise ValueError("计划时长须为正整数秒")
            # 计划窗口完全相同才允许合并，无法从整轮分布还原两个窗口的交集。
            # 轮次名误复用时，同一窗口也不能把两个不同网关的容量叠加。
            identity = (run_id, shards, clock, start, end, record.get("host"), record.get("port"))
            if window is not None and window != identity:
                raise ValueError("轮次、发压端总数、时钟、计划窗口或目标网关不一致")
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
            regular, payloads = payload_counts(record, duration, totals)
            sizes.update(payloads)
            sizes["heartbeat"] += regular
            for kind in ("long", "short"):
                histogram = checked_histogram(record, kind)
                if kind == "long" and "heartbeat_interval" in record:
                    interval = record["heartbeat_interval"]
                    if type(interval) is not int or interval <= 0:
                        raise ValueError("心跳间隔须为正整数秒")
                    expected = heartbeat_count(duration, regular, interval)
                    if sum(histogram.values()) != expected:
                        raise ValueError("心跳完成数与计划不匹配")
                if kind == "short" and ("target_short_requests" in record or "short_per_second" in record):
                    target = record.get("target_short_requests")
                    if type(target) is not int or target != sum(histogram.values()):
                        raise ValueError("短连接完成数与计划不匹配")
                    rate = record.get("short_per_second")
                    if "short_per_second" in record and (type(rate) is not int or rate * duration != target):
                        raise ValueError("短连接速率与计划不匹配")
                totals[kind].update(histogram)
        except (ValueError, OverflowError) as error:
            raise ValueError(f"{path} - {error}") from error

    if window is None:
        raise ValueError("没有输入文件")
    run_id, shards, clock, start, end, host, port = window
    if len(seen) != shards:
        raise ValueError("发压端报告不完整")
    suffix = "monotonic" if clock == "monotonic" else "unix"
    result = {"scope": "clients", "host": host, "port": port, "run_id": run_id, "shards": shards,
              "connections": connections, "heartbeat_sessions": sizes["heartbeat"], "window_kind": clock,
              f"window_start_{suffix}": start, f"window_end_{suffix}": end}
    for kind, counts in totals.items():
        result[kind] = summarize(counts)
        if kind in ("large", "slow"):
            result[kind].update(sessions=sizes[kind], bytes=sum(counts.values()) * PAYLOAD_BYTES)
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
