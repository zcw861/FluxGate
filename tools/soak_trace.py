"""同内核隔离实验的短连接时间线。仅测试端采集，不解析网关流量。"""

import gc
import json
from pathlib import Path
import time


class Recorder:
    """每个事件循环独占一份记录。只在退出时写文件，避免把逐请求磁盘等待算进延迟。"""

    def __init__(self, path):
        self.path = Path(path)
        self.requests = []
        self.ports = {}
        self.pauses = []
        self.started = None

    def collect(self, phase, info):
        now = time.monotonic_ns()
        if phase == "start":
            self.started = now, time.process_time_ns()
        elif self.started is not None:
            start, cpu = self.started
            self.started = None
            # 暂停时长含被抢占的时间。同时保留本进程真正消耗的CPU时间。
            if now - start >= 1_000_000 and len(self.pauses) < 10000:
                self.pauses.append((start, now, time.process_time_ns() - cpu, info["generation"]))

    def __enter__(self):
        gc.callbacks.append(self.collect)
        return self

    def __exit__(self, *args):
        gc.callbacks.remove(self.collect)
        with self.path.open("x", encoding="utf-8") as output:
            json.dump({"requests": self.requests, "gc_ns": self.pauses, "ports": self.ports}, output)


def distribution(values):
    samples = sorted(values)
    count = len(samples)
    if not count:
        raise ValueError("no short requests")
    return {"mean_ms": sum(samples) / count / 1e6, "p99_ms": samples[count - count // 100 - 1] / 1e6,
            "max_ms": samples[-1] / 1e6}


def summarize(clients, backends, per_client):
    """按来源编号和序号一一匹配。不能相减两组各自计算的P99。"""
    expected = {(i, seq) for i in range(len(clients)) for seq in range(per_client)}
    received = {}
    for name, backend in backends.items():
        for shard, seq, read, write in backend["requests"]:
            key = shard, seq
            if key in received or key not in expected:
                raise ValueError(f"unexpected backend request {key}")
            received[key] = name, read, write

    spans = {"connect": [], "to_backend": [], "backend": [], "to_client": [], "total": []}
    slow = overlap = 0
    for shard, client in enumerate(clients):
        for seq, name, begin, sent, end in client["requests"]:
            key = shard, seq
            if key not in expected or key not in received or received[key][0] != name:
                raise ValueError(f"unmatched short request {key}")
            expected.remove(key)
            _, read, write = received[key]
            if not begin <= sent <= read <= write <= end:
                raise ValueError(f"inconsistent monotonic clock or event order {key}")
            spans["connect"].append(sent - begin)
            spans["to_backend"].append(read - sent)
            spans["backend"].append(write - read)
            spans["to_client"].append(end - write)
            spans["total"].append(end - begin)
            if end - begin > 80_000_000:
                slow += 1
                # 只统计实际响应这个请求的进程。重叠是时间上的关联，不能推断因果。
                overlap += any(start < write and stop > sent
                               for start, stop, _, _ in backends[name]["gc_ns"])
    if expected:
        raise ValueError(f"missing {len(expected)} client requests")
    return {"requests": len(spans["total"]), "over_80ms": slow, "over_80ms_with_backend_gc": overlap,
            "stages": {k: distribution(v) for k, v in spans.items()}}


def report(directory, shards, nodes, per_client):
    def load(file):
        return json.loads(file.read_text(encoding="utf-8"))

    clients = [load(directory / str(i) / "trace.json") for i in range(shards)]
    backends = {f"node-{i + 1}": load(directory / f"backend-{i}.json") for i in range(nodes)}
    return summarize(clients, backends, per_client)
