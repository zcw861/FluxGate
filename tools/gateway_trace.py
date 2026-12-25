"""关联隔离环境中的网关、客户端和后端时间线。仅适用于主动发出小请求的测试夹具。"""

import csv
import json

from soak_trace import distribution


def endpoints(directory):
    rows = {}
    for path in directory.glob("gateway-*.csv"):
        with path.open(encoding="ascii", newline="") as source:
            for row in csv.reader(source):
                endpoint, port, opened, read, sent = map(int, row)
                rows.setdefault((endpoint, port), []).append((opened, read, sent))
    return rows


def lookup(rows, endpoint, port, start, end):
    # 连接关闭后端口可以重用，必须同时核对起止时间，不能仅以端口为键覆盖。
    matches = [(opened, read, sent) for opened, read, sent in rows.get((endpoint, port), ())
               if start <= opened <= end]
    if len(matches) != 1:
        raise ValueError(f"expected one gateway record for {endpoint}/{port}, got {len(matches)}")
    return matches[0]


def match(rows, shard, seq, backend_port, client_port, proxy_port, times):
    begin, sent, received, reply, end = times
    accepted, first_read, returned = lookup(rows, shard + 1, client_port, begin, end)
    dialed, upstream_read, forwarded = lookup(rows, backend_port, proxy_port, begin, end)
    if not (begin <= accepted <= dialed <= first_read and
            sent <= first_read <= forwarded <= received <= reply <= upstream_read <= returned <= end):
        raise ValueError(f"incomplete or out-of-order gateway trace for {shard}/{seq}")
    return {
        # 客户端可能在accept返回前就写入。建连到接入与首读前等待单独报告。
        "begin_to_accept": accepted - begin,
        "client_write_to_gateway_read": first_read - sent,
        "gateway_read_to_forward": forwarded - first_read,
        "forward_to_backend_read": received - forwarded,
        "backend_prepare": reply - received,
        "backend_write_to_gateway_read": upstream_read - reply,
        "gateway_read_to_return": returned - upstream_read,
        "return_to_client_done": end - returned,
    }


def report(directory, shards, nodes, expected):
    rows = endpoints(directory)
    backends, pauses = {}, {}
    for i in range(nodes):
        data = json.loads((directory / f"backend-{i}.json").read_text())
        pauses[29001 + i] = data["gc_ns"]
        for shard, seq, received, reply in data["requests"]:
            key = f"/short/{shard}/{seq}"
            if key in backends:
                raise ValueError(f"duplicate gateway trace for {key}")
            backends[key] = 29001 + i, data["ports"][key], received, reply
    samples = {}
    slow = {"over_80ms": 0, "forward_to_backend_over_half": 0, "forward_to_backend_overlaps_gc": 0}
    for shard in range(shards):
        data = json.loads((directory / str(shard) / "trace.json").read_text())
        for seq, _, begin, sent, end in data["requests"]:
            key = f"/short/{shard}/{seq}"
            port, proxy_port, received, reply = backends.pop(key)
            spans = match(rows, shard, seq, port, data["ports"][key], proxy_port,
                          (begin, sent, received, reply, end))
            samples[key] = spans
            if end - begin > 80_000_000:
                # 按同一条请求检查占比与回收重叠，不能用两组独立的P99估算。
                delay = spans["forward_to_backend_read"]
                slow["over_80ms"] += 1
                slow["forward_to_backend_over_half"] += 2 * delay > end - begin
                slow["forward_to_backend_overlaps_gc"] += any(
                    start < received and stop > received - delay for start, stop, _, _ in pauses[port])
    if backends or len(samples) != expected:
        raise ValueError("incomplete gateway trace")
    with (directory / "gateway-times-ns.json").open("x") as output:
        json.dump(samples, output)
    stages = {key: distribution([sample[key] for sample in samples.values()])
              for key in next(iter(samples.values()))}
    return {"gateway": stages, "gateway_slow": slow}
