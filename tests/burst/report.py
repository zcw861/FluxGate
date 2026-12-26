"""验证每一条请求，区分批次发起延误、新建到关闭以及已有连接往返。"""

from collections import Counter
import csv
import json
from statistics import median

from gateway import GatewayTimeline, clock_offset, peer_stages
from traffic import WIDTH, PERIOD_NS, require


def read(path):
    return json.loads(path.read_text())


def p99_ms(values):
    ordered = sorted(values)
    require(ordered, "no timing samples")
    return ordered[-1 - len(ordered) // 100] / 1e6


def intervals(directory, start, count):
    clients = sorted(read(directory / "load0.json") + read(directory / "load1.json"))
    with (directory / "peer.csv").open(newline="") as source:
        peers = [list(map(int, row)) for row in csv.reader(source)]
    require(len(clients) == len(peers) == count, "incomplete burst")
    gateway = peer_offset = None
    if (directory / "clocks.json").exists():
        clocks = read(directory / "clocks.json")
        offset = clock_offset(clocks["before"], clocks["after"])
        # 早期计时目录只含网关记录，没有两个独立开关。
        if clocks.get("trace_gateway", True):
            gateway = GatewayTimeline(directory, clocks["port"], offset)
        if clocks.get("trace_peer", False):
            peer_offset = offset
        require(gateway or peer_offset is not None, "missing clock source")
    for i, (client, peer) in enumerate(zip(clients, peers)):
        seq, port, begin, sent, received, done = client
        require(len(peer) == (7 if peer_offset is not None else 6), "unexpected peer timestamp columns")
        key, upstream, opened, data, eof, reply = peer[:6]
        planned = start + (i // WIDTH) * PERIOD_NS
        require(i == seq == key and port and upstream, f"wrong endpoints for request {i}")
        require(planned <= begin <= sent <= data <= eof <= reply <= received <= done and
                begin <= opened <= data, f"invalid event order for request {i}")
        spans = gateway.measure(client, peer[:6]) if gateway else {}
        if peer_offset is not None:
            spans.update(peer_stages(sent, opened, data, peer[6], peer_offset, spans.get("forward_to_peer")))
        yield dict(**spans, batch=i // WIDTH + 1, lateness=begin - planned, new=done - begin, planned=done - planned,
                   begin_to_send=sent - begin, send_to_peer_read=data - sent, read_to_eof=eof - data,
                   eof_to_reply=reply - eof, reply_to_client=received - reply, client_to_eof=done - received)


def analyze(directory, start, count):
    rows = list(intervals(directory, start, count))
    end = start + max((row["batch"] - 1) * PERIOD_NS + row["planned"] for row in rows)
    probes = read(directory / "echo.json")
    require(all(stamp >= start and duration > 0 for stamp, duration in probes), "invalid echo timing")
    rtt = [duration for stamp, duration in probes if stamp < end]
    busy = directory / "busy.json"
    payload = read(busy) if busy.exists() else 0
    require(not busy.exists() or payload > 0, "busy connections did not transfer data")

    # 对覆盖P99位置的最慢1%逐条找出最长的一段。同一条请求的各段可以相加，独立分位数不能。
    fields = ("begin_to_send", "send_to_peer_read", "read_to_eof", "eof_to_reply", "reply_to_client", "client_to_eof")
    slow = sorted(rows, key=lambda r: -r["new"])[:len(rows) // 100 + 1]
    stages = Counter(max(fields, key=row.get) for row in slow)
    timed = [key for key in rows[0] if key != "batch"]
    batches = []
    for offset in range(0, count, WIDTH):
        batch = rows[offset:offset + WIDTH]
        batches.append({key: p99_ms(row[key] for row in batch) for key in ("new", "planned", "lateness")})
    return dict(requests=count, echo_samples=len(rtt), verified_bytes_each_way=count * 8 + len(probes) + payload,
                p99_ms={**{key: p99_ms(row[key] for row in rows) for key in timed},
                        "echo": p99_ms(rtt)}, batch_p99_ms=batches,
                tail=dict(count=len(slow), batches=Counter(row["batch"] for row in slow),
                          longest_stage=stages, median_ms={k: median(r[k] for r in slow) / 1e6 for k in timed}))


def summarize(runs):
    return {case: {field: {"median": median(r["p99_ms"][field] for r in runs if r["case"] == case),
                            "worst": max(r["p99_ms"][field] for r in runs if r["case"] == case)}
                   for field in ("new", "planned", "lateness", "echo")}
            for case in sorted({r["case"] for r in runs})}
