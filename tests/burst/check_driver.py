"""检查两种回环后端的完整跑法和离线核验。"""

import json
from pathlib import Path
import subprocess
import sys
import tempfile

from report import analyze
from traffic import WIDTH


def check_stamps():
    from gateway import clock_offset, peer_stages, stages

    before = {"offset_ns": 1_000_000, "span_ns": 100}
    offset = clock_offset(before, before)
    client = [0, 38100, 10, 12, 90, 91]
    peer = [0, 49100, 52, 61, 62, 63]
    upstream = [46, 70, 60, 22, 0, 68]
    # 收包时刻分别在接入之前、接入之后和本轮工作循环已经唤醒之后。
    for arrival, expected in ((20, (20, 10, 6)), (43, (0, 7, 6)), (52, (0, 0, 4))):
        inbound = [40, 56, 73, 8, offset + arrival, 50]
        result = stages(client, peer, inbound, upstream, offset)
        parts = tuple(result[k] for k in ("data_before_accept", "ready_to_poll_return", "in_batch_before_read"))
        if parts != expected or sum(parts) != result["kernel_to_read"] or result["batch_before_accept"] != 30:
            raise AssertionError(result)
    for stamp in (0, offset + 11, offset + 57):
        try:
            stages(client, peer, [40, 56, 73, 8, stamp, 50], upstream, offset)
        except AssertionError:
            continue
        raise AssertionError("invalid receive timestamp accepted")
    # 同时测量网关和回显端。收包可早于接入、与接入同时、也可晚于接入。
    for arrival, expected in ((52, (3, 6)), (55, (0, 6)), (60, (0, 1))):
        result = peer_stages(12, 55, 61, offset + arrival, offset, 10)
        parts = result["peer_before_accept"], result["peer_after_accept"]
        pending = result["peer_kernel_to_read"]
        if (parts != expected or sum(parts) != pending or result["send_to_peer_kernel"] + pending != 49
                or result["forward_to_peer_kernel"] + pending != 10):
            raise AssertionError(result)
    for stamp in (0, offset + 11, offset + 50, offset + 62):
        try:
            peer_stages(12, 55, 61, stamp, offset, 10)
        except AssertionError:
            continue
        raise AssertionError("invalid peer receive timestamp accepted")
    for after in (dict(before, offset_ns=1_050_000), dict(before, span_ns=50_000)):
        try:
            clock_offset(before, after)
        except AssertionError:
            continue
        raise AssertionError("unreliable clock calibration accepted")


def check(binary, peer, timed=False, retry_clock=True):
    with tempfile.TemporaryDirectory() as name:
        output = Path(name) / "run"
        cmd = [sys.executable, "-B", Path(__file__).with_name("measure.py"), "--binary", binary,
               "--rounds", "1", "--batches", "3", "--output", output]
        if peer:
            cmd.extend(["--trace-peer" if timed else "--cpp-peer", peer])
        result = subprocess.run(cmd, timeout=25, stderr=subprocess.PIPE, text=True)
        if result.stderr:
            print(result.stderr, end="", file=sys.stderr)
        # 只允许功能回归在明确的校时中断后用新目录重试一次。压测和其他错误均原样失败。
        clock_errors = ("AssertionError: realtime clock changed during the run",
                        "AssertionError: clock calibration interrupted")
        if result.returncode and timed and retry_clock and result.stderr.rstrip().endswith(clock_errors):
            return check(binary, peer, timed=True, retry_clock=False)
        result.check_returncode()
        summary = json.loads((output / "summary.json").read_text())
        if set(summary) != {"burst", "skew"}:
            raise AssertionError(summary)
        directory = output / "1-skew"
        row = json.loads((directory / "result.json").read_text())
        if row["requests"] != WIDTH * 3 or len(row["batch_p99_ms"]) != 3:
            raise AssertionError(row)
        # 离线核验既要能复算原值，也要拒绝被截断或重复编号的数据。
        def replay():
            return analyze(directory, row["start_ns"], row["requests"])
        if replay()["p99_ms"] != row["p99_ms"]:
            raise AssertionError("replay does not match")
        if timed:
            if "peer_kernel_to_read" not in row["p99_ms"] or "kernel_to_read" in row["p99_ms"]:
                raise AssertionError("unexpected clock source")
            table = directory / "peer.csv"
            raw = table.read_text()
            head, rest = raw.split("\n", 1)
            for invalid in (head.rsplit(",", 1)[0], head.rsplit(",", 1)[0] + ",0"):
                table.write_text(invalid + "\n" + rest)
                try:
                    replay()
                except AssertionError:
                    continue
                raise AssertionError("missing peer timestamp accepted")
            table.write_text(raw)
        file = directory / "load0.json"
        clients = json.loads(file.read_text())
        for invalid in (clients[:-1], [clients[1], *clients[1:]]):
            file.write_text(json.dumps(invalid))
            try:
                replay()
            except AssertionError:
                continue
            raise AssertionError("invalid samples accepted")


if __name__ == "__main__":
    check_stamps()
    check(sys.argv[1], None)
    check(sys.argv[1], sys.argv[2])
    check(sys.argv[1], sys.argv[3], timed=True)
