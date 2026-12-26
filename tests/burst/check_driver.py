"""检查两种回环后端的完整跑法和离线核验。"""

import json
from pathlib import Path
import subprocess
import sys
import tempfile

from report import analyze
from traffic import WIDTH


def check_stamps():
    from gateway import clock_offset, stages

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
    for after in (dict(before, offset_ns=1_050_000), dict(before, span_ns=50_000)):
        try:
            clock_offset(before, after)
        except AssertionError:
            continue
        raise AssertionError("unreliable clock calibration accepted")


def check(binary, peer):
    with tempfile.TemporaryDirectory() as name:
        output = Path(name) / "run"
        cmd = [sys.executable, "-B", Path(__file__).with_name("measure.py"), "--binary", binary,
               "--rounds", "1", "--batches", "3", "--output", output]
        if peer:
            cmd.extend(["--cpp-peer", peer])
        subprocess.run(cmd, check=True, timeout=25)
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
