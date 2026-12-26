"""检查两种回环后端的完整跑法和离线核验。"""

import json
from pathlib import Path
import subprocess
import sys
import tempfile

from report import analyze
from traffic import WIDTH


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
    check(sys.argv[1], None)
    check(sys.argv[1], sys.argv[2])
