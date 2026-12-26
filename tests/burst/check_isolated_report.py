"""在毫秒桶的P99临界点验证隔离突发汇总，不创建真实的10万条连接。"""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import isolated_burst_report as burst


class IsolatedReportTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def fixture(self, name, over=0, cpp=True):
        directory = self.root / name
        directory.mkdir()
        params = dict(burst.PROFILE, cpp_upstream="peer" if cpp else None, collect_after_warmup=False,
                      trace_gateway=False, trace_short=False, gateway_cpus="0-5", load_cpus="6-9", backend_cpus="10-11")
        env = dict(parameters=params, binary_sha256="a" * 64, kernel="test", checked=dict(workers=4, reuse_port=1))
        if cpp:
            env["upstream_sha256"] = "b" * 64
        final = dict(accepted=103840, closed_end_of_stream=103840, connections_in_use=0, active=0, connecting=0,
                     rejected=0, connect_failures=0, accept_resource_exhaustion=0)
        summary = dict(connections=100000, heartbeat_sessions=99992, shards=8, run_id=name, final=final,
                       window_start_monotonic=1, window_end_monotonic=16, released=dict(fd_count=19))
        for key, count in (("long", 99992), ("large", 60), ("slow", 60)):
            summary[key] = dict(requests=count, p99_ms_upper_bound=1)
            summary[key + "_histogram_ms"] = {"1": count}
            if key != "long":
                summary[key].update(sessions=4, bytes=15728640)
        # 3840个样本中第3802个才是P99。允许38条超过80毫秒，第39条会使这一轮超线。
        summary["short"] = dict(requests=3840, p99_ms_upper_bound=80 if over <= 38 else 81)
        summary["short_histogram_ms"] = {"80": 3840 - over, "81": over}
        after = {"fluxgate_" + k: 0 for k in (
            "connections_in_use", "pending_connections", 'sessions{state="connecting"}',
            'sessions{state="forwarding"}', "buffer_bytes", "session_cached", "buffer_resize_denied_total",
            "accept_resource_exhaustion_total", "admission_backoff", "upstream_connect_failures_total")}
        after.update({f'fluxgate_backend_active_connections{{backend="node-{i}"}}': 0 for i in range(1, 13)})
        after["fluxgate_connections_accepted_total"] = 103840
        for file, value in (("environment", env), ("summary", summary), ("baseline", {"fd_count": 19}), ("after", after)):
            (directory / (file + ".json")).write_text(json.dumps(value), encoding="utf-8")
        (directory / "gateway.conf").write_text("test", encoding="utf-8")
        return directory

    def test_backend_identity_and_boundary(self):
        # 目录名与实际后端相反，确保识别只依据实验元数据。
        result = burst.report([self.fixture("python", 38), self.fixture("cpp", 39, cpp=False)])
        self.assertTrue(result["qualified"])
        self.assertEqual(result["cpp"]["rounds_over_limit"], 0)
        self.assertEqual(result["cpp"]["short_over_limit"], 38)
        self.assertEqual(result["python"]["rounds_over_limit"], 1)

    def test_one_slow_cpp_run_cannot_be_hidden(self):
        result = burst.report([self.fixture("a"), self.fixture("b"), self.fixture("c", 39)])
        self.assertFalse(result["qualified"])
        self.assertEqual(result["cpp"]["short_requests"], 11520)
        self.assertEqual(result["cpp"]["rounds_over_limit"], 1)

    def test_python_only_has_no_verdict(self):
        directory = self.fixture("only", cpp=False)
        result = subprocess.run([sys.executable, "-B", burst.__file__, "--require-qualified", directory],
                                stdout=subprocess.PIPE, check=False)
        self.assertEqual(result.returncode, 1)
        self.assertIsNone(json.loads(result.stdout)["qualified"])

    def test_mismatched_or_incomplete_evidence(self):
        first = self.fixture("first")
        with self.assertRaises(ValueError):
            burst.report([first, first])
        for n, (file, keys, value) in enumerate([
            ("environment", ("binary_sha256",), "c" * 64),
            ("environment", ("upstream_sha256",), "d" * 64),
            ("environment", ("parameters", "trace_short"), True),
            ("environment", ("parameters", "collect_after_warmup"), True),
            ("environment", ("parameters", "burst"), 0),
            ("environment", ("parameters", "load_cpus"), "1-2"),
            ("summary", ("short", "p99_ms_upper_bound"), 79),
            ("summary", ("large", "bytes"), 1),
            ("summary", ("final", "rejected"), 1),
            ("summary", ("released", "fd_count"), 30),
            ("after", ("fluxgate_buffer_bytes",), 4096),
        ]):
            with self.subTest(field=keys):
                second = self.fixture(str(n))
                path = second / (file + ".json")
                data = burst.load_json(path)
                target = data
                for key in keys[:-1]:
                    target = target[key]
                target[keys[-1]] = value
                path.write_text(json.dumps(data), encoding="utf-8")
                with self.assertRaises(ValueError):
                    burst.report([first, second])


if __name__ == "__main__":
    unittest.main()
