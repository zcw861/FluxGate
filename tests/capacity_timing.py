"""验证ApacheBench计时异常整轮重跑，不依赖外部发压程序。"""

from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import capacity
import tcp_stats
import isolated_loopback


class CapacityTiming(unittest.TestCase):
    def read(self, values, seconds=0.564):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "latency-0.tsv"
            path.write_text("ttime\n" + "\n".join(map(str, values)) + "\n", encoding="utf-8")
            return list(capacity.read_ab_latencies(path, seconds, 1.76))

    def test_valid_tail_and_rounding(self):
        # 即使超过业务验收门限，只要时长合理就必须保留。
        self.assertEqual(self.read([0, 80, 500, 565]), [0, 80, 500, 565])

    def test_clock_jump_inside_run(self):
        for value in (-1, 6571, "nan", "inf"):
            with self.subTest(value=value), self.assertRaises(capacity.ClockAdjustment):
                self.read([1, value, 2])
        for seconds in (0, -1, float("nan"), float("inf")):
            with self.subTest(seconds=seconds), self.assertRaises(capacity.ClockAdjustment):
                self.read([0], seconds)

    def test_duration_uses_process_wall_upper_bound(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "latency-0.tsv").write_text("ttime\n4\n", encoding="utf-8")

            def run(duration, count=1):
                (root / "ab-0.log").write_text(
                    f"Time taken for tests: {duration} seconds\nComplete requests: {count}\nFailed requests: 0\n",
                    encoding="utf-8")
                return capacity.read_ab_run(root, 0, 1, 0.01, wall_seconds=0.7)

            for duration in ("-3.304", "0.000", "4.001"):
                with self.subTest(duration=duration), self.assertRaises(capacity.ClockAdjustment):
                    run(duration)
            self.assertEqual(run("0.701"), (0.701, 0, [4.0]))
            for invalid in (("missing", 1), ("0.30", -1)):
                with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                    run(*invalid)

    def test_counts_agree_with_tsv(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            points = root / "latency-0.tsv"
            points.write_text("ttime\n2\n4\n", encoding="utf-8")

            def read(completed, failed=0, status=0):
                (root / "ab-0.log").write_text(
                    f"Time taken for tests: 0.6\nComplete requests: {completed}\n"
                    f"Failed requests: {failed}\nNon-2xx responses: {status}\n", encoding="utf-8")
                return capacity.read_ab_run(root, 0, 3, 0.1)

            self.assertEqual(read(2), (0.6, 1, [2.0, 4.0]))
            self.assertEqual(read(2, 1)[1], 2)
            for counts in ((3,), (1,), (4,), (2, 3), (2, 0, 3)):
                with self.subTest(counts=counts), self.assertRaises(ValueError):
                    read(*counts)

    def test_report_keeps_worst_round_and_separates_goals(self):
        def row(variant, rps, latency):
            return dict(profile="short", concurrency=256, variant=variant, successful_rps=rps,
                        p99_ms=latency, failure_ratio=0, failures=0, upstream_request_mib_s=1,
                        upstream_response_mib_s=1, proxy_cpu_seconds=1, proxy_cpu_us_per_success=1,
                        proxy_peak_rss_kib=1, proxy_peak_fds=1, backends_cpu_seconds=1,
                        directory=variant, round=1)

        rows = [row("previous", 100, 30), row("current", 110, 20), row("current", 110, 31)]
        result = capacity.summarize(rows)
        self.assertTrue(result["qualified"])
        self.assertEqual(result["cold_start_goal_met"], {"previous": True, "current": False})
        self.assertAlmostEqual(result["comparisons"][0]["throughput_change_pct"], 10)
        self.assertEqual(result["comparisons"][0]["p99_change_ms"], -4.5)
        self.assertFalse(capacity.summarize(rows, warmup=True)["cold_start_goal_met"])
        rows.append(row("current", 110, 81))
        failed = capacity.summarize(rows)
        self.assertFalse(failed["qualified"])
        self.assertTrue(failed["comparisons"][0]["lost_qualification"])
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "REPORT.md"
            capacity.write_report(report, rows, failed)
            self.assertIn("+10.00%", report.read_text(encoding="utf-8"))

    def test_failure_exit_preserves_report(self):
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory) / "report"
            argv = ["capacity.py", "--variants", "direct", "--profiles", "short",
                    "--rounds", "1", "--output", str(out), "--require-qualified"]
            row = dict(profile="short", concurrency=256, variant="direct", directory="slow",
                       successful_rps=10, p99_ms=81, failure_ratio=0, failures=0,
                       proxy_cpu_seconds=0, proxy_cpu_us_per_success=0, proxy_peak_rss_kib=0,
                       proxy_peak_fds=0, backends_cpu_seconds=0, upstream_request_mib_s=1,
                       upstream_response_mib_s=1)
            with (patch.object(sys, "argv", argv), patch.object(capacity.os, "uname", create=True) as uname,
                  patch.object(capacity.os, "sched_getaffinity", return_value=set(range(12)), create=True),
                  patch.object(capacity.os, "sched_setaffinity", create=True),
                  patch.object(capacity.subprocess, "getoutput", return_value="test"),
                  patch.object(capacity, "clock_checked_case", side_effect=lambda *args: row.copy())):
                uname.return_value.release = "test"
                with self.assertRaises(SystemExit) as exit_code:
                    capacity.main()
            self.assertEqual(exit_code.exception.code, 1)
            self.assertFalse(json.loads((out / "summary.json").read_text())["qualified"])
            self.assertIn("81", (out / "REPORT.md").read_text(encoding="utf-8"))

    def test_tcp_counters_follow_column_names(self):
        files = {"/proc/net/sockstat": "TCP: inuse 4 tw 12 alloc 5\n",
                 "/proc/net/netstat": "TcpExt: ListenDrops TCPTimeWaitOverflow\nTcpExt: 1 9\n",
                 "/proc/net/snmp": "Tcp: RetransSegs ActiveOpens\nTcp: 32 9\n",
                 "/proc/sys/net/ipv4/tcp_max_tw_buckets": "65536\n"}
        with patch.object(tcp_stats, "_text", side_effect=lambda path: files.get(path, "")):
            first = tcp_stats.snapshot()
        self.assertEqual((first["time_wait"], first["time_wait_limit"], first["time_wait_overflows"]), (12, 65536, 9))
        last = dict(first, time_wait=10, time_wait_overflows=14, retransmitted_segments=0)
        change = tcp_stats.delta(first, last)
        self.assertEqual((change["time_wait_end"], change["time_wait_overflows"], change["listen_drops"]), (10, 5, 0))
        self.assertIsNone(change["listen_overflows"])
        self.assertIsNone(change["retransmitted_segments"])
        with self.assertRaises(ValueError):
            tcp_stats.delta(first, dict(last, namespace="different"))
        self.assertEqual(tcp_stats._fields("TcpExt: A B\nTcpExt: 2\n", "TcpExt"), {})

    def test_invalid_attempt_retains_tcp_record(self):
        with patch.object(tcp_stats, "_text", return_value=""), tempfile.TemporaryDirectory() as name:
            directory = Path(name)
            with self.assertRaises(capacity.ClockAdjustment), tcp_stats.observe(directory):
                raise capacity.ClockAdjustment(8.1)
            record = json.loads((directory / "tcp.json").read_text())
            self.assertIsNone(record["changes"]["time_wait_overflows"])

    def test_private_loopback_guards(self):
        down = [dict(ifname="lo", flags=["LOOPBACK"])]
        up = [dict(ifname="lo", flags=["LOOPBACK", "UP"])]
        isolated_loopback.check_namespace("parent", "child", 1, down, setup=True)
        isolated_loopback.check_namespace("parent", "child", 1, up, setup=False)
        for ns, pid, links in (("parent", 1, down), ("child", 2, down), ("child", 1, up),
                               ("child", 1, []), ("child", 1, down + [dict(ifname="eth0")])):
            with self.subTest(ns=ns, pid=pid, links=links), self.assertRaises(RuntimeError):
                isolated_loopback.check_namespace("parent", ns, pid, links, setup=True)
        status = "NoNewPrivs: 1\nCapInh: 0\nCapPrm: 0\nCapEff: 0\nCapBnd: 0\nCapAmb: 0\n"
        isolated_loopback.check_permissions(status)
        for wrong in (status.replace("Privs: 1", "Privs: 0"), status.replace("CapEff: 0", "CapEff: 10")):
            with self.assertRaises(RuntimeError):
                isolated_loopback.check_permissions(wrong)

    def test_private_retry_gets_a_new_network(self):
        replies = [dict(clock_shift_ms=3, reason="jump"), dict(result={"p99_ms": 12})]
        invalid = StringIO()
        with patch.object(isolated_loopback, "measure", side_effect=replies) as run:
            result = capacity.clock_checked_case(None, "short", 256, "current", Path("new"), None, invalid,
                                                 runner=capacity.fresh_case)
        self.assertEqual([call.args[4] for call in run.call_args_list], [Path("new"), Path("new-retry1")])
        self.assertEqual(result["directory"], "new-retry1")
        self.assertEqual(json.loads(invalid.getvalue())["reason"], "jump")

    def test_retry_keeps_bad_run(self):
        invalid = StringIO()
        with self.assertRaises(capacity.ClockAdjustment) as caught:
            self.read([2, 6571])
        with patch.object(capacity, "run_case", side_effect=[caught.exception, {"verified": True}]) as run:
            result = capacity.clock_checked_case(None, "short", 256, "current", Path("cold"), None, invalid)
        self.assertEqual(result, {"verified": True, "directory": "cold-retry1"})
        self.assertEqual([call.args[4] for call in run.call_args_list], [Path("cold"), Path("cold-retry1")])
        record = json.loads(invalid.getvalue())
        self.assertEqual(record["directory"], "cold")
        self.assertEqual(record["clock_shift_ms"], 1.76)
        self.assertIn("6571", record["reason"])


if __name__ == "__main__":
    unittest.main()
