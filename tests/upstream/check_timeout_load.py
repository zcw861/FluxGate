"""用固定时刻复核回环超时负载的阶段边界、分位数和跨线程计数。"""

from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import isolated_loopback
from timeout_load import MILLISECOND, check_isolated_tcp, counters, summarize


class TimeoutLoadTest(unittest.TestCase):
    def test_scheduled_time(self):
        # 第一个样本晚发，按计划归入平稳期。100条样本的P99应取倒数第二条。
        rows = [(1, 5, 6, 1), (2, 2, 7, 1)]
        rows += [(3, 3, 3 + i, 1) for i in range(1, 101)]
        result = summarize(rows, 2, 3)
        self.assertEqual(result["quiet"]["planned_p99_ms"], 5 / MILLISECOND)
        self.assertEqual(result["quiet"]["p99_ms"], 1 / MILLISECOND)
        self.assertEqual(result["sparse"]["requests"], 1)
        self.assertEqual(result["wave"]["p99_ms"], 99 / MILLISECOND)
        self.assertEqual(result["wave"]["max_ms"], 100 / MILLISECOND)
        with self.assertRaises(ValueError):
            summarize(rows[1:], 2, 3)
        with self.assertRaises(ValueError):
            summarize([(1, 2, 1, 1)] + rows, 2, 3)

    def test_original_network_cannot_be_configured(self):
        # 即使PID和设备满足预期，只要仍是原网络，必须在修改任何网络参数前拒绝。
        argv = ["isolated_loopback.py", "setup", "same", "timeout"]
        with patch.object(sys, "argv", argv), patch.object(isolated_loopback.os, "getpid", return_value=1), \
                patch.object(isolated_loopback.os, "readlink", return_value="same"), \
                patch.object(isolated_loopback.subprocess, "check_output",
                             return_value=b'[{"ifname":"lo","flags":[]}]'), \
                patch.object(isolated_loopback, "prepare_timeout_network") as configure:
            with self.assertRaisesRegex(RuntimeError, "expected private"):
                isolated_loopback.main()
            configure.assert_not_called()

    def test_private_limit(self):
        # 测试只替换读写函数，不依赖命名空间权限，不访问内核配置。
        with patch.object(Path, "read_text", return_value="524288"), patch.object(Path, "write_text") as write:
            self.assertEqual(isolated_loopback.prepare_timeout_network(), 524288)
            write.assert_not_called()
        with patch.object(Path, "read_text", side_effect=["65536", "262144"]), patch.object(Path, "write_text") as write:
            self.assertEqual(isolated_loopback.prepare_timeout_network(), 65536)
            write.assert_called_once_with("262144\n", encoding="ascii")
        with patch.object(Path, "read_text", return_value="65536"), patch.object(Path, "write_text") as write:
            with self.assertRaises(RuntimeError):
                isolated_loopback.prepare_timeout_network()
            write.side_effect = PermissionError("read-only sysctl")
            with self.assertRaises(PermissionError):
                isolated_loopback.prepare_timeout_network()

    def test_isolated_counters(self):
        clean = dict(time_wait_start=0, time_wait_overflows=0, listen_drops=0, listen_overflows=0)
        check_isolated_tcp(clean, Path("trial"))
        for name in clean:
            for value in (None, 1):
                with self.assertRaisesRegex(RuntimeError, name):
                    check_isolated_tcp(dict(clean, **{name: value}), Path("trial"))

    def test_worker_totals(self):
        self.assertEqual(counters({}, 1), {})
        metrics = {}
        for i in range(2):
            for name, value in (("seconds_count", 2), ("seconds_sum", 0.5),
                                ("examined_total", 10), ("expired_total", 1)):
                metrics[f'fluxgate_worker_timeout_{name}{{worker="{i}"}}'] = value * (i + 1)
        self.assertEqual(counters(metrics, 2), dict(examined=30, expired=3, batches=6, work_ms=1500))
        with self.assertRaises(KeyError):
            counters(metrics, 3)


if __name__ == "__main__":
    unittest.main()
