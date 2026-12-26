"""用固定时刻复核回环超时负载的阶段边界、分位数和跨线程计数。"""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
from timeout_load import MILLISECOND, counters, summarize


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
