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
