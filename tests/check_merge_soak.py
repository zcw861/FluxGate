"""离线聚合回归，输入均为临时构造的长稳事件。"""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import merge_soak


class MergeSoakTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.a = self.root / "a.jsonl"
        self.b = self.root / "b.jsonl"
        self.write(self.a, 0)
        self.write(self.b, 1)

    def write(self, path, index, **overrides):
        row = dict(event="completed", run_id="demo", shard=index, shards=2, connections=10,
                   window_start_unix=100, window_end_unix=200,
                   long_histogram_ms={"2": 99}, short_histogram_ms={},
                   long={"requests": 99, "p99_ms_upper_bound": 2},
                   short={"requests": 0, "p99_ms_upper_bound": None})
        row.update(overrides)
        path.write_text('{"event":"starting"}\n' + json.dumps(row) + "\n", encoding="utf-8")

    def test_client_percentile_from_all_requests(self):
        self.write(self.b, 1, connections=2, long_histogram_ms={"10": 1},
                   long={"requests": 1, "p99_ms_upper_bound": 10},
                   short_histogram_ms={"0": 98, "4": 2}, short={"requests": 100, "p99_ms_upper_bound": 4})
        result = merge_soak.merge([self.b, self.a])
        self.assertEqual(result["connections"], 12)
        self.assertEqual(result["long"], {"requests": 100, "p99_ms_upper_bound": 2})
        self.assertEqual(result["short"], {"requests": 100, "p99_ms_upper_bound": 4})
        self.assertEqual(result["long_histogram_ms"], {2: 99, 10: 1})
        self.assertEqual(result["scope"], "clients")
        self.assertEqual(result["window_kind"], "scheduled")

    def test_reject_missing_duplicate_or_misaligned_clients(self):
        for paths in ([], [self.a], [self.a, self.a]):
            with self.subTest(paths=paths), self.assertRaises(ValueError):
                merge_soak.merge(paths)
        for overrides in (dict(run_id="other"), dict(shards=3), dict(shard=2), dict(shard=-1),
                          dict(window_start_unix=101), dict(window_end_unix=201),
                          dict(window_end_unix=99), dict(window_start_unix=float("nan")),
                          dict(connections=0), dict(host="127.0.0.1", port=7000), dict(short_target_met=False),
                          dict(short_deficit=1), dict(target_short_requests=1)):
            self.write(self.b, 1, **overrides)
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                merge_soak.merge([self.a, self.b])

    def test_reject_bad_counts_or_mismatched_summary(self):
        for overrides in (dict(long_histogram_ms={"2": 98}), dict(short_histogram_ms={"1": -1}),
                          dict(long_histogram_ms={"2": True}), dict(short_histogram_ms={"01": 0}),
                          dict(long={"requests": 99, "p99_ms_upper_bound": 7}), dict(short={"requests": 0})):
            self.write(self.b, 1, **overrides)
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                merge_soak.merge([self.a, self.b])

    def test_verify_scheduled_heartbeat_count(self):
        for index, path in enumerate([self.a, self.b]):
            self.write(path, index, heartbeat_interval=3, window_end_unix=102,
                       long_histogram_ms={"2": 7}, long={"requests": 7, "p99_ms_upper_bound": 2})
        self.assertEqual(merge_soak.merge([self.a, self.b])["long"]["requests"], 14)
        self.write(self.a, 0, heartbeat_interval=3, window_end_unix=102)
        with self.assertRaises(ValueError):
            merge_soak.merge([self.a, self.b])

    def test_reject_partial_failed_and_duplicate_events(self):
        data = self.b.read_text(encoding="utf-8")
        for raw in ('{"event":"starting"}', '{"event":"failed"}\n' + data, data + data,
                    data.replace('"2": 99', '"2": 1, "2": 99'), data + '{"event":'):
            self.b.write_text(raw, encoding="utf-8")
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                merge_soak.merge([self.a, self.b])

    def test_cli_preserves_input_and_existing_output(self):
        dest = self.root / "merged.json"
        cmd = [sys.executable, "-B", merge_soak.__file__, self.a, self.b, "--output", dest]
        subprocess.run(cmd, check=True)
        result = json.loads(dest.read_text(encoding="utf-8"))
        self.assertEqual(result["long_histogram_ms"], {"2": 198})
        self.assertEqual(result["short"], {"requests": 0, "p99_ms_upper_bound": None})
        for existing in (dest, self.a):
            data = existing.read_bytes()
            self.assertNotEqual(subprocess.run(cmd[:-1] + [existing], capture_output=True).returncode, 0)
            self.assertEqual(existing.read_bytes(), data)


if __name__ == "__main__":
    unittest.main()
