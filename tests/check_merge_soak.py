"""离线聚合回归，输入均为临时构造的长稳事件。"""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import merge_soak
import soak_trace
import gateway_trace


class GatewayTraceTest(unittest.TestCase):
    def test_port_reuse_and_write_before_accept(self):
        rows = {(2, 41001): [(1, 2, 3), (14, 19, 27)], (29001, 40000): [(16, 26, 21)]}
        result = gateway_trace.match(rows, 1, 5, 29001, 41001, 40000, (10, 12, 23, 24, 29))
        self.assertEqual(result["begin_to_accept"], 4)
        self.assertEqual(result["client_write_to_gateway_read"], 7)
        self.assertEqual(sum(result.values()) - result["begin_to_accept"], 29 - 12)
        for bad in ([], [(14, 0, 27)], [(14, 19, 27), (15, 20, 28)]):
            rows[2, 41001] = bad
            with self.assertRaises(ValueError):
                gateway_trace.match(rows, 1, 5, 29001, 41001, 40000, (10, 12, 23, 24, 29))

    def test_only_count_collection_during_forward_to_read(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "0").mkdir()
            key = "/short/0/0"
            client = {"requests": [[0, "node-1", 1, 10, 90_000_001]], "ports": {key: 50000}}
            (root / "0/trace.json").write_text(json.dumps(client))
            (root / "gateway-42.csv").write_text(
                "1,50000,5,15,86000000\n29001,40000,7,85000000,20000000\n")
            for stop, count in ((20_000_000, 0), (20_000_001, 1)):
                backend = {"requests": [[0, 0, 80_000_000, 81_000_000]], "ports": {key: 40000},
                           "gc_ns": [[18_000_000, stop, 1, 2]]}
                (root / "backend-0.json").write_text(json.dumps(backend))
                summary = gateway_trace.report(root, 1, 1, 1)
                self.assertEqual(summary["gateway"]["forward_to_backend_read"]["p99_ms"], 60)
                self.assertEqual(summary["gateway_slow"], {
                    "over_80ms": 1, "forward_to_backend_over_half": 1, "forward_to_backend_overlaps_gc": count})
                (root / "gateway-times-ns.json").unlink()


class TraceTest(unittest.TestCase):
    def setUp(self):
        # 两个发压端的请求序号重复，按分组和序号匹配，后端记录故意倒序。
        self.clients = [{"requests": [(0, "b", 0, 1_000_000, end)]}
                        for end in (81_000_000, 80_000_000)]
        self.backends = {"b": {"requests": [(1, 0, 3_000_000, 4_000_000), (0, 0, 5_000_000, 7_000_000)],
                               "gc_ns": [(2_000_000, 4_000_000, 1_500_000, 1)]}}

    def test_stage_boundaries(self):
        result = soak_trace.summarize(self.clients, self.backends, 1)
        self.assertEqual(result["over_80ms"], 1)
        self.assertEqual(result["over_80ms_with_backend_gc"], 1)
        self.assertEqual(result["stages"]["to_backend"]["p99_ms"], 4)
        self.assertEqual(result["stages"]["total"]["mean_ms"], 80.5)
        self.backends["other"] = self.backends.pop("b")
        with self.assertRaises(ValueError):
            soak_trace.summarize(self.clients, self.backends, 1)

    def test_missing_duplicate_or_reversed(self):
        rows = self.backends["b"]["requests"]
        for bad in (rows[:1], rows + rows, [rows[0], (0, 0, 0, 4_000_000)]):
            self.backends["b"]["requests"] = bad
            with self.assertRaises(ValueError):
                soak_trace.summarize(self.clients, self.backends, 1)

    def test_callback_removed_on_exception(self):
        import gc
        with tempfile.TemporaryDirectory() as tmp:
            rec = soak_trace.Recorder(Path(tmp) / "events.json")
            with self.assertRaises(RuntimeError), rec:
                self.assertIn(rec.collect, gc.callbacks)
                raise RuntimeError("cancel")
            self.assertNotIn(rec.collect, gc.callbacks)


class MergeSoakTest(unittest.TestCase):
    def test_heartbeat_window(self):
        # 15秒整轮的边界属于下一轮，16秒时需要再调度84个会话。
        self.assertEqual(merge_soak.heartbeat_count(15, 1249, 15), 1249)
        self.assertEqual(merge_soak.heartbeat_count(16, 1249, 15), 1333)
        self.assertEqual(merge_soak.heartbeat_count(1, 0, 15), 0)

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
        if "window_start_monotonic" in overrides:
            del row["window_start_unix"], row["window_end_unix"]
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

    def mixed(self, path, index, **overrides):
        # 两秒内4条普通连接各心跳一次，5条大包和1条慢读分别完成10与2个响应。
        row = dict(window_start_monotonic=123.125, window_end_monotonic=125.125,
                   window_kind="monotonic", connections=10, heartbeat_sessions=4, heartbeat_interval=2,
                   long_histogram_ms={"1": 4}, long={"requests": 4, "p99_ms_upper_bound": 1},
                   large_histogram_ms={"5": 10}, slow_histogram_ms={"150": 2},
                   large=dict(sessions=5, requests=10, bytes=10 * 262144, p99_ms_upper_bound=5),
                   slow=dict(sessions=1, requests=2, bytes=2 * 262144, p99_ms_upper_bound=150),
                   short_per_second=3, target_short_requests=6,
                   short_histogram_ms={"3": 6}, short=dict(requests=6, p99_ms_upper_bound=3))
        self.write(path, index, **{**row, **overrides})

    def test_monotonic_mixed_weighted_percentiles(self):
        self.mixed(self.a, 0, connections=55,
                   large_histogram_ms={"5": 99, "20": 1},
                   large=dict(sessions=50, requests=100, bytes=100 * 262144, p99_ms_upper_bound=5))
        self.mixed(self.b, 1, large_histogram_ms={"5": 9, "10": 1},
                   large=dict(sessions=5, requests=10, bytes=10 * 262144, p99_ms_upper_bound=10))
        result = merge_soak.merge([self.a, self.b])
        self.assertEqual(result["window_kind"], "monotonic")
        self.assertEqual(result["window_start_monotonic"], 123.125)
        self.assertNotIn("window_start_unix", result)
        self.assertEqual(result["connections"], 65)
        self.assertEqual(result["heartbeat_sessions"], 8)
        self.assertEqual(result["long"]["requests"], 8)
        self.assertEqual(result["short"]["requests"], 12)
        self.assertEqual(result["large"], dict(sessions=55, requests=110, bytes=110 * 262144,
                                               p99_ms_upper_bound=10))
        self.assertEqual(result["large_histogram_ms"], {5: 108, 10: 1, 20: 1})
        self.assertEqual(result["slow"], dict(sessions=2, requests=4, bytes=4 * 262144,
                                              p99_ms_upper_bound=150))

    def test_reject_clock_mix_and_different_monotonic_start(self):
        self.mixed(self.a, 0)
        self.write(self.b, 1, window_start_unix=123.125, window_end_unix=125.125)
        with self.assertRaises(ValueError):
            merge_soak.merge([self.a, self.b])
        for fields in [dict(window_kind="scheduled"), dict(window_start_monotonic=123.25),
                       dict(window_start_monotonic=124.125, window_end_monotonic=126.125),
                       dict(window_start_monotonic=float("inf"))]:
            self.mixed(self.b, 1, **fields)
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                merge_soak.merge([self.a, self.b])
        with self.assertRaises(ValueError):
            merge_soak.planned_window(dict(window_start_unix=123, window_end_unix=125,
                                           window_start_monotonic=123, window_end_monotonic=125))

    def test_reject_missing_or_inconsistent_traffic(self):
        self.mixed(self.a, 0)
        for fields in [dict(heartbeat_sessions=5), dict(connections=11),
                       dict(heartbeat_interval=1), dict(short_per_second=2),
                       dict(target_short_requests=5), dict(large_histogram_ms=None),
                       dict(slow_histogram_ms={"151": 2}),
                       dict(large=dict(sessions=5, requests=10, bytes=1, p99_ms_upper_bound=5)),
                       dict(slow=dict(sessions=2, requests=2, bytes=2 * 262144, p99_ms_upper_bound=150)),
                       dict(slow_histogram_ms={"150": 1},
                            slow=dict(sessions=1, requests=1, bytes=262144, p99_ms_upper_bound=150))]:
            self.mixed(self.b, 1, **fields)
            with self.subTest(fields=fields), self.assertRaises(ValueError):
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
