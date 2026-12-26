"""核对不连续CPU集合、同核线程布局和真实回环工作线程的调度统计。"""

import os
from pathlib import Path
import sys
import unittest

import connection_lifecycle as life

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import worker_stats as stats


BINARY = sys.argv.pop(1)


class WorkerStats(unittest.TestCase):
    def test_uneven_siblings_and_multiple_sockets(self):
        layout = {2: (0, 0), 3: (0, 1), 6: (0, 0), 7: (1, 0), 9: (1, 0)}
        self.assertEqual(stats.masks(layout, 2, "free"), [sorted(layout)] * 2)
        self.assertEqual(stats.masks(layout, 7, "spread"), [[2], [3], [7], [6], [9], [2], [3]])
        self.assertEqual(stats.masks(layout, 4, "packed"), [[2], [6], [3], [7]])
        self.assertEqual(stats.masks(layout, 3, "pool"), [[2, 3, 7]] * 3)
        with self.assertRaises(ValueError):
            stats.masks({2: (-1, -1)}, 1, "spread")

    def test_counter_identity(self):
        first = dict(tid=123, start_ticks=10, cpus=[2], source="schedstat", cpu_ns=17, wait_ns=9,
                     voluntary=4, involuntary=3, migrations=None)
        tick = stats.delta(first, dict(first, cpu_ns=58, wait_ns=10))
        self.assertEqual((tick["cpu_ns"], tick["wait_ns"], tick["migrations"]), (41, 1, None))
        updated = dict(first, user_ns=30, kernel_ns=90)
        split = stats.delta(updated, dict(updated, user_ns=40, kernel_ns=160))
        self.assertEqual((split["user_ns"], split["kernel_ns"]), (10, 70))
        with self.assertRaises(ValueError):
            stats.delta(updated, dict(updated, kernel_ns=80))
        with self.assertRaises(ValueError):
            stats.delta(first, updated)
        for change in (dict(start_ticks=11), dict(tid=456), dict(cpus=[0]), dict(cpu_ns=9),
                       dict(migrations=0), dict(source="stat")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                stats.delta(first, dict(first, **change))

    def test_live_workers(self):
        allowed = os.sched_getaffinity(0)
        layout = stats.topology(allowed)
        self.assertEqual(set(layout), allowed)
        with life.gateway(BINARY, workers=2, reuse_port=1) as (process, backend, port, _):
            workers = stats.place_workers(process, layout, 2, "spread")
            before = [stats.snapshot(task) for task in workers]
            with life.connection(backend, port) as (client, remote):
                client.sendall(b"a")
                self.assertEqual(remote.recv(1), b"a")
                remote.sendall(b"b")
                self.assertEqual(client.recv(1), b"b")
            rows = [stats.delta(start, stats.snapshot(task)) for start, task in zip(before, workers)]
            self.assertEqual([row["cpus"] for row in rows], stats.masks(layout, 2, "spread"))
            self.assertTrue(all(row["user_ns"] >= 0 and row["kernel_ns"] >= 0 for row in rows))
            self.assertEqual(os.sched_getaffinity(process.pid), allowed)
        self.assertEqual(os.sched_getaffinity(0), allowed)


if __name__ == "__main__":
    unittest.main()
