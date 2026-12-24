"""只测试资源估算，不实际占用端口或启动网关。"""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from soak_resources import resource_plan


def plan(count, **options):
    settings = dict(fd_soft=1048576, fd_hard=1048576, port_range=(32768, 60999), short_per_second=0)
    return resource_plan(count, **{**settings, **options})


class SoakResources(unittest.TestCase):
    def test_capacity_steps(self):
        for count, pairs in ((10000, 1), (50000, 2), (100000, 4)):
            with self.subTest(count=count):
                default = plan(count)
                self.assertEqual(default["ports_per_pair"], 28232)
                self.assertEqual(default["ok"], pairs == 1)
                self.assertEqual(default["client_pairs_required"], pairs)
                self.assertEqual(default["upstream_pairs_required"], pairs)
                self.assertTrue(plan(count, client_pairs=pairs, backend_count=pairs)["ok"])

    def test_reserved_ports_clipped_and_deduplicated(self):
        # 区间10000到10009共10个，排除头尾各2个以及中间1个。
        settings = dict(port_range=(10000, 10009), reserved_ports="9999-10001,10001,10005,10008-10020\n")
        self.assertEqual(plan(5, **settings)["ports_per_pair"], 5)
        self.assertTrue(plan(5, **settings)["ok"])
        self.assertFalse(plan(5, short_per_second=1, **settings)["ok"])
        empty = plan(1, reserved_ports="0-65535")
        self.assertFalse(empty["ok"])
        self.assertIsNone(empty["client_pairs_required"])

    def test_upstream_shortage_independent_of_client(self):
        short = plan(50000, client_pairs=2, backend_count=1)
        self.assertFalse(short["ok"])
        self.assertIn("upstream", short["errors"][0])
        balanced = plan(50000, client_pairs=2, backend_count=2)
        self.assertTrue(any("balanced" in item for item in balanced["warnings"]))

    def test_fd_limits(self):
        required = 2 * 10000 + 4096
        self.assertFalse(plan(10000, fd_soft=1024, fd_hard=required - 1)["ok"])
        exact = plan(10000, fd_soft=1024, fd_hard=required)
        self.assertTrue(exact["ok"])
        self.assertEqual(exact["fd_required"], required)
        self.assertTrue(any("soft limit" in item for item in exact["warnings"]))
        self.assertTrue(plan(10000, fd_soft=-1, fd_hard=-1)["ok"])
        self.assertGreater(plan(10000, client_pairs=2, backend_count=3)["fd_required"], required)

    def test_initial_buffers_and_budget(self):
        self.assertEqual(plan(10000)["initial_buffer_bytes"], 10000 * 2 * 65536)
        peak = 11 * 2 * 4096
        options = dict(buffer_initial_size=4096, short_per_second=20)
        self.assertTrue(plan(10, buffer_budget_bytes=peak, **options)["ok"])
        self.assertFalse(plan(10, buffer_budget_bytes=peak - 1, **options)["ok"])

    def test_invalid_inputs(self):
        for settings in (dict(port_range=(42, 41)), dict(reserved_ports="42-41"), dict(backend_count=0),
                         dict(client_pairs=0), dict(short_per_second=-1), dict(buffer_initial_size=70000)):
            with self.subTest(settings=settings), self.assertRaises(ValueError):
                plan(10, **settings)


if __name__ == "__main__":
    unittest.main()
