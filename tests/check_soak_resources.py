"""校验资源估算和定时发压，独立进程测试只使用本机临时回环端口。"""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from baseline import open_fd_count
from soak_metrics import check_totals, reclaimed, sessions
from soak_payload import BLOCK, PAYLOAD, read_payload
from soak_resources import client_source, resource_plan
from soak_pacing import due_batch, paced_requests
from unittest.mock import patch, AsyncMock


def plan(count, **options):
    settings = dict(fd_soft=1048576, fd_hard=1048576, port_range=(32768, 60999), short_per_second=0)
    return resource_plan(count, **{**settings, **options})


class SoakResources(unittest.TestCase):
    def test_open_fd_count_fast_path_and_fallback(self):
        proc = Path("/proc/123")
        with patch("pathlib.Path.stat") as stat, patch("baseline.os.listdir") as entries:
            stat.return_value.st_size = 200019
            self.assertEqual(open_fd_count(proc), 200019)
            entries.assert_not_called()
            stat.return_value.st_size = 0
            entries.return_value = ["0", "2", "17"]
            self.assertEqual(open_fd_count(proc), 3)
            entries.assert_called_once_with(proc / "fd")

    def test_client_sources_do_not_take_upstream_ports(self):
        self.assertIsNone(client_source(0, 1))
        self.assertEqual(plan(50000, client_pairs=2)["client_sources"], ["127.0.0.2", "127.0.0.3"])
        for count in (2, 4, 8, 16):
            sources = [client_source(i, count) for i in range(count)]
            self.assertEqual(len(set(sources)), count)
            self.assertNotIn(("127.0.0.1", 0), sources)
            self.assertEqual(client_source(count, count), sources[0])

    def test_reclaim_checks_gateway_backends_and_buffers(self):
        sample = dict(in_use=0, pending=0, connecting=0, forwarding=0, buffer_bytes=0,
                      backend_active={"node-1": 0}, cached_sessions=2, rss_kib=100, fd_count=19)
        self.assertTrue(reclaimed(sample, 19))
        for change in (dict(in_use=1), dict(pending=1), dict(connecting=1), dict(forwarding=1),
                       dict(buffer_bytes=1), dict(backend_active={"node-1": 1}), dict(fd_count=24)):
            self.assertFalse(reclaimed({**sample, **change}, 19))
        with self.assertRaises(ValueError):
            sessions({})

    def test_account_for_every_session(self):
        final = dict(connections_in_use=0, active=0, connecting=0, rejected=0, connect_failures=0,
                     accept_resource_exhaustion=0, accepted=101, closed_end_of_stream=101)
        check_totals(final, 101)
        for change in (dict(accepted=102), dict(closed_end_of_stream=100), dict(closed_idle_timeout=1),
                       dict(accept_resource_exhaustion=1)):
            with self.assertRaises(AssertionError):
                check_totals({**final, **change}, 101)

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

    def test_burst_reserves_all_concurrent_sockets(self):
        single = plan(10, short_per_second=20)
        burst = plan(10, short_per_second=20, short_burst=8)
        self.assertEqual(burst["peak_sessions"], 18)
        self.assertEqual(burst["fd_required"], single["fd_required"] + 14)
        self.assertEqual(burst["initial_peak_buffer_bytes"], 18 * 2 * 65536)

    def test_source_peak_respects_observe_only(self):
        settings = dict(client_pairs=2, short_per_second=10, short_burst=3)
        self.assertEqual(plan(10, **settings)["peak_per_source"], 7)
        self.assertTrue(plan(10, source_max_connections=7, **settings)["ok"])
        self.assertFalse(plan(10, source_max_connections=6, **settings)["ok"])
        observe = plan(10, source_max_connections=6, admission_observe_only=True, **settings)
        self.assertTrue(observe["ok"])
        self.assertIn("source_max_connections", observe["warnings"][0])

    def test_invalid_inputs(self):
        for settings in (dict(port_range=(42, 41)), dict(reserved_ports="42-41"), dict(backend_count=0),
                         dict(client_pairs=0), dict(short_per_second=-1), dict(buffer_initial_size=70000)):
            with self.subTest(settings=settings), self.assertRaises(ValueError):
                plan(10, **settings)


class Pacing(unittest.IsolatedAsyncioTestCase):
    async def test_never_catch_up_skipped_batches(self):
        self.assertEqual(list(due_batch(0, 0, 10, 4, 10)), [0, 1, 2, 3])
        self.assertEqual(list(due_batch(4, 0.85, 10, 4, 10)), [8, 9])
        calls = AsyncMock()
        # 第二次唤醒已超出窗口，不能把漏发的请求记作成功。
        with (patch("soak_pacing.time") as clock, patch("soak_pacing.asyncio.sleep", new_callable=AsyncMock)):
            clock.monotonic.side_effect = [10, 10, 10.8, 11.1]
            report = await paced_requests(calls, started=10, duration=1, rate=10, burst=4)
        self.assertEqual(calls.await_count, 4)
        self.assertEqual(report["short_deficit"], 6)
        self.assertFalse(report["short_target_met"])

    async def test_fixed_response_bytes_and_truncation(self):
        import asyncio
        header = f"HTTP/1.1 200 OK\r\nContent-Length: {len(PAYLOAD)}\r\n\r\n".encode()
        for body, error in ((PAYLOAD, None), (PAYLOAD[:-1], asyncio.IncompleteReadError),
                            (b"x" * len(BLOCK) + PAYLOAD[len(BLOCK):], AssertionError)):
            reader = asyncio.StreamReader()
            reader.feed_data(header + body)
            reader.feed_eof()
            if error:
                with self.assertRaises(error):
                    await read_payload(reader, False)
            else:
                await read_payload(reader, False)

    @unittest.skipUnless(sys.platform == "linux" and sys.version_info >= (3, 11), "Linux asyncio fixture")
    async def test_separate_short_reports_exactly_one_batch(self):
        import asyncio
        from collections import Counter
        import time
        from async_upstream import handle_client
        from soak_driver import short_driver

        server = await asyncio.start_server(lambda r, w: handle_client(r, w, "test"), "127.0.0.1", 0)
        settings = dict(duration=1, rate=8, burst=8, client_addresses=2, count=0)
        async with server:
            histogram = Counter()
            with short_driver(server.sockets[0].getsockname()[1], settings) as drive:
                report = await drive(time.monotonic() + 0.05, histogram)
        self.assertEqual(sum(histogram.values()), 8)
        self.assertEqual(report["short_deficit"], 0)
        self.assertEqual(report["short_dispatch_lag"]["requests"], 8)
        self.assertEqual(report["short_from_due"]["requests"], 8)
        self.assertGreaterEqual(report["short_from_due"]["p99_ms_upper_bound"],
                                report["short_dispatch_lag"]["p99_ms_upper_bound"])

    async def test_disabled(self):
        result = await paced_requests(AsyncMock(), started=0, duration=5, rate=0, burst=1)
        self.assertEqual(result["target_short_requests"], 0)
        self.assertTrue(result["short_target_met"])


if __name__ == "__main__":
    unittest.main()
