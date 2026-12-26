"""校验多核实验的轮换顺序、CPU范围和两类独立计数。"""

from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from capacity import ab_jobs
import worker_scaling as scaling


class WorkerScaling(unittest.TestCase):
    def test_rotation(self):
        cases = list(scaling.schedule([2, 4], ["free", "spread"], ["previous", "current"], 2, True))
        self.assertEqual(len(cases), 18)
        self.assertEqual(cases[0], (1, 0, "direct", "direct"))
        self.assertEqual(cases[-1], (2, 0, "direct", "direct"))
        self.assertEqual(cases[1][1:3], (2, "free"))
        self.assertEqual(cases[9][1:3], (4, "spread"))
        for count in (2, 4):
            for mode in ("free", "spread"):
                versions = [v for _, n, m, v in cases if (n, m) == (count, mode)]
                self.assertEqual(set(versions[:2]), {"previous", "current"})
                self.assertEqual(versions[2:], versions[1::-1])

    def test_cpu_validation(self):
        def arguments(*extra):
            args = ["worker_scaling", "--binary", "test", "--output", "out", *extra]
            with patch.object(sys, "argv", args), patch("os.sched_getaffinity", return_value=set(range(8))):
                return scaling.arguments()

        self.assertEqual(arguments().gateway_cpus, [0, 1, 2, 3])
        self.assertEqual(arguments("--gateway-cpus", "4", "--allow-shared").gateway_cpus, [4])
        four = arguments("--load-cpus", "1", "3", "5", "7")
        self.assertEqual((four.gateway_cpus, four.backend_cpus), ([0, 2], [4, 6]))
        self.assertEqual(four.driver_cpus, [1, 3, 5, 7])
        shared = arguments("--load-cpus", "1", "3", "--load-processes", "4")
        self.assertEqual(shared.driver_cpus, [1, 3, 1, 3])
        self.assertEqual((shared.gateway_cpus, shared.backend_cpus), ([0, 2, 4, 5], [6, 7]))
        self.assertEqual(arguments("--load-processes", "4").driver_cpus, [6, 7, 6, 7])
        for invalid in (("--load-cpus", "1", "3", "5", "7", "--load-processes", "2"),
                        ("--load-processes", "4", "--concurrency", "6"),
                        ("--load-cpus", "1", "2", "3"), ("--load-cpus", "1", "2", "3", "4", "--concurrency", "6"),
                        ("--load-cpus", "4", "5", "6", "7", "--backend-cpus", "3", "4", "--allow-shared"),
                        ("--workers", "4", "4"), ("--workers", "129"), ("--concurrency", "3"),
                        ("--gateway-cpus", "4"), ("--gateway-cpus", "9"), ("--load-cpus", "6", "6")):
            with self.subTest(invalid=invalid), redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                arguments(*invalid)

    def test_driver_split(self):
        ports = [5000, 5001]
        self.assertEqual(ab_jobs(ports, "short", 256, [8, 9, 10, 11]),
                         [(5000, 8, 3000, 64), (5001, 9, 3000, 64), (5000, 10, 3000, 64), (5001, 11, 3000, 64)])
        self.assertEqual(ab_jobs(ports, "mixed", 32, [10, 11]), [(5000, 10, 20000, 16), (5001, 11, 2400, 16)])
        for name, concurrency in (("mixed", 32), ("short", 6), ("short", 0)):
            with self.subTest(profile=name, clients=concurrency), self.assertRaises(ValueError):
                ab_jobs(ports, name, concurrency, [8, 9, 10, 11])

    def test_cpu_and_admission_summary(self):
        def row(a, b):
            workers = [dict(admitted=a, kernel_ns=20, user_ns=3), dict(admitted=b, kernel_ns=40, user_ns=1)]
            return dict(workers=2, placement="free", variant="current", failures=0, p99_ms=2, successful_rps=10,
                        proxy_cpu_us_per_success=1, load_cores=2, backend_cores=1, scheduler=dict(workers=workers))

        # 每轮先计算差距再取中位数，不能先合并各线程，否则会抵消轮换偏载。
        rows = [row(60, 40), row(40, 60)]
        totals, = scaling.summary(rows)
        self.assertEqual((totals["admission_spread_pct"], totals["kernel_ns"], totals["user_ns"]), (40, 60, 4))
        self.assertIsNone(totals["migrations"])
        self.assertIsNone(scaling.admission_spread([]))
        self.assertIsNone(scaling.admission_spread([dict(admitted=0)]))
        self.assertIsNone(scaling.admission_spread([{}]))
        del rows[0]["scheduler"]["workers"][1]["admitted"]
        self.assertIsNone(scaling.summary(rows)[0]["admission_spread_pct"])

    def test_extra_connections_are_not_requests(self):
        row = dict(attempts=12000, failures=0, effective_gateway=dict(workers=2, reuse_port=1),
                   upstream=dict(responses=12000, request_bytes=1056000, response_bytes=2292000),
                   scheduler=dict(workers=[dict(admitted=6010), dict(admitted=6001)]))
        totals = dict(accepted=12011, closed_end_of_stream=12011, active=0, connecting=0, rejected=0,
                      connect_failures=0, connections_in_use=0, c2b_bytes=1056000, b2c_bytes=2292000)
        with TemporaryDirectory() as name:
            def check(**updates):
                values = dict(totals, **updates)
                log = Path(name) / "proxy.log"
                log.write_text("final metrics " + " ".join(f"{k}={v}" for k, v in values.items()))
                scaling.check_result(row, Path(name), 2, 1024, "1")

            check()
            self.assertEqual((row["attempts"], row["accepted"]), (12000, 12011))
            for invalid in (dict(closed_end_of_stream=12010), dict(c2b_bytes=0), dict(b2c_bytes=0),
                            dict(accepted=12010, closed_end_of_stream=12010), dict(connections_in_use=1)):
                with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                    check(**invalid)
            row["upstream"]["responses"] -= 1
            with self.assertRaises(ValueError):
                check()


if __name__ == "__main__":
    unittest.main()
