"""校验多核实验的轮换顺序、CPU范围和两类独立计数。"""

from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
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
        for invalid in (("--workers", "4", "4"), ("--workers", "129"), ("--concurrency", "3"),
                        ("--gateway-cpus", "4"), ("--gateway-cpus", "9"), ("--load-cpus", "6", "6")):
            with self.subTest(invalid=invalid), redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                arguments(*invalid)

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
