"""用网关本身校验压测配置，防止工具默认值和实际监听行为分离。"""

import argparse
from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from acceptance import add_gateway_arguments, check_gateway, gateway_config, gateway_options
from rolling_release import reply


class BenchmarkConfig(unittest.TestCase):
    def test_probe_rejects_incomplete_json(self):
        connection = Mock()
        response = connection.getresponse.return_value
        response.status = 200
        for payload in (b"null", b"{}", b"[]", b'{"path":"/x"}', b'{"path":"/x","backend":42}'):
            response.read.return_value = payload
            with self.subTest(payload=payload), self.assertRaises(AssertionError):
                reply(connection, "/x")
        response.read.return_value = b'{"path":"/x","backend":"a"}'
        self.assertEqual(reply(connection, "/x"), "a")

    def settings(self, *arguments, previous=False):
        parser = argparse.ArgumentParser()
        add_gateway_arguments(parser, compare=True)
        return gateway_options(parser, parser.parse_args(arguments), previous=previous)

    def test_defaults_and_overrides(self):
        for flags, old, workers, mode in [
            ([], False, 4, 1),
            (["--workers", "2"], False, 2, 0),
            (["--workers", "2", "--reuse-port", "1"], False, 2, 1),
            (["--previous-reuse-port", "0"], True, 4, 0),
            (["--previous-reuse-port", "0"], False, 4, 1),
            (["--server-option", "queue_timeout_ms=2"], False, 4, 0),
        ]:
            with self.subTest(flags=flags, old=old), tempfile.TemporaryDirectory() as folder:
                options = self.settings(*flags, previous=old)
                text = gateway_config(12345, 12346, [12347], **options)
                if options["reuse_port"] == "auto":
                    self.assertNotIn("reuse_port", text)
                conf = Path(folder, "test.conf")
                conf.write_text(text, encoding="utf-8")
                self.assertEqual(check_gateway(BINARY, conf, Path(folder, "check.log")),
                                 {"workers": workers, "reuse_port": mode})

    def test_protection_options(self):
        options = self.settings("--max-connections", "9000", "--server-option", "buffer_initial_size=4096",
                                "--server-option", "source_max_connections=128")
        text = gateway_config(12345, 12346, [12347], **options)
        for line in ("max_connections = 9000", "buffer_initial_size = 4096", "source_max_connections = 128"):
            self.assertIn(line + "\n", text)

    def test_invalid_arguments(self):
        for flags in (["--workers", "0"], ["--workers", "129"], ["--max-connections", "-1"],
                      ["--server-option", "listen_port=123"], ["--server-option", "source_rate=1\nworkers=8"],
                      ["--server-option", "source_rate=12"] * 2,
                      ["--reuse-port", "1", "--server-option", "dispatch_wait_us=1"]):
            with self.subTest(flags=flags), redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                self.settings(*flags)


if __name__ == "__main__":
    BINARY = Path(sys.argv.pop(1)).resolve()
    unittest.main()
