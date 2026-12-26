"""回环突发后端的端到端协议与时序验证。"""

from contextlib import contextmanager
import socket
import subprocess
import sys
import time
import unittest


BINARY = sys.argv.pop(1)


@contextmanager
def backend(count):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.setblocking(False)
        fd = listener.fileno()
        process = subprocess.Popen([BINARY, str(fd), str(count)], pass_fds=(fd,),
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        with process:
            try:
                yield listener.getsockname(), process
            finally:
                if process.poll() is None:
                    process.terminate()


def finish(peer, sequence):
    peer.sendall(sequence.to_bytes(8, "big"))
    peer.shutdown(socket.SHUT_WR)


class BurstPeerTest(unittest.TestCase):
    def reply(self, peer, sequence):
        received = bytearray()
        while True:
            data = peer.recv(9)
            if not data:
                break
            received.extend(data)
        self.assertEqual(received, sequence.to_bytes(8, "big"))

    def test_wait_for_eof_and_keep_other_peer_moving(self):
        with backend(2) as (address, process):
            start = time.monotonic_ns()
            with socket.create_connection(address, 2) as slow, socket.create_connection(address, 2) as fast:
                ports = [fast.getsockname()[1], slow.getsockname()[1]]
                slow.sendall(b"\0" * 4)
                finish(fast, 0)
                self.reply(fast, 0)
                slow.sendall(b"\0\0\0\1")
                slow.settimeout(0.03)
                with self.assertRaises(socket.timeout):
                    slow.recv(1)
                slow.settimeout(2)
                before_fin = time.monotonic_ns()
                slow.shutdown(socket.SHUT_WR)
                self.reply(slow, 1)
            end = time.monotonic_ns()
            out, error = process.communicate(timeout=3)
            self.assertEqual(process.returncode, 0, error)
            self.assertEqual(len(out.splitlines()), 2)
            for i, line in enumerate(out.splitlines()):
                sequence, port, opened, received, eof, reply = map(int, line.split(","))
                self.assertEqual((sequence, port), (i, ports[i]))
                self.assertTrue(start <= opened <= received <= eof <= reply <= end)
                if sequence == 1:
                    self.assertGreaterEqual(eof, before_fin)

    def test_invalid_frame(self):
        for frame in (b"x", b"z" * 9, (1).to_bytes(8, "big")):
            with self.subTest(frame=frame), backend(1) as (address, process):
                with socket.create_connection(address, 2) as peer:
                    peer.sendall(frame)
                out, _ = process.communicate(timeout=3)
                self.assertEqual(process.returncode, 1)
                self.assertEqual(out, "")

    def test_duplicate(self):
        with backend(2) as (address, process):
            with socket.create_connection(address, 2) as peer:
                finish(peer, 0)
                self.reply(peer, 0)
            with socket.create_connection(address, 2) as peer:
                finish(peer, 0)
            out, error = process.communicate(timeout=3)
            self.assertIn("duplicate", error)
            self.assertEqual(process.returncode, 1)
            self.assertEqual(out, "")


if __name__ == "__main__":
    unittest.main()
