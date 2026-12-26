"""Exercise the gateway with two real TCP endpoints on loopback."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
import errno
import hashlib
import http.client
import os
from pathlib import Path
import re
import resource
import select
import signal
import socket
import struct
import subprocess
import sys
import tempfile
from threading import Event
import time


ADDRESS = "127.0.0.1"
IO_TIMEOUT = 5
REQUEST = bytes(range(251)) * 4096
RESPONSE = bytes(range(250, -1, -1)) * 3072


def wait_until(check, message, timeout=IO_TIMEOUT):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.01)
    raise AssertionError(message)


def reserve_gateway_ports(held, admin):
    # 管理端口由调用者预先选定。先占住它，再分配数据端口和后端，防止内核重用同一编号。
    def reserve(port):
        sock = held.enter_context(socket.socket(socket.AF_INET, socket.SOCK_STREAM))
        sock.bind((ADDRESS, port))
        return sock.getsockname()[1]

    if admin:
        reserve(admin)
    return reserve(0)


@contextmanager
def gateway(binary, *, backend_backlog=socket.SOMAXCONN, prefill_backend=False, backend_listening=True,
            health_timeout_ms=100, health_interval_ms=60000, health_failure_threshold=3,
            health_success_threshold=2, health_max_in_flight=4, health_passive_threshold=None, extra_backends=(),
            backend_http_path=None, nofile_soft=None, **server_settings):
    with tempfile.TemporaryDirectory(prefix="fluxgate-lifecycle-") as directory, ExitStack() as connections:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as backend, ExitStack() as held:
            port = reserve_gateway_ports(held, server_settings.get("management_port"))
            backend.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
            backend.bind((ADDRESS, 0))
            if backend_listening:
                backend.listen(backend_backlog)
            backend.settimeout(IO_TIMEOUT)
            if prefill_backend:
                connections.enter_context(socket.create_connection(backend.getsockname(), timeout=IO_TIMEOUT))

            settings = dict(
                listen_host=ADDRESS,
                listen_port=port,
                workers=2,
                backlog=16,
                buffer_size=4096,
                idle_timeout_seconds=30,
                stats_interval_seconds=0,
                log_level="debug",
            )
            settings.update(server_settings)
            config = Path(directory, "gateway.conf")
            config.write_text(
                "[server]\n"
                + "\n".join(f"{key} = {value}" for key, value in settings.items())
                + f"\n[health_check]\ninterval_ms = {health_interval_ms}\ntimeout_ms = {health_timeout_ms}\n"
                + f"failure_threshold = {health_failure_threshold}\nsuccess_threshold = {health_success_threshold}\n"
                + f"max_in_flight = {health_max_in_flight}\n"
                + (f"passive_failure_threshold = {health_passive_threshold}\n" if health_passive_threshold is not None else "")
                + f"\n[backend test]\nhost = {ADDRESS}\nport = {backend.getsockname()[1]}\n"
                + (f"health_http_path = {backend_http_path}\n" if backend_http_path else "")
                + "".join(f"\n[backend {name}]\nhost = {ADDRESS}\nport = {backend_port}\n"
                          for name, backend_port in extra_backends),
                encoding="utf-8",
            )
            log = Path(directory, "gateway.log")
            command = [binary, "-c", str(config)]
            if nofile_soft is not None:
                #仅在子进程中调整启动软上限，exec后仍可用同一个PID检查网关。
                command = [sys.executable, "-c", """
import os, resource, sys
_, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
resource.setrlimit(resource.RLIMIT_NOFILE, (int(sys.argv[1]), hard))
os.execv(sys.argv[2], sys.argv[2:])
""", str(nofile_soft), *command]
            with log.open("wb") as output:
                # 配置生成期间保持两个端口的占用，直到即将由被测网关自行绑定。
                held.close()
                process = subprocess.Popen(
                    command,
                    stdout=output,
                    stderr=subprocess.STDOUT,
                )
                try:
                    wait_until(
                        lambda: "FluxGate listening" in log.read_text(encoding="utf-8"),
                        "gateway did not start listening",
                    )
                    if backend_listening and not prefill_backend and not backend_http_path:
                        # The initial probe is the only backend connection before the test connects.
                        probe, _ = backend.accept()
                        with probe:
                            probe.settimeout(IO_TIMEOUT)
                            assert probe.recv(1) == b"", "health probe sent unexpected data"
                    yield process, backend, port, log
                except BaseException:
                    print(log.read_text(encoding="utf-8"), file=sys.stderr)
                    raise
                finally:
                    if process.poll() is None:
                        process.terminate()
                    try:
                        process.wait(timeout=IO_TIMEOUT + 1)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                        raise
                assert process.returncode == 0, log.read_text(encoding="utf-8")


@contextmanager
def connection(backend, port):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
        client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
        client.settimeout(IO_TIMEOUT)
        client.connect((ADDRESS, port))
        upstream, _ = backend.accept()
        with upstream:
            upstream.settimeout(IO_TIMEOUT)
            for peer in (client, upstream):
                peer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 8192)
                peer.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            yield client, upstream


def transfer_and_half_close(sender, receiver, payload, *, sent_prefix=0):
    def send():
        sender.sendall(payload[sent_prefix:])
        sender.shutdown(socket.SHUT_WR)

    with ThreadPoolExecutor(max_workers=1) as threads:
        sending = threads.submit(send)
        # Delay the reader so the fixed-size proxy buffers encounter backpressure.
        time.sleep(0.025)
        received = 0
        digest = hashlib.sha256()
        while True:
            data = receiver.recv(4096)
            if not data:
                break
            received += len(data)
            assert received <= len(payload), "proxy sent more bytes than expected"
            digest.update(data)
        assert received == len(payload), f"expected {len(payload)} bytes, received {received}"
        assert digest.digest() == hashlib.sha256(payload).digest(), "stream bytes or order changed"
        sending.result(timeout=IO_TIMEOUT)


def test_client_half_close(binary):
    with gateway(binary) as (_, backend, port, _):
        with connection(backend, port) as (client, upstream):
            transfer_and_half_close(client, upstream, REQUEST)
            transfer_and_half_close(upstream, client, RESPONSE)


def test_backend_half_close(binary):
    with gateway(binary) as (_, backend, port, _):
        with connection(backend, port) as (client, upstream):
            transfer_and_half_close(upstream, client, RESPONSE)
            transfer_and_half_close(client, upstream, REQUEST)


def test_deferred_client_first(binary):
    with gateway(binary, defer_accept_seconds=1) as (_, backend, port, _):
        with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as client:
            # A completed handshake alone must not open a backend session in the startup window.
            backend.settimeout(0.05)
            try:
                premature, _ = backend.accept()
            except socket.timeout:
                pass
            else:
                premature.close()
                raise AssertionError("the gateway opened a backend before the client sent data")
            finally:
                backend.settimeout(IO_TIMEOUT)

            prefix = REQUEST[:16]
            client.sendall(prefix)
            upstream, _ = backend.accept()
            with upstream:
                upstream.settimeout(IO_TIMEOUT)
                assert upstream.recv(len(prefix), socket.MSG_WAITALL) == prefix
                transfer_and_half_close(upstream, client, RESPONSE)
                transfer_and_half_close(client, upstream, REQUEST[len(prefix):])


def test_simultaneous_half_close(binary):
    with gateway(binary) as (_, backend, port, _):
        with connection(backend, port) as (client, upstream), ThreadPoolExecutor(max_workers=2) as transfers:
            request = transfers.submit(transfer_and_half_close, client, upstream, REQUEST)
            response = transfers.submit(transfer_and_half_close, upstream, client, RESPONSE)
            request.result(timeout=2 * IO_TIMEOUT)
            response.result(timeout=2 * IO_TIMEOUT)


def test_startup_fd_table(binary):
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    for soft in (48, 96, 1024):
        if hard != resource.RLIM_INFINITY and soft > hard:
            continue
        with gateway(binary, nofile_soft=soft, max_connections=512) as (process, backend, port, log):
            assert resource.prlimit(process.pid, resource.RLIMIT_NOFILE) == (soft, hard)
            proc = Path(f"/proc/{process.pid}")
            status = (proc / "status").read_text()
            slots = int(re.search(r"^FDSize:\s+(\d+)", status, re.MULTILINE)[1])
            #内核可向上取整槽位数。启动时只有原有的signalfd仍应打开，不能遗留高位副本。
            if soft > 64:
                assert slots >= soft, (soft, slots)
            targets = list(gateway_fd_targets(process))
            assert targets.count("anon_inode:[signalfd]") == 1, targets
            assert "cannot prepare fd table" not in log.read_text(encoding="utf-8")
            with connection(backend, port) as (client, upstream):
                client.sendall(b"a")
                assert upstream.recv(1) == b"a"
                upstream.sendall(b"b")
                assert client.recv(1) == b"b"
            print(f"startup RLIMIT_NOFILE={soft}, FDSize={slots}, relay and signalfd ownership verified", flush=True)


def test_fd_reuse(binary):
    with gateway(binary) as (process, backend, port, _):
        descriptors = Path(f"/proc/{process.pid}/fd")
        baseline_count = len(list(descriptors.iterdir()))
        for index in range(12):
            request = f"request-{index}".encode("ascii")
            with connection(backend, port) as (client, upstream):
                transfer_and_half_close(client, upstream, request)
                transfer_and_half_close(upstream, client, request[::-1])
            wait_until(
                lambda: len(list(descriptors.iterdir())) == baseline_count,
                "connections were not reclaimed before descriptor reuse",
            )


def test_connection_budget_recovery(binary):
    with gateway(binary, max_connections=2, pending_per_worker=1) as (process, backend, port, log):
        descriptors = Path(f"/proc/{process.pid}/fd")
        baseline = len(list(descriptors.iterdir()))
        with connection(backend, port) as (survivor, upstream):
            with connection(backend, port):
                for _ in range(8):
                    with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as excess:
                        try:
                            assert excess.recv(1) == b"", "over-budget client unexpectedly received data"
                        except ConnectionResetError:
                            pass
                survivor.sendall(b"r")
                assert upstream.recv(1) == b"r", "overload interrupted an established connection"

            wait_until(lambda: len(list(descriptors.iterdir())) == baseline + 2,
                       "closed session did not release its descriptors")
            with connection(backend, port) as (replacement, replacement_upstream):
                replacement_upstream.sendall(b"n")
                assert replacement.recv(1) == b"n", "new connection did not recover after load dropped"

        process.terminate()
        assert process.wait(timeout=IO_TIMEOUT) == 0
        output = log.read_text(encoding="utf-8")
        assert "final metrics accepted=11 active=0 rejected=8" in output, output
        assert "rejected_budget=8 rejected_pending_queue=0" in output, output
        assert "connections_in_use=0 connection_limit=2" in output, output
        print("2 live slots, 8 budget rejections, existing traffic and new admission verified", flush=True)


def test_pending_capacity_recovery(binary):
    with gateway(binary, workers=1, max_connections=32, pending_per_worker=1) as (process, backend, port, log):
        with ExitStack() as clients:
            # Build up the kernel accept queue before Acceptor can wake the Worker.
            process.send_signal(signal.SIGSTOP)
            try:
                os.waitid(os.P_PID, process.pid, os.WSTOPPED)
                burst = [clients.enter_context(socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT))
                         for _ in range(8)]
            finally:
                process.send_signal(signal.SIGCONT)
            upstream, _ = backend.accept()
            with upstream:
                upstream.settimeout(IO_TIMEOUT)
                burst[0].sendall(b"q")
                assert upstream.recv(1) == b"q", "the first queued connection was not forwarded"
                assert burst[-1].recv(1) == b"", "the burst did not saturate the pending queue"
            for client in burst:
                client.close()

        with connection(backend, port) as (client, upstream):
            client.sendall(b"r")
            assert upstream.recv(1) == b"r", "worker queue did not recover after the burst"
        process.terminate()
        assert process.wait(timeout=IO_TIMEOUT) == 0
        output = log.read_text(encoding="utf-8")
        rejected = re.search(r"final metrics .*?rejected_budget=0 rejected_pending_queue=(\d+)", output)
        assert rejected and int(rejected.group(1)) > 0, output
        print(f"Worker pending queue rejected {rejected.group(1)} clients with global budget remaining", flush=True)


def test_fd_exhaustion_backoff(binary, reuse_port=0):
    with gateway(binary, reuse_port=reuse_port) as (process, backend, port, log):
        with connection(backend, port) as (survivor, upstream):
            # Keep the standard descriptors occupied and disallow opening any new fd.
            previous = resource.prlimit(process.pid, resource.RLIMIT_NOFILE)
            started = time.monotonic()
            resource.prlimit(process.pid, resource.RLIMIT_NOFILE, (3, previous[1]))
            try:
                with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as waiting:
                    wait_until(lambda: "accept4 resource exhaustion" in log.read_text(encoding="utf-8"),
                               "exhausted listener did not enter backoff")
                    survivor.sendall(b"s")
                    assert upstream.recv(1) == b"s", "fd exhaustion interrupted an established connection"
                    time.sleep(0.32)
                    elapsed = time.monotonic() - started
                    resource.prlimit(process.pid, resource.RLIMIT_NOFILE, previous)
                    accepted, _ = backend.accept()
                    with accepted:
                        accepted.settimeout(IO_TIMEOUT)
                        waiting.sendall(b"a")
                        assert accepted.recv(1) == b"a", "listener did not resume after restoring fd capacity"
            finally:
                resource.prlimit(process.pid, resource.RLIMIT_NOFILE, previous)

        process.terminate()
        assert process.wait(timeout=IO_TIMEOUT) == 0
        output = log.read_text(encoding="utf-8")
        final = re.search(r"final metrics .*?accept_resource_exhaustion=(\d+)", output)
        assert final, output
        attempts = int(final.group(1))
        assert 1 <= attempts <= int(elapsed / 0.1) + 2, output
        assert "connections_in_use=0" in output, output
        print(f"fd exhaustion: {attempts} failed accept calls over {elapsed:.3f} s, traffic and recovery verified",
              flush=True)


def test_connect_timeout(binary):
    with gateway(binary, backend_backlog=0, connect_timeout_ms=200, max_connections=1) as (process, backend, port, log):
        # Keep the loopback listener's single pending connection in its accept queue.
        with socket.create_connection(backend.getsockname(), timeout=IO_TIMEOUT):
            with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as client:
                started = time.monotonic()
                client.sendall(b"will not reach the backend")
                with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as excess:
                    assert excess.recv(1) == b"", "connecting session did not hold its budget"
                client.settimeout(2)
                assert client.recv(1) == b"", "expected EOF after upstream connect timeout"
                elapsed = time.monotonic() - started
        wait_until(lambda: "closed: connect_timeout" in log.read_text(encoding="utf-8"),
                   "gateway did not record a connect timeout")
        probe, _ = backend.accept()
        probe.close()
        with connection(backend, port) as (client, upstream):
            client.sendall(b"c")
            assert upstream.recv(1) == b"c", "connect timeout did not return the budget"
        process.terminate()
        assert process.wait(timeout=IO_TIMEOUT) == 0
        output = log.read_text(encoding="utf-8")
        assert "connect_failures=1 " in output and "rejected_budget=1 " in output, output
        assert "c2b_bytes=1 b2c_bytes=0 connecting=0 " in output, output
        assert "closed_connect_timeout=1 " in output, output
        assert 0.10 <= elapsed < 0.90, f"200 ms connect timeout took {elapsed:.3f} s"
        print(f"connect timeout elapsed {elapsed:.3f} s", flush=True)


def test_connect_retry(binary):
    with socket.socket() as spare:
        spare.bind((ADDRESS, 0))
        spare.listen()
        spare.settimeout(IO_TIMEOUT)
        admin = management_port()
        with gateway(binary, backend_listening=False, extra_backends=(("spare", spare.getsockname()[1]),),
                     workers=1, management_port=admin, connect_retry=1, max_connecting=1,
                     latency_sample_interval=1) as (_, primary, port, _):
            probe, _ = spare.accept()
            with probe:
                probe.settimeout(IO_TIMEOUT)
                assert probe.recv(1) == b""
            wait_until(lambda: management_get(admin, "/readyz")[0] == 200, "spare backend was not healthy")
            payload = b"retained client payload"
            with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as client:
                client.sendall(payload)
                client.shutdown(socket.SHUT_WR)
                upstream, _ = spare.accept()
                with upstream:
                    upstream.settimeout(IO_TIMEOUT)
                    assert upstream.recv(len(payload), socket.MSG_WAITALL) == payload
                    assert upstream.recv(1) == b""
                    upstream.sendall(b"retry succeeded")
                    upstream.shutdown(socket.SHUT_WR)
                    assert client.recv(15, socket.MSG_WAITALL) == b"retry succeeded"
                    assert client.recv(1) == b""

            def samples():
                return set(management_get(admin, "/metrics")[2].splitlines())

            wait_until(lambda: "fluxgate_connections_in_use 0" in samples(), "retry leaked the client's permit")
            assert "fluxgate_upstream_connect_retries_total 1" in samples()
            assert "fluxgate_upstream_connect_retry_successes_total 1" in samples()
            assert "fluxgate_backend_select_seconds_count 1" in samples()
            assert "fluxgate_upstream_connect_seconds_count 1" in samples()
            assert "fluxgate_first_response_seconds_count 1" in samples()
            assert "fluxgate_first_upstream_write_seconds_count 1" in samples()
            assert "fluxgate_forward_to_response_seconds_count 1" in samples()
            assert 'fluxgate_sessions{state="connecting"} 0' in samples()

            primary.listen()
            with connection(primary, port) as (client, upstream):
                client.sendall(b"delivered")
                assert upstream.recv(9, socket.MSG_WAITALL) == b"delivered"
                upstream.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                upstream.close()
                assert client.recv(1) == b""
            wait_until(lambda: "fluxgate_connections_in_use 0" in samples(), "closed session leaked its permit")
            assert "fluxgate_upstream_connect_retries_total 1" in samples()


def test_passive_ejection_and_recovery(binary):
    with socket.socket() as spare:
        spare.bind((ADDRESS, 0))
        spare.listen()
        spare.settimeout(IO_TIMEOUT)
        admin = management_port()
        with gateway(binary, backend_listening=False, extra_backends=(("spare", spare.getsockname()[1]),),
                     workers=1, management_port=admin, connect_retry=1, health_passive_threshold=2,
                     health_interval_ms=800, health_failure_threshold=10) as (_, primary, port, _):
            probe, _ = spare.accept()
            with probe:
                probe.settimeout(IO_TIMEOUT)
                assert probe.recv(1) == b""
            wait_until(lambda: management_get(admin, "/readyz")[0] == 200, "spare backend was not healthy")
            for _ in range(4):
                with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as client:
                    client.sendall(b"request")
                    while True:
                        upstream, _ = spare.accept()
                        with upstream:
                            upstream.settimeout(IO_TIMEOUT)
                            request = upstream.recv(7, socket.MSG_WAITALL)
                            if request:
                                assert request == b"request"
                                upstream.sendall(b"response")
                                break
                    assert client.recv(8, socket.MSG_WAITALL) == b"response"

            def samples():
                return set(management_get(admin, "/metrics")[2].splitlines())

            assert 'fluxgate_backend_passive_ejections_total{backend="test"} 1' in samples()
            assert "fluxgate_upstream_connect_failures_total 2" in samples()
            assert "fluxgate_upstream_connect_retry_successes_total 2" in samples()
            assert 'fluxgate_backend_healthy{backend="test"} 0' in samples()
            primary.listen()
            wait_until(lambda: 'fluxgate_backend_healthy{backend="test"} 1' in samples(),
                       "backend did not recover through active probes")


def test_http_health_probe(binary):
    admin = management_port()
    with gateway(binary, management_port=admin, backend_http_path="/readyz",
                 health_interval_ms=400, health_timeout_ms=180,
                 health_failure_threshold=1, health_success_threshold=2) as (_, backend, _, _):
        def state():
            return management_get(admin, "/readyz")[0]

        def serve_status(status):
            probe, _ = backend.accept()
            with probe:
                probe.settimeout(IO_TIMEOUT)
                headers = bytearray()
                while not headers.endswith(b"\r\n\r\n"):
                    chunk = probe.recv(1024)
                    assert chunk, "probe closed before sending its headers"
                    headers.extend(chunk)
                assert headers.startswith(b"GET /readyz HTTP/1.1\r\n")
                if status is None:
                    assert probe.recv(1) == b"", "unresponsive probe did not time out"
                else:
                    probe.sendall(b"HTTP/1.1 ")
                    probe.sendall(status + b"\r\nContent-Length: 0\r\n\r\n")

        assert state() == 503
        serve_status(b"503 Unavailable")
        serve_status(b"200 OK")
        assert state() == 503
        serve_status(b"200 OK")
        wait_until(lambda: state() == 200, "two HTTP health successes did not enable routing")
        serve_status(None)
        wait_until(lambda: state() == 503, "an accepting but unresponsive HTTP backend remained healthy")
        serve_status(b"200 OK")
        serve_status(b"200 OK")
        wait_until(lambda: state() == 200, "HTTP backend did not recover")


def check_worker_names(process, workers):
    expected = sorted(f"fg-worker-{index}" for index in range(workers))

    def names_ready():
        try:
            names = [path.read_text().strip() for path in Path(f"/proc/{process.pid}/task").glob("*/comm")]
        except FileNotFoundError:
            # 管理线程可能刚好退出，下一轮重新获取线程清单。
            return False
        return sorted(name for name in names if name.startswith("fg-worker-")) == expected

    wait_until(names_ready, "missing or duplicate worker names")


def test_worker_dispatch_under_idle_skew(binary):
    # 按批轮转只适用于单监听，显式覆盖四Worker默认值。
    with gateway(binary, workers=4, reuse_port=0) as (process, backend, port, log), ExitStack() as connections:
        check_worker_names(process, 4)
        def open_session():
            client, upstream = connections.enter_context(connection(backend, port))
            client_port = client.getsockname()[1]
            registration = re.compile(rf"worker=(\d+) session=(\d+) client=127\.0\.0\.1:{client_port} backend=")
            match = wait_until(lambda: registration.search(log.read_text(encoding="utf-8")),
                               "admitted session did not register with a worker")
            return client, upstream, int(match[1]), int(match[2])

        idle_sessions = [open_session() for _ in range(64)]
        assert sorted(entry[2] for entry in idle_sessions) == [index for index in range(4) for _ in range(16)]
        for client, upstream, worker, session in idle_sessions:
            if worker == 0:
                client.close()
                upstream.close()
                marker = f"worker=0 session={session} closed:"
                wait_until(lambda: marker in log.read_text(encoding="utf-8"),
                           "session did not leave worker 0")

        assigned_workers = [open_session()[2] for _ in range(32)]
        counts = [assigned_workers.count(index) for index in range(4)]
        assert max(counts) <= 16, f"new connections exceeded the worker batch: {counts}"


def test_idle_timeout(binary):
    admin = management_port()
    with gateway(binary, idle_timeout_seconds=1, workers=1, management_port=admin,
                 latency_sample_interval=1024) as (process, backend, port, log):
        descriptors = Path(f"/proc/{process.pid}/fd")
        baseline_count = len(list(descriptors.iterdir()))
        with connection(backend, port) as (client, _):
            started = time.monotonic()
            client.settimeout(3)
            assert client.recv(1) == b"", "expected EOF after idle timeout"
            elapsed = time.monotonic() - started
        wait_until(lambda: len(list(descriptors.iterdir())) == baseline_count,
                   "idle timeout left descriptors open")
        assert "closed: idle_timeout" in log.read_text(encoding="utf-8")
        assert 0.7 <= elapsed < 1.8, f"one-second idle timeout took {elapsed:.3f} s"
        # 即使本条连接未抽中，低频超时处理仍按整批计数，不能乘以抽样间隔。
        status, _, text = management_get(admin, "/metrics")
        assert status == 200
        data = dict(line.rsplit(" ", 1) for line in text.splitlines() if not line.startswith("#"))
        prefix = "fluxgate_worker_timeout_"
        label = '{worker="0"}'
        assert int(data[prefix + "examined_total" + label]) >= 1
        assert int(data[prefix + "expired_total" + label]) == 1
        count = int(data[prefix + "seconds_count" + label])
        assert count >= 1 and float(data[prefix + "seconds_sum" + label]) > 0
        buckets = [int(value) for key, value in data.items() if key.startswith(prefix + "seconds_bucket{")]
        assert len(buckets) == 21 and buckets == sorted(buckets) and buckets[-1] == count
        print(f"idle timeout elapsed {elapsed:.3f} s", flush=True)


def gateway_fd_targets(process):
    #健康探测可能在列出fd之后、读取链接之前释放Socket。
    for descriptor in Path(f"/proc/{process.pid}/fd").iterdir():
        try:
            yield os.readlink(descriptor)
        except FileNotFoundError:
            continue


def gateway_socket_count(process):
    return sum(target.startswith("socket:") for target in gateway_fd_targets(process))


def test_parallel_health_probe(binary):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as refused:
        refused.bind((ADDRESS, 0))
        with gateway(binary, backend_backlog=0, prefill_backend=True, health_timeout_ms=2000,
                     health_interval_ms=3000, health_failure_threshold=1, health_max_in_flight=2,
                     health_success_threshold=1,
                     extra_backends=(("refused", refused.getsockname()[1]),)) as (process, _, _, log):
            wait_until(lambda: "backend refused (" in log.read_text(encoding="utf-8"),
                       "a pending two-second probe blocked detection of a refused backend", timeout=1)
            output = log.read_text(encoding="utf-8")
            assert re.search(r"backend refused .* changed state to UNHEALTHY", output), output
            assert "backend test (" not in output, output
            assert gateway_socket_count(process) >= 2, "expected the slow probe to remain in flight"
            print("refused backend became unhealthy while the two-second probe was pending", flush=True)
            refused.listen()
            refused.settimeout(IO_TIMEOUT)
            probe, _ = refused.accept()
            with probe:
                probe.settimeout(IO_TIMEOUT)
                assert probe.recv(1) == b"", "recovery probe did not close cleanly"
            wait_until(lambda: re.search(r"backend refused .* changed state to HEALTHY",
                                        log.read_text(encoding="utf-8")),
                       "backend did not recover after it started listening", timeout=1)


def test_health_probe_budget_and_rotation(binary):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as second_slow, \
            socket.socket(socket.AF_INET, socket.SOCK_STREAM) as fast:
        second_slow.bind((ADDRESS, 0))
        second_slow.listen(0)
        fast.bind((ADDRESS, 0))
        fast.listen()
        fast.settimeout(IO_TIMEOUT)
        with socket.create_connection(second_slow.getsockname(), timeout=IO_TIMEOUT):
            extras = (("second_slow", second_slow.getsockname()[1]), ("next_round", fast.getsockname()[1]))
            started = time.monotonic()
            with gateway(binary, backend_backlog=0, prefill_backend=True, health_timeout_ms=400,
                         health_interval_ms=700, health_failure_threshold=1, health_max_in_flight=2,
                         extra_backends=extras) as (process, _, _, log):
                wait_until(lambda: gateway_socket_count(process) == 3,
                           "expected two probes in flight with the listener present", timeout=0.35)
                assert not select.select([fast], [], [], 0)[0], "health probe concurrency limit was exceeded"
                probe, _ = fast.accept()
                elapsed = time.monotonic() - started
                with probe:
                    probe.settimeout(IO_TIMEOUT)
                    assert probe.recv(1) == b"", "health probe did not close after connecting"
                output = log.read_text(encoding="utf-8")
                assert re.search(r"backend test .* changed state to UNHEALTHY", output), output
                assert re.search(r"backend second_slow .* changed state to UNHEALTHY", output), output
                assert elapsed >= 0.55, f"third probe started inside the exhausted round at {elapsed:.3f} s"
                print(f"2 in-flight probes; deferred backend reached in the next round at {elapsed:.3f} s",
                      flush=True)


def test_stop_with_pending_probe(binary):
    with gateway(binary, backend_backlog=0, prefill_backend=True,
                 health_timeout_ms=4000, stats_interval_seconds=60) as (process, _, _, _):
        wait_until(lambda: gateway_socket_count(process) >= 2,
                   "the initial health probe did not start", timeout=2)
        started = time.monotonic()
        process.terminate()
        assert process.wait(timeout=1.6) == 0
        print(f"stop during four-second health probe took {time.monotonic() - started:.3f} s", flush=True)


def test_graceful_shutdown(binary):
    with gateway(binary, shutdown_timeout_ms=2500) as (process, backend, port, log):
        with connection(backend, port) as (client, upstream):
            client_prefix = 8192
            backend_prefix = 2048
            client.sendall(REQUEST[:client_prefix])
            upstream.sendall(RESPONSE[:backend_prefix])
            started = time.monotonic()
            process.terminate()

            wait_until(lambda: "shutdown requested drain_timeout_ms=2500" in log.read_text(encoding="utf-8"),
                       "gateway did not begin draining", timeout=1)
            try:
                with socket.create_connection((ADDRESS, port), timeout=0.5):
                    raise AssertionError("listener accepted a new connection after shutdown started")
            except ConnectionRefusedError:
                pass

            transfer_and_half_close(client, upstream, REQUEST, sent_prefix=client_prefix)
            transfer_and_half_close(upstream, client, RESPONSE, sent_prefix=backend_prefix)
            assert process.wait(timeout=2.5) == 0
            elapsed = time.monotonic() - started
        output = log.read_text(encoding="utf-8")
        assert "drain deadline reached" not in output, output
        assert "final metrics accepted=1 active=0 rejected=0" in output, output
        assert elapsed < 2.5, f"drained connections took {elapsed:.3f} s to exit"
        print(f"SIGTERM drained {len(REQUEST)} and {len(RESPONSE)} bytes in {elapsed:.3f} s", flush=True)


def test_shutdown_deadline(binary, reuse_port=0):
    # 单监听17条足以跨派发批次，多监听由内核分配，验证全部会话均在截止时间回收。
    connection_count = 64 if reuse_port else 17
    for timeout_ms in (300, 0):
        with gateway(binary, shutdown_timeout_ms=timeout_ms, reuse_port=reuse_port) as (process, backend, port, log):
            with ExitStack() as sockets:
                peers = []
                for _ in range(connection_count):
                    client, upstream = sockets.enter_context(connection(backend, port))
                    client.sendall(b"x")
                    assert upstream.recv(1) == b"x", "connection was not established before shutdown"
                    peers.extend((client, upstream))

                started = time.monotonic()
                process.send_signal(signal.SIGINT)
                for peer in peers:
                    peer.settimeout(1.5)
                    assert peer.recv(1) == b"", "forced shutdown left a socket open"
                assert process.wait(timeout=1.5) == 0
                elapsed = time.monotonic() - started
            output = log.read_text(encoding="utf-8")
            forced_sessions = list(map(int, re.findall(r"drain deadline reached forced_sessions=(\d+)", output)))
            if not reuse_port:
                assert len(forced_sessions) == 2 and min(forced_sessions) > 0, output
            assert sum(forced_sessions) == connection_count, output
            assert f"final metrics accepted={connection_count} active=0 rejected=0" in output, output
            seconds = timeout_ms / 1000
            assert seconds * 0.8 <= elapsed < seconds + 1.0, f"{timeout_ms} ms deadline took {elapsed:.3f} s"
            print(f"SIGINT closed both workers' sessions at {timeout_ms} ms deadline in {elapsed:.3f} s", flush=True)


def management_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as reservation:
        reservation.bind((ADDRESS, 0))
        return reservation.getsockname()[1]


def management_get(port, path):
    client = http.client.HTTPConnection(ADDRESS, port, timeout=IO_TIMEOUT)
    try:
        client.request("GET", path)
        reply = client.getresponse()
        return reply.status, reply.getheader("Content-Type"), reply.read().decode("utf-8")
    finally:
        client.close()


def test_gateway_port_reservations(_binary):
    admin = management_port()
    with ExitStack() as held, socket.socket() as backend:
        data_port = reserve_gateway_ports(held, admin)
        backend.bind((ADDRESS, 0))
        assert len({data_port, admin, backend.getsockname()[1]}) == 3
        # 不靠随机碰撞触发回归。启动前，管理与业务端口均应拒绝第二次绑定。
        for port in (admin, data_port):
            with socket.socket() as other:
                try:
                    other.bind((ADDRESS, port))
                except OSError as error:
                    if error.errno != errno.EADDRINUSE:
                        raise
                else:
                    raise AssertionError(f"test port {port} was released before gateway startup")


def test_listener_configuration(binary):
    with tempfile.TemporaryDirectory(prefix="fluxgate-listener-") as directory, socket.socket() as reserved:
        reserved.bind((ADDRESS, 0))
        reserved.listen()
        port = reserved.getsockname()[1]
        configuration = Path(directory, "gateway.conf")
        cases = [(ADDRESS, port, True), ("0.0.0.0", port, True), ("127.1", port, True),
                 ("127.0.0.2", port, False), (ADDRESS, 0, False)]
        try:
            with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as ipv6:
                v6_only = bool(ipv6.getsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY))
        except OSError as error:
            if error.errno not in (errno.EAFNOSUPPORT, errno.EPROTONOSUPPORT):
                raise
        else:
            cases.extend([("::1", port, False), ("::", port, not v6_only)])
            if not v6_only:
                cases.extend([("::ffff:127.0.0.1", port, True), ("::ffff:127.0.0.2", port, False)])

        def run(host, admin, *options):
            configuration.write_text(f"[server]\nlisten_host={host}\nlisten_port={port}\nmanagement_port={admin}\n"
                                     f"[backend test]\nhost={ADDRESS}\nport=19001\n", encoding="utf-8")
            return subprocess.run([binary, *options, "-c", str(configuration)], text=True, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, timeout=IO_TIMEOUT)

        for host, admin, conflict in cases:
            result = run(host, admin, "--check")
            assert (result.returncode != 0) == conflict, (host, admin, result.stdout)
            if conflict:
                assert "management_port conflicts with the data listener" in result.stdout, result.stdout
        startup = run(ADDRESS, port)
        assert startup.returncode != 0 and "management_port conflicts with the data listener" in startup.stdout


def limit_count(admin, reason, observed=False):
    status, _, body = management_get(admin, "/metrics")
    assert status == 200
    metric = "admission_observed" if observed else "connections_rejected"
    key = f'fluxgate_{metric}_total{{reason="{reason}"}}'
    return int(dict(line.rsplit(" ", 1) for line in body.splitlines() if not line.startswith("#"))[key])


def test_global_rate(binary):
    for observe in (0, 1):
        admin = management_port()
        with gateway(binary, admission_rate=1, admission_burst=1, admission_observe_only=observe,
                     management_port=admin) as (_, backend, port, _):
            with connection(backend, port) as (client, upstream):
                with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as extra:
                    if observe:
                        with backend.accept()[0] as second:
                            second.sendall(b"x")
                            assert extra.recv(1) == b"x"
                    else:
                        assert extra.recv(1) == b""
                upstream.sendall(b"s")
                assert client.recv(1) == b"s"
                assert limit_count(admin, "global_rate") == 1 - observe
                assert limit_count(admin, "global_rate", True) == observe


def test_source_rate(binary):
    admin = management_port()
    with gateway(binary, source_rate=1, source_table_capacity=2, management_port=admin) as (_, backend, port, _):
        with connection(backend, port) as (client, upstream):
            with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as extra:
                assert extra.recv(1) == b""
            assert limit_count(admin, "source_rate") == 1
            with socket.create_connection((ADDRESS, port), IO_TIMEOUT, ("127.0.0.2", 0)) as second:
                with backend.accept()[0] as peer:
                    peer.sendall(b"x")
                    assert second.recv(1) == b"x"
            with socket.create_connection((ADDRESS, port), IO_TIMEOUT, ("127.0.0.3", 0)) as third:
                assert third.recv(1) == b""
            assert limit_count(admin, "source_table") == 1
            upstream.sendall(b"s")
            assert client.recv(1) == b"s"


def test_source_limit(binary):
    for observe in (0, 1):
        admin = management_port()
        with gateway(binary, source_max_connections=1, source_table_capacity=1, source_idle_seconds=1,
                     management_port=admin, admission_observe_only=observe) as (_, backend, port, _):
            with connection(backend, port) as (client, upstream):
                if not observe:
                    time.sleep(1.05)  # 即使超过空闲期限，仍在转发的来源也不能被清除。
                with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as extra:
                    if observe:
                        with backend.accept()[0] as peer:
                            peer.sendall(b"e")
                            assert extra.recv(1) == b"e"
                    else:
                        assert extra.recv(1) == b""
                assert limit_count(admin, "source_limit") == 1 - observe
                assert limit_count(admin, "source_limit", True) == observe
                upstream.sendall(b"s")
                assert client.recv(1) == b"s"
            wait_until(lambda: "fluxgate_connections_in_use 0" in management_get(admin, "/metrics")[2],
                       "source client was not released")
            with connection(backend, port) as (client, upstream):
                upstream.sendall(b"r")
                assert client.recv(1) == b"r"


def test_source_observation(binary):
    admin = management_port()
    with gateway(binary, source_max_connections=1, admission_observe_only=1,
                 management_port=admin) as (_, backend, port, _):
        with ExitStack() as held:
            with connection(backend, port):
                client, upstream = held.enter_context(connection(backend, port))
                assert limit_count(admin, "source_limit", True) == 1
            # 先关闭额度内的连接，超额但放行的连接仍应占用来源额度。
            wait_until(lambda: "fluxgate_connections_in_use 1" in management_get(admin, "/metrics")[2],
                       "first client was not released")
            with connection(backend, port):
                assert limit_count(admin, "source_limit", True) == 2
                assert limit_count(admin, "source_limit") == 0
            upstream.sendall(b"s")
            assert client.recv(1) == b"s"


def test_connecting_limit(binary):
    for observe in (0, 1):
        admin = management_port()
        with gateway(binary, backend_backlog=0, connect_timeout_ms=400, max_connecting=1,
                     admission_observe_only=observe, management_port=admin) as (_, backend, port, _):
            # 双Worker每批16条。让慢建连和超额请求分属第16和第17条派发。
            for _ in range(15):
                with connection(backend, port) as (client, upstream):
                    upstream.sendall(b"p")
                    assert client.recv(1) == b"p"
            with socket.create_connection(backend.getsockname(), timeout=IO_TIMEOUT):
                with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as slow:
                    wait_until(lambda: 'fluxgate_sessions{state="connecting"} 1' in management_get(admin, "/metrics")[2],
                               "slow connect did not start")
                    with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as extra:
                        wait_until(lambda: limit_count(admin, "connecting_limit", observe) == 1,
                                   "in-flight limit not counted")
                        assert extra.recv(1) == b""
                        assert slow.recv(1) == b""
            backend.accept()[0].close()
            with connection(backend, port) as (client, upstream):
                upstream.sendall(b"r")
                assert client.recv(1) == b"r"
            assert limit_count(admin, "connecting_limit") == 1 - observe


def test_warning_recovery(binary):
    admin = management_port()
    with gateway(binary, backend_listening=False, workers=1, management_port=admin, health_interval_ms=300,
                 health_failure_threshold=1, health_success_threshold=1, warning_interval_ms=10000) as (
            process, backend, port, log):
        def failures():
            return limit_count(admin, "no_healthy_backend")

        def reject():
            with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as client:
                assert client.recv(1) == b""

        # 等待首次探测明确摘除，不能仅根据启动阶段的503推断已经摘除。
        wait_until(lambda: "changed state to UNHEALTHY" in log.read_text(encoding="utf-8"), "no failed health probe")
        for _ in range(20):
            reject()
        assert failures() == 20
        assert management_get(admin, "/livez")[0] == 200 and management_get(admin, "/readyz")[0] == 503
        assert log.read_text(encoding="utf-8").count("reason=no_healthy_backend ") == 1
        backend.listen()
        wait_until(lambda: management_get(admin, "/readyz")[0] == 200, "backend did not recover")
        with backend.accept()[0] as probe:
            probe.settimeout(IO_TIMEOUT)
            assert probe.recv(1) == b""
        with connection(backend, port) as (client, upstream):
            upstream.sendall(b"r")
            assert client.recv(1) == b"r"
        assert "reason=no_healthy_backend state=recovered total=20 suppressed=19" in log.read_text(encoding="utf-8")
        backend.close()
        wait_until(lambda: management_get(admin, "/readyz")[0] == 503, "backend remained healthy")
        reject()
        reject()
        assert failures() == 22
        process.terminate()
        assert process.wait(timeout=IO_TIMEOUT) == 0
        assert "reason=no_healthy_backend state=stopped total=2 suppressed=1" in log.read_text(encoding="utf-8")


def test_listener_mode_selection(binary):
    cases = (("", 1), ("workers=2", 0), ("workers=8", 0), ("reuse_port=auto\nworkers=4", 1),
             ("workers=4\nreuse_port=0", 0), ("workers=2\nreuse_port=1", 1),
             ("queue_timeout_ms=10\nworkers=4", 0), ("workers=4\ndispatch_wait_us=10", 0))
    with tempfile.TemporaryDirectory(prefix="fluxgate-listener-mode-") as directory:
        config = Path(directory, "mode.conf")
        for settings, expected in cases:
            config.write_text(f"[server]\n{settings}\n[backend test]\nhost={ADDRESS}\nport=9001\n", encoding="utf-8")
            result = subprocess.run([binary, "--check", "-c", str(config)], check=True,
                                    text=True, stdout=subprocess.PIPE, timeout=IO_TIMEOUT)
            assert f"reuse_port={expected}" in result.stdout, (settings, result.stdout)


def test_reuse_port(binary):
    admin = management_port()
    # 同一来源使用不同临时端口。保持租约不释放，核对跨监听共享的上限。
    with gateway(binary, workers=4, management_port=admin, latency_sample_interval=1,
                 source_max_connections=64, source_table_capacity=1, shutdown_timeout_ms=2000,
                 log_level="info") as (process, backend, port, log):
        check_worker_names(process, 4)
        with ExitStack() as held:
            peers = [held.enter_context(connection(backend, port)) for _ in range(64)]
            for client, upstream in peers:
                client.sendall(b"x")
                assert upstream.recv(1) == b"x"
            # 后端收到最后一个字节时，工作线程可能还未发布本次成功发送的计数。
            wait_until(lambda: "fluxgate_first_upstream_write_seconds_count 64\n" in
                       management_get(admin, "/metrics")[2], "missing first upstream writes")
            status, _, body = management_get(admin, "/metrics")
            assert status == 200
            data = dict(line.rsplit(" ", 1) for line in body.splitlines() if line.startswith("fluxgate_"))
            admitted = [int(data[f'fluxgate_worker_admitted_total{{worker="{i}"}}']) for i in range(4)]
            assert min(admitted) > 0 and sum(admitted) == 64, admitted

            def listener_total(values, counter):
                return sum(int(values[f'fluxgate_worker_listener_{counter}_total{{worker="{i}"}}'])
                           for i in range(4))

            batches = listener_total(data, "batches")
            assert batches >= 4 and listener_total(data, "attempts") == 64
            assert listener_total(data, "full_batches") <= batches
            assert int(data["fluxgate_listener_delay_seconds_count"]) == batches
            assert int(data["fluxgate_listener_work_seconds_count"]) == batches
            assert int(data["fluxgate_ready_io_seconds_count"]) > 0
            assert data["fluxgate_queue_wait_seconds_count"] == "0"
            assert data["fluxgate_backend_select_seconds_count"] == "64"
            assert data["fluxgate_first_upstream_write_seconds_count"] == "64"
            assert data["fluxgate_forward_to_response_seconds_count"] == "0"
            with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as extra:
                assert extra.recv(1) == b"", "source quota was split across listeners"
            assert limit_count(admin, "source_limit") == 1
            # 来源限额拒绝也消耗一次批次额度，但不能增加实际接管数。
            def rejected_batch():
                updated = dict(line.rsplit(" ", 1) for line in management_get(admin, "/metrics")[2].splitlines()
                               if line.startswith("fluxgate_"))
                return updated if listener_total(updated, "attempts") == 65 else None

            # 拒绝关闭套接字早于批尾发布，等待工作线程完成本批再读接管数。
            updated = wait_until(rejected_batch, "rejected admission was not counted")
            assert sum(int(updated[f'fluxgate_worker_admitted_total{{worker="{i}"}}']) for i in range(4)) == 64

            config = log.with_name("gateway.conf")
            original = config.read_text(encoding="utf-8")
            config.write_text(original.replace("workers = 4", "workers = 4\nreuse_port = 0") + "draining=true\n",
                              encoding="utf-8")
            process.send_signal(signal.SIGHUP)
            wait_until(lambda: "reload cannot change server" in log.read_text(encoding="utf-8"),
                       "listener mode changed on reload")
            assert "fluxgate_routing_generation 1\n" in management_get(admin, "/metrics")[2]

            started = time.monotonic()
            process.terminate()
            wait_until(lambda: "shutdown requested" in log.read_text(encoding="utf-8"), "missing drain start")
            try:
                with socket.create_connection((ADDRESS, port), timeout=0.5):
                    raise AssertionError("listener remained open during drain")
            except ConnectionRefusedError:
                pass
            # 每个Worker都要能在停听后继续转发已有连接。
            for client, upstream in peers:
                upstream.sendall(b"x")
                assert client.recv(1) == b"x"
        assert process.wait(timeout=2) == 0 and time.monotonic() - started < 2
        output = log.read_text(encoding="utf-8")
        assert "drain deadline reached" not in output and "connections_in_use=0 " in output, output


def test_admission_settings(binary):
    invalid = ("reuse_port=2", "reuse_port=1\nqueue_timeout_ms=10", "reuse_port=1\ndispatch_wait_us=5",
               "session_cache_per_worker=4097", "admission_rate=-1", "admission_burst=2", "admission_observe_only=2",
               "source_burst=1", "source_rate=1\nsource_burst=3\nsource_idle_seconds=2",
               "source_max_connections=1000001", "source_table_capacity=0", "source_idle_seconds=0",
               "max_connecting=-1", "queue_timeout_ms=60001", "warning_interval_ms=-1",
               "dispatch_wait_us=-1", "dispatch_wait_us=60000001", "adaptive_batch=2",
               "buffer_initial_size=1", "buffer_initial_size=8192\nbuffer_size=4096",
               "buffer_budget_bytes=-1", "buffer_budget_bytes=8191\nbuffer_initial_size=4096")
    with tempfile.TemporaryDirectory(prefix="fluxgate-limits-") as directory:
        config = Path(directory, "gateway.conf")
        for settings in invalid:
            config.write_text(f"[server]\n{settings}\n[backend node]\nhost={ADDRESS}\nport=9001\n", encoding="utf-8")
            check = subprocess.run([binary, "--check", "-c", str(config)], timeout=IO_TIMEOUT,
                                   text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            assert check.returncode != 0 and settings.split("=")[0] in check.stdout, (settings, check.stdout)

    admin = management_port()
    with gateway(binary, source_max_connections=1, management_port=admin) as (process, backend, port, log):
        with connection(backend, port) as (client, upstream):
            # 同时变更启动参数和后端，不能部分应用，也不能清空已占用的来源额度。
            config = log.with_name("gateway.conf")
            updated = config.read_text(encoding="utf-8").replace("source_max_connections = 1",
                                                                "source_max_connections = 2")
            config.write_text(updated + "draining=true\n", encoding="utf-8")
            process.send_signal(signal.SIGHUP)
            wait_until(lambda: "reload cannot change server" in log.read_text(encoding="utf-8"),
                       "admission settings changed on reload")
            assert "fluxgate_routing_generation 1" in management_get(admin, "/metrics")[2]
            with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as extra:
                assert extra.recv(1) == b""
            assert limit_count(admin, "source_limit") == 1
            upstream.sendall(b"s")
            assert client.recv(1) == b"s"


def memory_metrics(admin):
    status, _, data = management_get(admin, "/metrics")
    assert status == 200
    return {k: int(v) for k, v in (line.rsplit(" ", 1) for line in data.splitlines()
                                   if line.startswith(("fluxgate_session_", "fluxgate_buffer_")))}


def test_memory_metrics(binary):
    admin = management_port()
    with gateway(binary, workers=2, management_port=admin) as (_, backend, port, _):
        with ExitStack() as stack:
            for _ in range(17):
                client, upstream = stack.enter_context(connection(backend, port))
                upstream.sendall(b"x")
                assert client.recv(1) == b"x"
            snapshot = memory_metrics(admin)
            assert snapshot["fluxgate_session_allocations_total"] == 17
            assert snapshot["fluxgate_buffer_allocations_total"] == 34
            assert snapshot["fluxgate_buffer_bytes"] == 34 * 4096
        wait_until(lambda: memory_metrics(admin)["fluxgate_buffer_bytes"] == 0, "buffer capacity leaked")
        assert memory_metrics(admin)["fluxgate_buffer_allocations_total"] == 34


def test_session_pool(binary):
    admin = management_port()
    with gateway(binary, workers=1, management_port=admin, session_cache_per_worker=1,
                 source_max_connections=2, max_connections=2) as (_, backend, port, _):
        for cycle in range(8):
            with ExitStack() as stack:
                peers = [stack.enter_context(connection(backend, port)) for _ in range(2)]
                for index, (client, upstream) in enumerate(peers):
                    frame = bytes([cycle, index])
                    client.sendall(frame)
                    client.shutdown(socket.SHUT_WR)
                    assert upstream.recv(2, socket.MSG_WAITALL) == frame and upstream.recv(1) == b""
                    upstream.sendall(frame[::-1])
                    upstream.shutdown(socket.SHUT_WR)
                    assert client.recv(2, socket.MSG_WAITALL) == frame[::-1] and client.recv(1) == b""
            wait_until(lambda: "fluxgate_connections_in_use 0\n" in management_get(admin, "/metrics")[2],
                       "session permits not released")
            counters = memory_metrics(admin)
            assert counters["fluxgate_session_cached"] == 1 and counters["fluxgate_buffer_bytes"] == 0
            assert counters["fluxgate_session_reuses_total"] == cycle
            assert counters["fluxgate_session_allocations_total"] == cycle + 2


def test_exact_buffer_fill(binary):
    admin = management_port()
    with gateway(binary, workers=1, management_port=admin, buffer_initial_size=4096,
                 buffer_size=65536, buffer_budget_bytes=24576) as (_, backend, port, _):
        with connection(backend, port) as (client, upstream):
            frame = bytes(range(256)) * 16
            client.sendall(frame)
            with upstream.makefile("rb") as stream:
                assert stream.read(len(frame)) == frame
            snapshot = memory_metrics(admin)
            assert snapshot["fluxgate_buffer_bytes"] == 8192
            assert snapshot["fluxgate_buffer_allocations_total"] == 2
            with connection(backend, port) as (other, target):
                target.sendall(b"x")
                assert other.recv(1) == b"x"
                assert limit_count(admin, "buffer_budget") == 0
            transfer_and_half_close(upstream, client, frame)
            transfer_and_half_close(client, upstream, frame)


def test_tiered_buffer(binary):
    admin = management_port()
    with gateway(binary, management_port=admin, buffer_initial_size=4096, buffer_size=65536) as (_, backend, port, _):
        with connection(backend, port) as (client, upstream):
            upstream.sendall(b"t")
            assert client.recv(1) == b"t"
            assert memory_metrics(admin)["fluxgate_buffer_bytes"] == 8192
            transfer_and_half_close(client, upstream, REQUEST)
            transfer_and_half_close(upstream, client, RESPONSE)
        wait_until(lambda: memory_metrics(admin)["fluxgate_buffer_bytes"] == 0, "tiered buffers retained")
        assert memory_metrics(admin)["fluxgate_buffer_allocations_total"] > 2


def test_buffer_shrink(binary):
    admin = management_port()
    with gateway(binary, management_port=admin, buffer_initial_size=4096, buffer_size=65536) as (_, backend, port, _):
        with connection(backend, port) as (client, upstream):
            frame = bytes(range(256)) * 256
            client.sendall(frame)
            # 带超时的套接字可能只返回部分数据，按完整帧长度循环核对。
            received = bytearray()
            while len(received) < len(frame):
                chunk = upstream.recv(len(frame) - len(received))
                assert chunk, "early EOF before the large frame was complete"
                received.extend(chunk)
            assert received == frame
            assert memory_metrics(admin)["fluxgate_buffer_bytes"] > 8192
            for i in range(8):
                client.sendall(bytes([i]))
                assert upstream.recv(1) == bytes([i])
            wait_until(lambda: memory_metrics(admin)["fluxgate_buffer_bytes"] == 8192, "large buffer retained")
            transfer_and_half_close(client, upstream, b"tail")
            transfer_and_half_close(upstream, client, b"reply")


def test_buffer_budget(binary):
    admin = management_port()
    with gateway(binary, workers=2, management_port=admin, buffer_initial_size=4096, buffer_size=65536,
                 admission_observe_only=1, buffer_budget_bytes=8192) as (_, backend, port, _):
        # 第16条与第17条落到不同Worker，观察模式下也必须共用硬额度。
        for _ in range(15):
            with connection(backend, port) as (client, upstream):
                upstream.sendall(b"q")
                assert client.recv(1) == b"q"
            wait_until(lambda: memory_metrics(admin)["fluxgate_buffer_bytes"] == 0, "old buffer not released")
        with connection(backend, port) as (client, upstream):
            upstream.sendall(b"r")
            assert client.recv(1) == b"r"
            with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as extra:
                assert extra.recv(1) == b""
            assert limit_count(admin, "buffer_budget") == 1
            transfer_and_half_close(client, upstream, REQUEST)
            transfer_and_half_close(upstream, client, RESPONSE)
        wait_until(lambda: "fluxgate_connections_in_use 0\n" in management_get(admin, "/metrics")[2],
                   "buffer budget held after disconnect")
        counters = memory_metrics(admin)
        assert counters["fluxgate_buffer_resize_denied_total"] > 0
        assert counters["fluxgate_buffer_allocations_total"] == 32
        with connection(backend, port) as (client, upstream):
            upstream.sendall(b"s")
            assert client.recv(1) == b"s"


def test_memory_reload(binary):
    admin = management_port()
    with gateway(binary, management_port=admin, buffer_size=65536, buffer_initial_size=4096,
                 session_cache_per_worker=1, buffer_budget_bytes=131072, dispatch_wait_us=500,
                 adaptive_batch=1) as (process, backend, port, log):
        config = log.with_name("gateway.conf")
        original = config.read_text(encoding="utf-8")
        changes = (("session_cache_per_worker", 1, 2), ("buffer_initial_size", 4096, 16384),
                   ("buffer_budget_bytes", 131072, 262144), ("dispatch_wait_us", 500, 0),
                   ("adaptive_batch", 1, 0))
        with connection(backend, port) as (client, upstream):
            for count, (name, old, new) in enumerate(changes, 1):
                updated = original.replace(f"{name} = {old}", f"{name} = {new}")
                assert updated != original
                config.write_text(updated + "draining=true\n", encoding="utf-8")
                process.send_signal(signal.SIGHUP)
                wait_until(lambda: log.read_text(encoding="utf-8").count("reload cannot change server") == count,
                           f"{name} unexpectedly reloaded")
                assert "fluxgate_routing_generation 1\n" in management_get(admin, "/metrics")[2]
                upstream.sendall(bytes([count]))
                assert client.recv(1) == bytes([count])
                with connection(backend, port) as (other, target):
                    other.sendall(b"x")
                    assert target.recv(1) == b"x"
                    assert memory_metrics(admin)["fluxgate_buffer_bytes"] == 16384
                wait_until(lambda: memory_metrics(admin)["fluxgate_buffer_bytes"] == 8192, "buffer not released")


def test_scheduling_drain(binary):
    admin = management_port()
    with gateway(binary, workers=2, max_events=16, dispatch_wait_us=100, adaptive_batch=1,
                 management_port=admin, latency_sample_interval=1, buffer_initial_size=4096,
                 buffer_size=65536, buffer_budget_bytes=128 * 8192, session_cache_per_worker=16,
                 backlog=256, shutdown_timeout_ms=4000, log_level="info") as (process, backend, port, log):
        with ExitStack() as stack:
            clients = []
            for i in range(128):
                client = stack.enter_context(socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT))
                client.sendall(bytes([i]))
                client.shutdown(socket.SHUT_WR)
                clients.append(client)
            # 先让所有连接完成接入，后端在网关启动排空之后再应答。
            wait_until(lambda: "fluxgate_connections_accepted_total 128\n" in management_get(admin, "/metrics")[2],
                       "acceptor did not publish the burst")
            process.terminate()
            wait_until(lambda: "shutdown requested" in log.read_text(), "missing drain start")
            for _ in clients:
                with backend.accept()[0] as target:
                    target.settimeout(IO_TIMEOUT)
                    frame = target.recv(1)
                    assert frame and target.recv(1) == b""
                    target.sendall(frame)
            for i, client in enumerate(clients):
                assert client.recv(1) == bytes([i]) and client.recv(1) == b""
            assert process.wait(timeout=IO_TIMEOUT) == 0
        output = log.read_text()
        assert "drain deadline reached" not in output
        assert "final metrics accepted=128 active=0 rejected=0" in output and "connections_in_use=0 " in output


def test_adaptive_batch(binary):
    for maximum in (16, 128):
        admin = management_port()
        with gateway(binary, workers=1, adaptive_batch=1, max_events=maximum, backlog=256,
                     management_port=admin, latency_sample_interval=1) as (_, backend, port, _):
            with ExitStack() as stack:
                # 后端按收到的编号回显，不能依赖建连完成顺序。
                clients = []
                for i in range(96):
                    client = stack.enter_context(socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT))
                    client.sendall(bytes([i]))
                    client.shutdown(socket.SHUT_WR)
                    clients.append(client)
                for _ in clients:
                    with backend.accept()[0] as upstream:
                        upstream.settimeout(IO_TIMEOUT)
                        frame = upstream.recv(1)
                        assert frame and upstream.recv(1) == b""
                        upstream.sendall(frame)
                for i, client in enumerate(clients):
                    assert client.recv(1) == bytes([i]) and client.recv(1) == b""
            wait_until(lambda: "fluxgate_connections_in_use 0\n" in management_get(admin, "/metrics")[2],
                       "adaptive batch retained clients")
            assert 'fluxgate_worker_admitted_total{worker="0"} 96\n' in management_get(admin, "/metrics")[2]


def test_dispatch_wait(binary):
    admin = management_port()
    with gateway(binary, workers=2, dispatch_wait_us=1, pending_per_worker=4,
                 management_port=admin) as (_, backend, port, _):
        # 连续跨过时间窗口与多个队列回绕，启用调度计时不应打开延迟直方图。
        for i in range(160):
            with connection(backend, port) as (client, upstream):
                upstream.sendall(bytes([i]))
                assert client.recv(1) == bytes([i])
        wait_until(lambda: "fluxgate_connections_in_use 0\n" in management_get(admin, "/metrics")[2],
                   "dispatch retained connection permits")
        assert "fluxgate_queue_wait_seconds" not in management_get(admin, "/metrics")[2]


def test_latency_metrics(binary):
    admin = management_port()
    with gateway(binary, workers=2, management_port=admin, latency_sample_interval=1) as (_, backend, port, _):
        def metrics():
            status, _, text = management_get(admin, "/metrics")
            assert status == 200
            return dict(line.rsplit(" ", 1) for line in text.splitlines() if not line.startswith("#"))

        #超过一批连续派发，覆盖两个Worker。最后一条连接没有上游业务响应。
        for i in range(18):
            with connection(backend, port) as (client, upstream):
                # 16条请求后应答、1条后端先发、1条只发请求。多次写入只取首次成功。
                if i != 16:
                    for request in (b"a", b"b"):
                        client.sendall(request)
                        assert upstream.recv(1) == request
                if i < 17:
                    for payload in (b"x", b"y"):
                        upstream.sendall(payload)
                        assert client.recv(1) == payload
                if i == 16:
                    # 欢迎消息之后的请求不属于首次写回前的转发样本。
                    client.sendall(b"z")
                    assert upstream.recv(1) == b"z"
                client.shutdown(socket.SHUT_WR)
                assert upstream.recv(1) == b""
                upstream.shutdown(socket.SHUT_WR)
                assert client.recv(1) == b""
        wait_until(lambda: metrics()["fluxgate_connections_in_use"] == "0", "sampled connections not reclaimed")
        data = metrics()
        assert data["fluxgate_latency_sample_interval"] == "1"
        assert data["fluxgate_dispatch_shifts_total"] == "0"
        for name, count in (("queue_wait", 18), ("backend_select", 18), ("upstream_connect", 18),
                            ("first_response", 17), ("first_upstream_write", 17), ("forward_to_response", 16),
                            ("listener_delay", 0), ("listener_work", 0), ("ready_io", 0)):
            key = f"fluxgate_{name}_seconds"
            buckets = [int(value) for label, value in data.items() if label.startswith(key + "_bucket{")]
            assert len(buckets) == 21 and buckets == sorted(buckets)
            assert int(data[key + '_bucket{le="+Inf"}']) == int(data[key + "_count"]) == count
            assert float(data[key + "_sum"]) >= 0
        for i in range(2):
            label = f'{{worker="{i}"}}'
            assert data["fluxgate_worker_pending_connections" + label] == "0"
            assert int(data["fluxgate_worker_admitted_total" + label]) == (16, 2)[i]
            assert 0 < int(data["fluxgate_worker_wakeups_total" + label]) <= int(
                data["fluxgate_worker_wake_signals_total" + label])
            assert data["fluxgate_worker_batch_yields_total" + label] == "0"
            for kind in ("batches", "attempts", "full_batches"):
                assert data[f"fluxgate_worker_listener_{kind}_total" + label] == "0"
            assert int(data["fluxgate_worker_loop_seconds_count" + label]) > 0


def test_management(binary):
    admin_port = management_port()
    with gateway(binary, management_port=admin_port, max_connections=1, shutdown_timeout_ms=2000) as (
            process, backend, port, log):
        assert management_get(admin_port, "/livez")[0] == 200
        assert management_get(admin_port, "/readyz")[0] == 200
        assert management_get(admin_port, "/missing")[0] == 404
        try:
            with socket.create_connection(("127.0.0.2", admin_port), timeout=1):
                raise AssertionError("management port accepted a connection on a different address")
        except ConnectionRefusedError:
            pass

        with connection(backend, port) as (client, upstream):
            assert management_get(admin_port, "/readyz")[0] == 503
            with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as excess:
                assert excess.recv(1) == b"", "management traffic changed the data-plane budget"

            with socket.create_connection((ADDRESS, admin_port), timeout=IO_TIMEOUT) as partial:
                partial.sendall(b"GET /livez HTTP/1.1\r\nHost: localhost\r\n")
                client.sendall(b"request")
                assert upstream.recv(7, socket.MSG_WAITALL) == b"request"
                upstream.sendall(b"reply")
                assert client.recv(5, socket.MSG_WAITALL) == b"reply"
                partial.settimeout(2)
                assert partial.recv(1) == b"", "incomplete management request exceeded the time bound"

            status, content_type, metrics = management_get(admin_port, "/metrics")
            assert status == 200 and "version=0.0.4" in content_type
            assert "fluxgate_queue_wait_seconds" not in metrics, "sampling should be opt-in"
            assert "fluxgate_worker_admitted_total" not in metrics, "scheduling counters require observation"
            for prefix in ("fluxgate_worker_listener_", "fluxgate_worker_timeout_", "fluxgate_listener_", "fluxgate_ready_io_",
                           "fluxgate_first_upstream_write_", "fluxgate_forward_to_response_"):
                assert prefix not in metrics, "direct listener observations require sampling"
            for sample in (
                "fluxgate_connection_limit 1",
                "fluxgate_connections_in_use 1",
                "fluxgate_pending_connections 0",
                "fluxgate_sessions{state=\"forwarding\"} 1",
                "fluxgate_connections_rejected_total{reason=\"budget\"} 1",
                "fluxgate_forwarded_bytes_total{direction=\"client_to_backend\"} 7",
                "fluxgate_forwarded_bytes_total{direction=\"backend_to_client\"} 5",
                "fluxgate_backend_healthy{backend=\"test\"} 1",
            ):
                assert sample in metrics.splitlines(), metrics

        wait_until(lambda: management_get(admin_port, "/readyz")[0] == 200,
                   "readiness did not recover when an admission permit was freed")
        with connection(backend, port) as (client, upstream):
            process.terminate()
            wait_until(lambda: "shutdown requested" in log.read_text(encoding="utf-8"),
                       "gateway did not begin draining")
            assert management_get(admin_port, "/livez")[0] == 200
            assert management_get(admin_port, "/readyz")[0] == 503
            client.shutdown(socket.SHUT_WR)
            upstream.shutdown(socket.SHUT_WR)
            assert process.wait(timeout=IO_TIMEOUT) == 0
        print("loopback management, budget readiness, byte counts, request deadline and drain verified", flush=True)


def test_management_backend_unavailable(binary):
    admin_port = management_port()
    with gateway(binary, management_port=admin_port, health_interval_ms=200,
                 health_failure_threshold=1) as (_, backend, _, _):
        assert management_get(admin_port, "/readyz")[0] == 200
        backend.close()
        wait_until(lambda: management_get(admin_port, "/readyz")[0] == 503,
                   "readiness did not reflect the last backend being unhealthy")
        assert management_get(admin_port, "/livez")[0] == 200
        assert 'fluxgate_backend_healthy{backend="test"} 0' in management_get(admin_port, "/metrics")[2]


def test_management_waits_for_first_probe(binary):
    admin_port = management_port()
    with gateway(binary, backend_listening=False, management_port=admin_port, health_interval_ms=300,
                 health_failure_threshold=100) as (_, backend, _, _):
        assert management_get(admin_port, "/livez")[0] == 200
        assert management_get(admin_port, "/readyz")[0] == 503
        assert 'fluxgate_backend_healthy{backend="test"} 0' in management_get(admin_port, "/metrics")[2]

        backend.listen()
        wait_until(lambda: management_get(admin_port, "/readyz")[0] == 200,
                   "readiness did not follow the first successful probe")
        assert 'fluxgate_backend_healthy{backend="test"} 1' in management_get(admin_port, "/metrics")[2]


def test_backend_drain_reload(binary, workers=2):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as spare:
        spare.bind((ADDRESS, 0))
        spare.listen()
        spare.settimeout(IO_TIMEOUT)
        extra = (("spare", spare.getsockname()[1]),)
        admin_port = management_port()
        with gateway(binary, workers=workers, management_port=admin_port,
                     extra_backends=extra) as (process, first, port, log):
            probe, _ = spare.accept()
            with probe:
                probe.settimeout(IO_TIMEOUT)
                assert probe.recv(1) == b""
            config = log.with_name("gateway.conf")
            original = config.read_text(encoding="utf-8")
            drained = original.replace("[backend test]\n", "[backend test]\ndraining = true\n")
            all_drained = drained.replace("[backend spare]\n", "[backend spare]\ndraining = true\n")
            resumed = all_drained.replace("[backend test]\ndraining = true", "[backend test]\ndraining = false")

            def changed_workers(contents):
                # Both listener modes must actually change a startup setting before SIGHUP.
                setting = f"workers = {workers}\n"
                assert contents.count(setting) == 1, "unexpected worker setting in the test configuration"
                return contents.replace(setting, f"workers = {workers + 1}\n")

            def reload(contents):
                replacement = config.with_suffix(".new")
                replacement.write_text(contents, encoding="utf-8")
                replacement.replace(config)
                process.send_signal(signal.SIGHUP)

            def samples():
                status, _, body = management_get(admin_port, "/metrics")
                assert status == 200
                return body.splitlines()

            def expect_generation(generation):
                wait_until(lambda: f"fluxgate_routing_generation {generation}" in samples(),
                           f"routing generation {generation} did not become visible")

            stopped = Event()
            active = Event()
            with connection(first, port) as (client, upstream), ThreadPoolExecutor(max_workers=1) as threads:
                def relay_existing():
                    count = 0
                    while not stopped.is_set():
                        client.sendall(b"old-data")
                        assert upstream.recv(8, socket.MSG_WAITALL) == b"old-data"
                        upstream.sendall(b"old-reply")
                        assert client.recv(9, socket.MSG_WAITALL) == b"old-reply"
                        count += 1
                        active.set()
                        stopped.wait(0.003)
                    return count

                relaying = threads.submit(relay_existing)
                try:
                    assert active.wait(IO_TIMEOUT)
                    started = time.monotonic()
                    # Reorder the backend sections. Drain state must follow the identity, not the file position.
                    server, first_section, spare_section = drained.split("[backend ", 2)
                    reload(server + "[backend " + spare_section + "[backend " + first_section)
                    expect_generation(2)
                    delay_ms = (time.monotonic() - started) * 1000
                    for sample in ('fluxgate_backend_draining{backend="test"} 1',
                                   'fluxgate_backend_healthy{backend="test"} 1',
                                   'fluxgate_backend_active_connections{backend="test"} 1'):
                        assert sample in samples()
                    assert management_get(admin_port, "/readyz")[0] == 200
                    for _ in range(8):
                        with connection(spare, port) as (new_client, new_upstream):
                            new_client.sendall(b"new")
                            assert new_upstream.recv(3, socket.MSG_WAITALL) == b"new"

                    reload(drained.replace("draining = true", "draining = invalid"))
                    wait_until(lambda: "draining must be true or false" in log.read_text(encoding="utf-8"),
                               "invalid drain update was not rejected")
                    assert "fluxgate_routing_generation 2" in samples()
                    reload(changed_workers(drained))
                    wait_until(lambda: "reload cannot change server or health check settings" in
                               log.read_text(encoding="utf-8"), "unsupported startup setting was not rejected")
                    assert "fluxgate_routing_generation 2" in samples()

                    unresolved = "x" * 64 + ".invalid"
                    reload(drained.replace(f"\nhost = {ADDRESS}", f"\nhost = {unresolved}", 1))
                    wait_until(lambda: "getaddrinfo failed" in log.read_text(encoding="utf-8"),
                               "unresolvable replacement backend was not rejected")
                    assert "fluxgate_routing_generation 2" in samples()

                    fifo = config.with_suffix(".fifo")
                    os.mkfifo(fifo)
                    fifo.replace(config)
                    process.send_signal(signal.SIGHUP)
                    wait_until(lambda: "config reload requires a regular file" in log.read_text(encoding="utf-8"),
                               "non-regular config file did not return from reload")

                    reload(all_drained)
                    expect_generation(3)
                    assert management_get(admin_port, "/readyz")[0] == 503
                    assert management_get(admin_port, "/livez")[0] == 200
                    with socket.create_connection((ADDRESS, port), timeout=IO_TIMEOUT) as refused:
                        assert refused.recv(1) == b"", "a fully drained pool accepted a new session"

                    reload(resumed)
                    expect_generation(4)
                    assert management_get(admin_port, "/readyz")[0] == 200
                    with connection(first, port) as (new_client, new_upstream):
                        new_upstream.sendall(b"resumed")
                        assert new_client.recv(7, socket.MSG_WAITALL) == b"resumed"

                    # Remove a live node and change the other node's weight in the same publish.
                    spare_only = server + "[backend " + spare_section + "weight = 3\n"
                    reload(spare_only)
                    expect_generation(5)
                    assert 'fluxgate_backend_weight{backend="spare"} 3' in samples()
                    assert not any('{backend="test"}' in sample for sample in samples())
                    with connection(spare, port) as (new_client, new_upstream):
                        new_client.sendall(b"spare")
                        assert new_upstream.recv(5, socket.MSG_WAITALL) == b"spare"

                    reload(original)
                    expect_generation(6)
                    # The health interval spans the test. A re-added node starts a fresh probe lifecycle.
                    assert 'fluxgate_backend_healthy{backend="test"} 0' in samples()
                    assert 'fluxgate_backend_weight{backend="spare"} 1' in samples()
                    assert management_get(admin_port, "/readyz")[0] == 200

                    reload(original)
                    wait_until(lambda: log.read_text(encoding="utf-8").count(
                        "backend configuration applied generation=6") == 2,
                        "reloading the same config did not keep the routing generation")
                    invalid = changed_workers(original)
                    reload(invalid)
                    wait_until(lambda: log.read_text(encoding="utf-8").count(
                        "reload cannot change server or health check settings") == 2,
                        "failing a reload did not preserve its rollback target")

                    started = time.monotonic()
                    process.send_signal(signal.SIGUSR1)
                    expect_generation(7)
                    rollback_ms = (time.monotonic() - started) * 1000
                    assert 'fluxgate_backend_weight{backend="spare"} 3' in samples()
                    assert not any('{backend="test"}' in sample for sample in samples())
                    assert config.read_text(encoding="utf-8") == invalid
                    with connection(spare, port) as (new_client, new_upstream):
                        new_upstream.sendall(b"restored")
                        assert new_client.recv(8, socket.MSG_WAITALL) == b"restored"

                    process.send_signal(signal.SIGUSR1)
                    wait_until(lambda: "no previous backend configuration to roll back" in
                               log.read_text(encoding="utf-8"), "a repeat rollback was not acknowledged")
                    assert "fluxgate_routing_generation 7" in samples()
                finally:
                    stopped.set()
                    frames = relaying.result(timeout=IO_TIMEOUT)
            wait_until(lambda: "fluxgate_connections_in_use 0" in samples(),
                       "connections did not release their admission permits")
            print(f"SIGHUP drain in {delay_ms:.1f} ms, SIGUSR1 rollback in {rollback_ms:.1f} ms, "
                  f"{frames} existing exchanges survived changes, invalid updates preserved routing", flush=True)


if __name__ == "__main__":
    for test in (test_client_half_close, test_backend_half_close, test_deferred_client_first, test_simultaneous_half_close,
                 test_startup_fd_table, test_fd_reuse, test_connection_budget_recovery, test_pending_capacity_recovery,
                 test_fd_exhaustion_backoff, test_listener_mode_selection, test_reuse_port,
                 test_worker_dispatch_under_idle_skew,
                 test_connect_timeout, test_connect_retry, test_passive_ejection_and_recovery, test_http_health_probe,
                 test_idle_timeout, test_parallel_health_probe,
                 test_health_probe_budget_and_rotation, test_stop_with_pending_probe,
                 test_graceful_shutdown, test_shutdown_deadline, test_gateway_port_reservations,
                 test_listener_configuration, test_management,
                 test_global_rate,
                 test_source_rate,
                 test_source_limit,
                 test_source_observation,
                 test_connecting_limit,
                 test_warning_recovery,
                 test_admission_settings,
                 test_memory_metrics,
                 test_session_pool,
                 test_tiered_buffer,
                 test_exact_buffer_fill,
                 test_buffer_shrink,
                 test_buffer_budget,
                 test_memory_reload,
                 test_latency_metrics,
                 test_dispatch_wait,
                 test_adaptive_batch,
                 test_scheduling_drain,
                 test_management_backend_unavailable, test_management_waits_for_first_probe):
        test(sys.argv[1])
        print(f"{test.__name__} passed", flush=True)
    for workers in (2, 4):
        test_backend_drain_reload(sys.argv[1], workers=workers)
        print(f"test_backend_drain_reload with {workers} workers passed", flush=True)
    for test in (test_fd_exhaustion_backoff, test_shutdown_deadline):
        test(sys.argv[1], reuse_port=1)
        print(f"{test.__name__} with reuse_port passed", flush=True)
