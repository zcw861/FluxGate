"""同一Worker上的空闲续期、存储复用、建连上限和停机排空。"""

from contextlib import ExitStack
from pathlib import Path
import socket
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from connection_lifecycle import ADDRESS, connection, gateway, management_get, management_port, wait_until


def metrics(admin):
    status, _, text = management_get(admin, "/metrics")
    assert status == 200
    return dict(line.rsplit(" ", 1) for line in text.splitlines() if not line.startswith("#"))


def finish(client, upstream):
    client.shutdown(socket.SHUT_WR)
    assert upstream.recv(1) == b""
    upstream.shutdown(socket.SHUT_WR)
    assert client.recv(1) == b""


def check_renewal(binary):
    admin = management_port()
    with gateway(binary, workers=1, reuse_port=1, management_port=admin, session_cache_per_worker=1,
                 max_connections=3, idle_timeout_seconds=1, connect_timeout_ms=200,
                 shutdown_timeout_ms=3000) as (process, backend, port, log), ExitStack() as live:
        silent = live.enter_context(connection(backend, port))
        with connection(backend, port) as old:
            finish(*old)
        wait_until(lambda: metrics(admin)["fluxgate_session_cached"] == "1", "session storage not recycled")
        reused = live.enter_context(connection(backend, port))
        other = live.enter_context(connection(backend, port))
        assert metrics(admin)["fluxgate_session_reuses_total"] == "1"

        # 两条活跃连接分别只由一端发送。跨过已撤销的建连时限和最初的空闲时限后仍要能转发。
        for i in range(6):
            for sender, receiver in (reused, other[::-1]):
                sender.sendall(bytes([i]))
                assert receiver.recv(1) == bytes([i])
            if i != 5:
                time.sleep(0.25)
        for endpoint in silent:
            assert endpoint.recv(1) == b"", "idle session did not expire"
        assert metrics(admin)['fluxgate_session_closures_total{reason="idle_timeout"}'] == "1"

        # 从末次读写重新计算空闲时限。排空期限更晚，不能覆盖正常的空闲回收。
        reused[1].sendall(b"x")
        assert reused[0].recv(1) == b"x"
        start = time.monotonic()
        process.terminate()
        finish(*other)
        for endpoint in reused:
            assert endpoint.recv(1) == b""
        elapsed = time.monotonic() - start
        assert 0.7 <= elapsed < 2, f"renewed session closed in {elapsed:.3f} s"
        assert process.wait(timeout=2) == 0
        final = log.read_text().split("final metrics ")[-1]
        for field in ("closed_idle_timeout=2", "closed_end_of_stream=2", "closed_drain_deadline=0",
                      "active=0", "connections_in_use=0"):
            assert field in final.split(), final


def check_sparse_expiry(binary):
    # 把同一线程的空闲期限错开。检查量应随实际提醒数增长，而非每次唤醒都遍历整张会话表。
    count = 12
    admin = management_port()
    with gateway(binary, workers=1, reuse_port=1, management_port=admin, max_connections=count,
                 idle_timeout_seconds=1, connect_timeout_ms=3000, latency_sample_interval=1024) as context, \
            ExitStack() as live:
        _, backend, port, _ = context
        pairs = []
        for i in range(count):
            if i:
                time.sleep(0.04)
            pairs.append(live.enter_context(connection(backend, port)))
        for pair in pairs:
            for endpoint in pair:
                assert endpoint.recv(1) == b"", "idle endpoint was not closed"

        # 关闭套接字发生在发布本批统计之前。等最后一批发布后再读检查量，不能靠休眠猜时序。
        wait_until(lambda: metrics(admin)['fluxgate_worker_timeout_expired_total{worker="0"}'] == str(count),
                   "incomplete timeout counter")
        data = metrics(admin)
        examined = int(data['fluxgate_worker_timeout_examined_total{worker="0"}'])
        # 全程无业务字节，建连成功最多推迟一次空闲期限。每条只需初次核对和至多一次续期核对。
        assert count <= examined <= 2 * count, f"examined {examined} deadlines for {count} silent sessions"
        assert data['fluxgate_session_closures_total{reason="idle_timeout"}'] == str(count)
        assert data["fluxgate_connections_in_use"] == data["fluxgate_buffer_bytes"] == "0"
        print(f"sparse expiry: {count} idle sessions, {examined} deadline checks", flush=True)


def check_connect_and_idle(binary):
    admin = management_port()
    with gateway(binary, workers=1, management_port=admin, backend_backlog=0, idle_timeout_seconds=1,
                 connect_timeout_ms=1600, max_connecting=2, latency_sample_interval=1) as (_, backend, port, _):
        # 先占住回环监听的唯一排队位置。两条连接同时等后端，只有一条持续接收客户端数据。
        with socket.create_connection(backend.getsockname(), timeout=3), \
                socket.create_connection((ADDRESS, port), timeout=3) as idle, \
                socket.create_connection((ADDRESS, port), timeout=3) as sending:
            start = time.monotonic()
            wait_until(lambda: metrics(admin)['fluxgate_sessions{state="connecting"}'] == "2",
                       "expected two pending upstream sockets")
            for _ in range(4):
                sending.sendall(b"x")
                time.sleep(0.2)
            assert idle.recv(1) == b""
            idle_elapsed = time.monotonic() - start
            assert 0.8 <= idle_elapsed < 1.5, idle_elapsed
            # 继续发送只推迟空闲时限，不能延长首次拨号起算的1600毫秒。
            sending.sendall(b"y")
            assert sending.recv(1) == b""
            elapsed = time.monotonic() - start
            assert 1.4 <= elapsed < 2.5, elapsed
        wait_until(lambda: metrics(admin)["fluxgate_connections_in_use"] == "0", "unreleased session")
        data = metrics(admin)
        for reason in ("idle_timeout", "connect_timeout"):
            assert data[f'fluxgate_session_closures_total{{reason="{reason}"}}'] == "1"
        assert data["fluxgate_upstream_connect_failures_total"] == "1"
        assert data['fluxgate_sessions{state="connecting"}'] == data["fluxgate_buffer_bytes"] == "0"
        # 排队位置恢复后应能立即复用建连和内存额度。
        queued, _ = backend.accept()
        queued.close()
        with connection(backend, port) as pair:
            finish(*pair)


if __name__ == "__main__":
    check_renewal(sys.argv[1])
    check_sparse_expiry(sys.argv[1])
    check_connect_and_idle(sys.argv[1])
