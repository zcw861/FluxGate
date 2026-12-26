#!/usr/bin/env python3
"""只对本轮启动的回环网关、后端和发压端做短连接集中接入实验。"""

import argparse
from contextlib import ExitStack, nullcontext
import hashlib
import json
import multiprocessing as mp
import os
from pathlib import Path
import platform
import resource
import socket
import subprocess
import sys

from unittest.mock import patch

from gateway import calibrate
from report import analyze, summarize
from traffic import WIDTH, PERIOD_NS, busy, echo, execute, load, now, python_peer, require

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import connection_lifecycle as lifecycle


def save(path, data):
    with path.open("x", encoding="utf-8") as out:
        json.dump(data, out, indent=2, default=str)
        out.write("\n")


def cpu_groups():
    allowed = sorted(os.sched_getaffinity(0))
    if len(allowed) < 12:
        # 小机器也可以跑功能验证。共享CPU的结果不能直接与分开绑核的实验比较。
        return {role: allowed for role in ("gateway", "echo", "busy", "peer", "load0", "load1")}
    return dict(gateway=allowed[:4], echo=allowed[4:5], busy=allowed[5:6],
                peer=allowed[8:10], load0=allowed[10:11], load1=allowed[11:12])


def drive(directory, listener, port, held, cpus, count, peer_binary):
    context = mp.get_context("fork")
    stop = context.Event()
    jobs = {"echo": (echo, (held[0],)), "load0": (load, (port, 0, count)), "load1": (load, (port, 1, count))}
    if len(held) > 1:
        jobs["busy"] = (busy, (held[1:4],))
    processes = {}
    native = None
    try:
        if peer_binary:
            # 父进程已接收所有长连接。只把本轮监听传给C++进程，输出与Python对照相同的列。
            listener.setblocking(False)
            fd = listener.fileno()
            with (directory / "peer.csv").open("xb") as out, (directory / "peer.log").open("xb") as log:
                native = subprocess.Popen(["taskset", "-c", ",".join(map(str, cpus["peer"])), peer_binary,
                                           str(fd), str(count)], pass_fds=(fd,), stdout=out, stderr=log)
        else:
            jobs["peer"] = (python_peer, (listener, count))
        for role, (func, params) in jobs.items():
            receiver, sender = context.Pipe(False)
            child = context.Process(target=execute,
                                    args=(role, cpus[role], directory, receiver, stop, func, params))
            child.start()
            receiver.close()
            processes[role] = child, sender
        start = now() + 50_000_000
        for _, sender in processes.values():
            sender.send(start)
            sender.close()
        for role in ("load0", "load1"):
            child = processes[role][0]
            child.join(12)
            require(child.exitcode == 0, f"{role} timed out or failed")
        stop.set()
        for role, (child, _) in processes.items():
            child.join(3)
            require(child.exitcode == 0, f"{role} timed out or failed")
        if native:
            require(native.wait(timeout=3) == 0, f"see {directory / 'peer.log'}")
        return start
    finally:
        stop.set()
        for child, sender in processes.values():
            sender.close()
            if child.is_alive():
                child.terminate()
            child.join(2)
            if child.is_alive():
                child.kill()
                child.join()
        if native and native.poll() is None:
            native.kill()
            native.wait()


def snapshot(pid, port, active, baseline):
    def capture():
        status, _, text = lifecycle.management_get(port, "/metrics")
        require(status == 200, "metrics unavailable")
        metrics = dict(row.rsplit(" ", 1) for row in text.splitlines() if row and not row.startswith("#"))
        expected = {"fluxgate_connections_in_use": active, "fluxgate_pending_connections": 0,
                    'fluxgate_sessions{state="connecting"}': 0,
                    'fluxgate_sessions{state="forwarding"}': active,
                    'fluxgate_backend_active_connections{backend="test"}': active}
        if any(int(metrics[k]) != v for k, v in expected.items()):
            return None
        if len(list(Path(f"/proc/{pid}/fd").iterdir())) != baseline + 2 * active:
            return None
        return metrics
    return lifecycle.wait_until(capture, "sessions or descriptor count did not settle")


def measure(args, cpus, case, directory):
    directory.mkdir()
    admin = lifecycle.management_port()
    count = WIDTH * args.batches
    held_count = 516 if case == "skew" else 1
    affinity = os.sched_getaffinity(0)
    # 网关在fork时继承CPU集合。不改变宿主机或父进程后续的绑核设置。
    try:
        os.sched_setaffinity(0, cpus["gateway"])
        with lifecycle.gateway(args.binary, management_port=admin, workers=4, max_connections=4096,
                               reuse_port=1, backlog=2048, pending_per_worker=1024, buffer_size=65536,
                               idle_timeout_seconds=120, log_level="info", latency_sample_interval=0) as context:
            os.sched_setaffinity(0, affinity)
            gateway, listener, port, log = context
            lifecycle.wait_until(lambda: lifecycle.gateway_socket_count(gateway) == 5, "listeners not ready")
            baseline = len(list(Path(f"/proc/{gateway.pid}/fd").iterdir()))
            snapshot(gateway.pid, admin, 0, baseline)
            with ExitStack() as stack:
                held = [stack.enter_context(lifecycle.connection(listener, port)) for _ in range(held_count)]
                snapshot(gateway.pid, admin, held_count, baseline)
                timed = args.trace_gateway or args.trace_peer is not None
                if timed:
                    before = calibrate()
                start = drive(directory, listener, port, held, cpus, count, args.trace_peer or args.cpp_peer)
                if timed:
                    # 两个接收端用同一台机器的时钟，一次校准即可比较四个收发时刻。
                    save(directory / "clocks.json", dict(before=before, after=calibrate(), port=listener.getsockname()[1],
                                                        trace_gateway=args.trace_gateway,
                                                        trace_peer=args.trace_peer is not None))
                snapshot(gateway.pid, admin, held_count, baseline)
                # 交替由两端先关闭写方向，再验证对端已收到完整EOF。
                for direction in (0, 1):
                    for i, pair in enumerate(held):
                        pair[(i + direction) % 2].shutdown(socket.SHUT_WR)
                    for i, pair in enumerate(held):
                        require(pair[(i + direction + 1) % 2].recv(1) == b"", "trailing bytes")
            metrics = snapshot(gateway.pid, admin, 0, baseline)
            save(directory / "metrics.json", metrics)
            (directory / "gateway.log").write_bytes(log.read_bytes())
    finally:
        os.sched_setaffinity(0, affinity)

    result = analyze(directory, start, count)
    expected = {"connections_accepted_total": count + held_count, "upstream_connect_failures_total": 0,
                "buffer_bytes": 0, 'forwarded_bytes_total{direction="backend_to_client"}': result["verified_bytes_each_way"],
                'forwarded_bytes_total{direction="client_to_backend"}': result["verified_bytes_each_way"]}
    for name, value in expected.items():
        require(int(metrics["fluxgate_" + name]) == value, f"incorrect {name}")
    require(not any(int(v) for k, v in metrics.items() if k.startswith("fluxgate_connections_rejected_total")),
            "rejected connections")
    result.update(case=case, start_ns=start, held=held_count, descriptors_after=baseline)
    save(directory / "result.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    peer = parser.add_mutually_exclusive_group()
    peer.add_argument("--cpp-peer", type=Path, help="Linux fluxgate_burst_peer binary, defaults to Python")
    peer.add_argument("--trace-peer", type=Path, help="fluxgate_burst_peer_trace with kernel receive timestamps")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--trace-gateway", action="store_true", help="record Linux kernel receive timestamps")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--batches", type=int, default=16)
    args = parser.parse_args()
    if args.rounds < 1 or not 1 <= args.batches <= 32:
        parser.error("use positive rounds and 1..32 batches")
    args.binary = args.binary.resolve(strict=True)
    if args.trace_gateway and args.binary.name != "fluxgate_trace":
        parser.error("--trace-gateway needs fluxgate_trace")
    if args.cpp_peer:
        args.cpp_peer = args.cpp_peer.resolve(strict=True)
    if args.trace_peer:
        args.trace_peer = args.trace_peer.resolve(strict=True)
    cpus = cpu_groups()
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if 0 <= soft < 8192:
        resource.setrlimit(resource.RLIMIT_NOFILE, (8192, hard))
    args.output.mkdir(parents=True)
    binaries = (args.binary, args.cpp_peer, args.trace_peer)
    digests = {str(f): hashlib.sha256(f.read_bytes()).hexdigest() for f in binaries if f}
    columns = ["id", "port", "accept", "read", "eof", "reply"]
    if args.trace_peer:
        columns.append("kernel_receive_realtime_ns")
    save(args.output / "environment.json",
         dict(parameters=vars(args), cpus=cpus, kernel=platform.release(), python=sys.version, sha256=digests,
              width=WIDTH, period_ns=PERIOD_NS, client_columns=["id", "port", "begin", "send", "reply", "eof"],
              peer_columns=columns))
    runs = []
    for turn in range(1, args.rounds + 1):
        for case in ("burst", "skew"):
            directory = args.output / f"{turn}-{case}"
            trace = {"FLUXGATE_TEST_TRACE": str(directory.resolve()), "FLUXGATE_TEST_BURST": "1"}
            with patch.dict(os.environ, trace) if args.trace_gateway else nullcontext():
                row = measure(args, cpus, case, directory)
            runs.append(row)
            times = row["p99_ms"]
            print(turn, case, "P99 ms", "new", times["new"], "echo", times["echo"], flush=True)
    save(args.output / "summary.json", summarize(runs))


if __name__ == "__main__":
    main()
