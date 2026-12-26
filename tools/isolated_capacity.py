#!/usr/bin/env python3
"""在独立的临时Linux网络命名空间中运行分档验证，共用本机内核和物理资源。"""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import platform
import resource
import signal
import subprocess
import sys
import time

from acceptance import (ROOT, check_gateway, final_gateway_metrics, gateway_config, gateway_metrics,
                        managed_process, wait_tcp, wait_until)
from baseline import process_sample
from merge_soak import merge
from soak_metrics import sessions, reclaimed, check_totals
from soak_resources import inspect_resources


GATEWAY = "10.73.255.1"
BACKEND = "10.73.9.2"
SHARDS = 8
PORT = 28080
ADMIN = 28081


def command(*args):
    return subprocess.check_output(list(map(str, args)), text=True, timeout=8).strip()


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def peer(stack, index, output):
    # 不创建全局命名空间挂载点。进程退出后内核回收对应虚拟网卡对。
    holder = stack.enter_context(managed_process(["unshare", "--net", "sleep", "infinity"],
                                                   output / f"namespace-{index}.log"))
    ns = Path(f"/proc/{holder.pid}/ns/net")
    wait_until(lambda: holder.poll() is None and ns.stat().st_ino != Path("/proc/self/ns/net").stat().st_ino,
               "could not create isolated network")
    enter = ["nsenter", "-t", str(holder.pid), "-n"]
    device = f"peer{index}"
    local = f"10.73.{index}.1"
    command("ip", "link", "add", device, "type", "veth", "peer", "name", "eth0", "netns", holder.pid)
    command("ip", "addr", "add", local + "/30", "dev", device)
    command("ip", "link", "set", device, "up")
    command(*enter, "ip", "link", "set", "lo", "up")
    command(*enter, "ip", "addr", "add", f"10.73.{index}.2/30", "dev", "eth0")
    command(*enter, "ip", "link", "set", "eth0", "up")
    command(*enter, "ip", "route", "add", GATEWAY + "/32", "via", local)
    return enter


def network_info(prefix):
    return {"netns": command(*prefix, "readlink", "/proc/self/ns/net"),
            "links": json.loads(command(*prefix, "ip", "-j", "-s", "link")),
            "routes": json.loads(command(*prefix, "ip", "-j", "route")),
            "ports": command(*prefix, "cat", "/proc/sys/net/ipv4/ip_local_port_range")}


def stop(signum, frame):
    # 私有PID空间的首进程显式接收终止信号，让ExitStack先按逆序释放客户端和服务。
    raise SystemExit(128 + signum)


def sample(process):
    return process_sample(Path(f"/proc/{process.pid}"))


def cgroup_limits():
    # 上层分组也会限制本组可用资源，逐级保留，不把根分组的无限制当作实际配额。
    root = Path("/sys/fs/cgroup")
    limits = {}
    for line in Path("/proc/self/cgroup").read_text().splitlines():
        if not line.startswith("0::"):
            continue
        group = (root / line[3:].lstrip("/")).resolve()
        while group.is_relative_to(root):
            limits[str(group)] = {name: (group / name).read_text().strip()
                                  for name in ("cpu.max", "memory.max", "memory.current")
                                  if (group / name).is_file()}
            group = group.parent
    return limits


def collect_after_warmup(backends, output, start):
    # 每个发压端完成预热响应校验后才会记录ready。发给本轮自己的后端，避免影响其他进程。
    for i in range(SHARDS):
        events = output / str(i) / "events.jsonl"
        if not events.exists() or not any(json.loads(line).get("event") == "ready"
                                          for line in events.read_text().splitlines(keepends=True)
                                          if line.endswith("\n")):
            return False
    requested = time.monotonic()
    if requested >= start:
        raise AssertionError("warmup completed too late for collection")
    for backend in backends:
        backend.send_signal(signal.SIGUSR1)

    def results():
        records = []
        for index in range(len(backends)):
            for line in (output / f"backend-{index}.log").read_text().splitlines(keepends=True):
                if line.startswith("warmup_gc ") and line.endswith("\n"):
                    _, begin, end = line.split()
                    if not requested <= float(begin) <= float(end) < start:
                        raise AssertionError("backend collection crossed the measurement boundary")
                    records.append({"backend": index, "begin": float(begin), "end": float(end)})
                    break
        return records if len(records) == len(backends) else None

    rows = wait_until(results, "incomplete backend collection", timeout=start - requested)
    save(output / "warmup-gc.json", {"requested": requested, "start": start, "records": rows})
    return True


def exercise(args):
    out = args.output
    connections = args.connections
    burst = args.burst
    duration = args.duration
    # 后端按端点分摊临时端口，八个发压端各自使用独立的TCP端口表。
    endpoints = args.backends
    plan = inspect_resources(connections, client_pairs=SHARDS, backend_count=endpoints,
                             short_per_second=burst or 40, short_burst=burst or SHARDS, buffer_initial_size=4096)
    # 通用预检默认使用回环别名。这里每个来源均经过自己的私有网卡。
    plan["client_sources"] = [f"10.73.{i + 1}.2" for i in range(SHARDS)]
    plan["allowed_cpus"] = plan.pop("load_cpus")
    if not plan["ok"]:
        raise RuntimeError(plan["errors"])
    if 0 <= plan["fd_soft"] < plan["fd_required"]:
        resource.setrlimit(resource.RLIMIT_NOFILE, (plan["fd_required"], plan["fd_hard"]))
    out.mkdir(parents=True)
    command("ip", "link", "set", "lo", "up")
    command("ip", "addr", "add", GATEWAY + "/32", "dev", "lo")
    with ExitStack() as nodes:
        networks = {"gateway": [], "upstream": peer(nodes, SHARDS + 1, out)}
        for index in range(SHARDS):
            networks[f"client-{index}"] = peer(nodes, index + 1, out)
        ports = list(range(29001, 29001 + endpoints))
        config = out / "gateway.conf"
        conf = gateway_config(PORT, ADMIN, ports, workers=4, limit=connections + 2000,
                              options={"buffer_initial_size": 4096, "latency_sample_interval": args.sample})
        config.write_text(conf.replace("listen_host = 127.0.0.1", f"listen_host = {GATEWAY}")
                          .replace("\nhost = 127.0.0.1", f"\nhost = {BACKEND}"), encoding="utf-8")
        checked = check_gateway(args.binary, config, out / "check.log")
        env = {"parameters": vars(args) | {"output": str(out), "binary": str(args.binary)},
               "kernel": platform.release(), "fd": resource.getrlimit(resource.RLIMIT_NOFILE),
               "binary_sha256": hashlib.sha256(args.binary.read_bytes()).hexdigest(),
               "checked": checked, "preflight": plan,
               "roles": {name: network_info(prefix) for name, prefix in networks.items()}}
        if args.cpp_upstream:
            env["upstream_sha256"] = hashlib.sha256(Path(args.cpp_upstream).read_bytes()).hexdigest()
        env["cgroups"] = cgroup_limits()
        save(out / "environment.json", env)

        def launch(role, cpus, argv, log):
            args = [*networks[role], "taskset", "-c", cpus, *argv]
            return nodes.enter_context(managed_process(list(map(str, args)), out / log))

        backends = []
        for i, port in enumerate(ports):
            # 两组都保持相同数量的服务进程、端口与CPU集合，只替换测试后端程序。
            if args.cpp_upstream:
                cmd = [args.cpp_upstream, BACKEND, port, i + 1]
                if args.trace_short:
                    cmd.append(out / f"backend-{i}.json")
            else:
                cmd = [sys.executable, "-B", ROOT / "tools/async_upstream.py", "--host", BACKEND,
                       "--port", port, "--name", f"node-{i + 1}", "--payloads", "--idle-timeout", 60,
                       *(["--warmup-gc"] if args.collect_after_warmup else []),
                       *(["--trace-output", out / f"backend-{i}.json"] if args.trace_short else [])]
            backends.append(launch("upstream", args.backend_cpus, cmd, f"backend-{i}.log"))

        wait_until(lambda: all("listening on" in (out / f"backend-{i}.log").read_text()
                               for i in range(endpoints)), "test backends not ready")
        gateway_cmd = [args.binary, "-c", config]
        if args.trace_gateway:
            # 先放行最后一小段预热。汇总时再用发压端精确起点过滤，避免漏掉首批连接。
            since = time.monotonic_ns() + (args.setup_window - 1) * 1_000_000_000
            gateway_cmd = ["env", f"FLUXGATE_TEST_TRACE={out}", f"FLUXGATE_TEST_START_NS={since}",
                           *gateway_cmd]
        gateway = launch("gateway", args.gateway_cpus, gateway_cmd, "gateway.log")
        wait_tcp(gateway, ADMIN)
        baseline = sample(gateway)
        save(out / "baseline.json", baseline)
        clients = []
        # 使用同一内核的单调时间，跨主机仍应使用对时后的Unix起点。
        start = time.monotonic() + args.setup_window
        for i in range(SHARDS):
            normal_rate = 40 // SHARDS
            rate = burst // SHARDS if burst else normal_rate
            cmd = [sys.executable, "-B", ROOT / "tools/soak_client.py", "--host", GATEWAY, "--port", PORT,
                   "--shard", i, "--shards", SHARDS, "--run-id", out.name, "--start-monotonic", start,
                   "--setup-window", args.setup_window, "--duration", duration, "--heartbeat-interval", duration,
                   "--short-per-second", rate, "--short-burst", rate if burst else 1,
                   "--large-sessions", int(i < 4), "--slow-sessions", int(i >= 4),
                   "--connections", connections // SHARDS, "--output", out / str(i)]
            if args.trace_short:
                cmd.append("--trace-short")
            clients.append(launch(f"client-{i}", args.load_cpus, cmd, f"client-{i}.log"))

        with (out / "samples.jsonl").open("x", encoding="utf-8", buffering=1) as raw:
            last_steady = 0.0
            gc_pending = args.collect_after_warmup
            while any(client.poll() is None for client in clients):
                failed = [i for i, c in enumerate(clients) if c.poll() not in (None, 0)]
                if failed:
                    raise AssertionError(f"client failures {failed}, see {out}")
                elapsed = time.monotonic() - start
                if elapsed > duration + 25:
                    raise TimeoutError("load clients did not close")
                values = gateway_metrics(ADMIN)
                row = dict(elapsed=elapsed, **sample(gateway), **sessions(values),
                           backends=[sample(b) for b in backends])
                row["available_kib"] = int(Path("/proc/meminfo").read_text().split("MemAvailable:")[1].split()[0])
                if 0 <= elapsed < duration - 0.25:
                    row["clients"] = [sample(c) for c in clients]
                row["finished"] = time.monotonic() - start
                raw.write(json.dumps(row) + "\n")
                # 不把建连期、收尾期或探针跨越边界的采样当作稳态数据。
                if 0 <= elapsed and row["finished"] < duration - 0.25:
                    if row["finished"] - last_steady > 1.5:
                        raise AssertionError("steady sampling interrupted")
                    last_steady = elapsed
                    if row["forwarding"] < connections or any(row[k] for k in (
                            "rejected", "connect_failures", "resize_denied", "backoff", "accept_exhaustion")):
                        raise AssertionError(f"lost sessions at {elapsed:.3f}s")
                if gc_pending and row["forwarding"] == connections:
                    gc_pending = not collect_after_warmup(backends, out, start)
                if gc_pending and time.monotonic() >= start:
                    raise AssertionError("missed pre-measurement collection")
                if time.monotonic() < start - 0.2:
                    save(out / "before.json", values)
                time.sleep(0.75)
        if gc_pending or not last_steady or duration - 0.25 - last_steady > 1.5 or any(c.returncode for c in clients):
            raise AssertionError("incomplete sampling or failed client")
        result = merge([out / str(i) / "events.jsonl" for i in range(SHARDS)])
        expected = duration * (burst or 40)
        if (result["connections"] != connections or result["short"]["requests"] != expected
                or result["long"]["requests"] != connections - 8
                or any(result[k]["requests"] != 4 * duration for k in ("large", "slow"))):
            raise AssertionError("missing scheduled traffic")

        def release_snapshot():
            metrics = gateway_metrics(ADMIN)
            process = sample(gateway)
            state = sessions(metrics)
            if state["resize_denied"]:
                raise AssertionError("buffer resize denied")
            if reclaimed({**process, **state}, baseline["fd_count"]):
                return metrics, process
            return None

        after, result["released"] = wait_until(release_snapshot, "failed to release buffers or sockets")
        save(out / "after.json", after)
        gateway.terminate()
        if gateway.wait(timeout=8):
            raise AssertionError("gateway did not stop cleanly")
        final = final_gateway_metrics(out / "gateway.log")
        check_totals(final, connections + expected)
        # 先核对测试后端正常运行并退出，再进行离线关联。异常退出不能被当成完整的一轮。
        for server in backends:
            if server.poll() is not None:
                raise AssertionError("test backend stopped before shutdown")
            server.terminate()
        for server in backends:
            if server.wait(timeout=12):
                raise AssertionError("test backend stopped abnormally")
        if args.trace_short:
            from soak_trace import report
            timing = report(out, SHARDS, endpoints, expected // SHARDS)
            if args.trace_gateway:
                import gateway_trace
                timing.update(gateway_trace.report(out, SHARDS, endpoints, expected))
            save(out / "trace-summary.json", timing)
        save(out / "networks-after.json", {name: network_info(prefix) for name, prefix in networks.items()})
        save(out / "summary.json", result | {"final": final})
        print(json.dumps(result), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--connections", type=int, choices=[128, 10000, 50000, 100000], required=True)
    parser.add_argument("--backends", type=int, default=12)
    parser.add_argument("--duration", type=int, default=15)
    parser.add_argument("--setup-window", type=int, default=24)
    parser.add_argument("--burst", type=int, choices=(0, 256), default=0)
    parser.add_argument("--sample", type=int, default=0)
    parser.add_argument("--cpp-upstream", help="path to the Linux fluxgate_test_upstream test binary")
    parser.add_argument("--collect-after-warmup", action="store_true",
                        help="run one extra collection on test backends before the measurement window")
    parser.add_argument("--trace-gateway", action="store_true",
                        help="also correlate gateway calls using the Linux fluxgate_trace test binary")
    parser.add_argument("--trace-short", action="store_true", help="correlate load and test backend timings")
    parser.add_argument("--gateway-cpus", default="0-5")
    parser.add_argument("--load-cpus", default="6-9")
    parser.add_argument("--backend-cpus", default="10-11")
    args = parser.parse_args()
    if args.trace_gateway:
        if args.binary.name != "fluxgate_trace":
            parser.error("--trace-gateway requires the fluxgate_trace test binary")
        args.trace_short = True
    if args.cpp_upstream:
        if args.collect_after_warmup:
            parser.error("the C++ upstream does not support Python GC")
        args.cpp_upstream = str(Path(args.cpp_upstream).resolve(strict=True))
    if not (2 <= args.duration <= 20 and 2 <= args.setup_window <= 25 and 2 <= args.backends <= 16):
        parser.error("duration 2–20, setup window 2–25, backends 2–16")
    args.binary = args.binary.resolve(strict=True)
    args.output = args.output.resolve()
    # 通过进程私有网络运行。未成功隔离前不进行任何网络配置，也不向外部地址发流量。
    marker = "FLUXGATE_PARENT_NETNS"
    if marker not in os.environ:
        env = dict(os.environ, FLUXGATE_PARENT_NETNS=os.readlink("/proc/self/ns/net"))
        # unshare在等待子进程时可能屏蔽SIGTERM。外层接收信号后由run清理它，
        # --kill-child再终止私有空间的首进程，内核会一并回收该空间内的所有进程。
        signal.signal(signal.SIGTERM, stop)
        child = subprocess.run(["unshare", "--user", "--map-root-user", "--net",
                                "--pid", "--fork", "--kill-child", "--mount-proc",
                                sys.executable, "-B", __file__, *sys.argv[1:]], env=env)
        raise SystemExit(child.returncode)
    if (os.getpid() != 1 or os.environ.pop(marker) == os.readlink("/proc/self/ns/net")
            or [dev["ifname"] for dev in json.loads(command("ip", "-j", "link"))] != ["lo"]):
        parser.error("expected fresh private PID and network namespaces")
    signal.signal(signal.SIGTERM, stop)
    exercise(args)


if __name__ == "__main__":
    main()
