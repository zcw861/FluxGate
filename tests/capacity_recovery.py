#!/usr/bin/env python3
"""同一进程重复升降载，在最后一轮检查单个后端退出和恢复。仅操作本测试创建的进程。"""

import argparse
import asyncio
from contextlib import ExitStack
from pathlib import Path
import resource
import signal
import sys
from tempfile import TemporaryDirectory
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from acceptance import (ROOT, LOOPBACK, check_gateway, final_gateway_metrics, gateway_config,
                        gateway_metrics, http_exchange, managed_process, reserve_ports, wait_tcp, wait_until)
from soak import close_sessions, log_event, open_sessions, snapshot, verify_reclaim
from soak_resources import inspect_resources


async def check_clients(clients, owners, *, failed=None):
    # 分批校验每一条原连接。退出的后端应中断，其他后端仍须从原套接字收到对应的回复。
    async def check(index, reader, writer):
        owner = owners[index]
        async with asyncio.timeout(5):
            if owner == failed:
                try:
                    if await reader.read(1):
                        raise AssertionError(f"unexpected data after {failed} stopped")
                except ConnectionError:
                    pass
                writer.close()
                return
            if await http_exchange(reader, writer, f"/check/{index}") != owner:
                raise AssertionError(f"session {index} changed backend")

    for start in range(0, len(clients), 64):
        async with asyncio.TaskGroup() as tasks:
            for client in clients[start:start + 64]:
                tasks.create_task(check(*client))


async def new_clients(port, count):
    replies = set()
    for i in range(count):
        async with asyncio.timeout(5):
            reader, writer = await asyncio.open_connection(LOOPBACK, port)
            try:
                replies.add(await http_exchange(reader, writer, f"/probe/{i}", keepalive=False))
            finally:
                writer.close()
                await writer.wait_closed()
    return replies


async def exercise(args, output, resources):
    port, admin, a, b = reserve_ports(4)
    settings = gateway_config(port, admin, [a, b], workers=4, limit=args.connections + 128,
                              options={"buffer_initial_size": 4096})
    config = args.output / "test.conf"
    config.write_text(settings + "\n[health_check]\ninterval_ms = 300\ntimeout_ms = 150\n"
                      "failure_threshold = 2\nsuccess_threshold = 2\n", encoding="utf-8")
    effective = check_gateway(args.binary, config, args.output / "check.log")

    def launch(command, cpus, log):
        if cpus:
            command = ["taskset", "-c", cpus, *command]
        return resources.enter_context(managed_process(command, args.output / log))

    def backend(name, address, suffix=""):
        process = launch([sys.executable, "-B", ROOT / "tools/async_upstream.py", "--port", str(address),
                          "--name", name], args.backend_cpus, name + suffix + ".log")
        wait_tcp(process, address)
        return process

    def healthy(expected):
        # 指标转换是离散探测结果。时间包含轮询、后端重启及两个连续探测周期。
        metrics = gateway_metrics(admin)
        return (metrics['fluxgate_backend_healthy{backend="node-1"}'] == expected
                and metrics['fluxgate_backend_healthy{backend="node-2"}'] == 1)

    servers = [backend("a", a), backend("b", b)]
    gateway = launch([args.binary, "-c", config], args.gateway_cpus, "gateway.log")
    wait_tcp(gateway, admin)
    wait_until(lambda: healthy(1), "backends not ready")
    baseline = snapshot(gateway, servers, admin)
    log_event(output, "baseline", effective_gateway=effective, **baseline)
    for cycle in range(1, args.cycles + 1):
        clients, owners = [], {}
        try:
            await open_sessions(port, args.connections, clients, args.client_addresses, owners=owners)
            if set(owners.values()) != {"a", "b"}:
                raise AssertionError("both test backends must receive connections")
            peak = snapshot(gateway, servers, admin)
            log_event(output, "loaded", cycle=cycle, **peak)
            if peak["forwarding"] != args.connections or peak["in_use"] != args.connections:
                raise AssertionError("target sessions not forwarding")
            await check_clients(clients, owners)
            if cycle == args.cycles:
                lost = list(owners.values()).count("a")
                started = time.monotonic()
                # 只向本测试启动的第一个后端注入进程退出。正常停机会等待已有会话结束。
                servers[0].kill()
                if servers[0].wait(timeout=8) != -signal.SIGKILL:
                    raise AssertionError("backend was not terminated by fault injection")
                await asyncio.to_thread(wait_until, lambda: healthy(0), "failed backend still healthy")
                excluded = time.monotonic() - started
                await check_clients(clients, owners, failed="a")
                if await new_clients(port, 16) != {"b"}:
                    raise AssertionError("new requests did not all reach the surviving backend")
                started = time.monotonic()
                servers[0] = backend("a", a, "-restarted")
                await asyncio.to_thread(wait_until, lambda: healthy(1), "backend did not recover")
                restored = time.monotonic() - started
                if "a" not in await new_clients(port, 16):
                    raise AssertionError("restarted backend did not receive traffic")
                survivors = [c for c in clients if owners[c[0]] == "b"]
                await check_clients(survivors, owners)
                log_event(output, "recovered", affected=lost, surviving=len(survivors),
                          excluded_ms=round(1000 * excluded, 2), restored_ms=round(1000 * restored, 2))
        finally:
            await close_sessions(clients)
        released = await verify_reclaim(gateway, servers, admin, baseline["fd_count"], output)
        log_event(output, "released", cycle=cycle, **released)
    gateway.terminate()
    if gateway.wait(timeout=8):
        raise AssertionError("gateway did not shut down cleanly")
    final = final_gateway_metrics(args.output / "gateway.log")
    closed = sum(n for key, n in final.items() if key.startswith("closed_"))
    if (final["accepted"] != args.connections * args.cycles + 32 or closed != final["accepted"]
            or final["active"] or final["connections_in_use"] or final["rejected"] or final["connect_failures"]):
        raise AssertionError(f"unexpected final counters {final}")
    log_event(output, "completed", **final)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--connections", type=int, default=128)
    parser.add_argument("--cycles", type=int, default=3)
    parser.add_argument("--client-addresses", type=int, default=2)
    parser.add_argument("--gateway-cpus")
    parser.add_argument("--backend-cpus")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    args.binary = args.binary.resolve(strict=True)
    if not 16 <= args.connections <= 10000 or args.cycles < 1 or not 1 <= args.client_addresses <= 16:
        parser.error("use 16–10000 sessions, 1–16 client addresses and at least one cycle")
    plan = inspect_resources(args.connections, client_pairs=args.client_addresses, buffer_initial_size=4096)
    if not plan["ok"]:
        parser.error(str(plan["errors"]))
    if 0 <= plan["fd_soft"] < plan["fd_required"]:
        resource.setrlimit(resource.RLIMIT_NOFILE, (plan["fd_required"], plan["fd_hard"]))
    with ExitStack() as resources:
        if args.output:
            args.output.mkdir(parents=True)
        else:
            args.output = Path(resources.enter_context(TemporaryDirectory()))
        with (args.output / "events.jsonl").open("x", encoding="utf-8", buffering=1) as output:
            try:
                asyncio.run(exercise(args, output, resources))
            except BaseException as error:
                log_event(output, "failed", error=repr(error))
                raise


if __name__ == "__main__":
    main()
