#!/usr/bin/env python3
"""Rehearse a two-instance FluxGate rollout, rollback and instance loss on loopback."""

import argparse
from contextlib import ExitStack
import hashlib
from http.client import HTTPConnection, HTTPException
import json
import math
from pathlib import Path
import signal
import subprocess
import sys
from threading import Event, Thread
import time

from acceptance import (LOOPBACK, ROOT, add_gateway_arguments, check_gateway, final_gateway_metrics,
                        gateway_config, gateway_metrics, gateway_options, http_get, managed_process,
                        reserve_ports, wait_tcp, wait_until)


def verify_payload(path):
    binary = path / "bin/fluxgate"
    checksum = (path / "SHA256SUMS").read_text(encoding="utf-8").split()[0]
    if hashlib.sha256(binary.read_bytes()).hexdigest() != checksum:
        raise AssertionError(f"binary checksum mismatch in {path}")
    return (path / "REVISION").read_text(encoding="utf-8").strip()


class Instance:
    def __init__(self, name, data_port, admin, backend, args, resources):
        self.name, self.data_port, self.admin = name, data_port, admin
        self.output = args.output / name
        self.output.mkdir()
        self.backend = backend
        self.settings = {args.previous: args.previous_settings, args.candidate: args.current_settings}
        self.resources, self.cpu = resources, args.gateway_cpus
        self.starts = []
        self.serial = 0

    def start(self, release):
        self.revision = verify_payload(release)
        # 每次切换前用目标版本检查对应配置。回滚时恢复旧版参数，并保留前一轮证据。
        self.serial += 1
        config = self.output / f"run-{self.serial}.conf"
        options = self.settings[release]
        config.write_text(gateway_config(self.data_port, self.admin, [self.backend], **options), encoding="utf-8")
        effective = check_gateway(release / "bin/fluxgate", config, self.output / f"check-{self.serial}.log")
        candidate = self.output / "current.next"
        candidate.symlink_to(release, target_is_directory=True)
        current = self.output / "current"
        candidate.replace(current)
        binary = current / "bin/fluxgate"
        self.log = self.output / f"run-{self.serial}.log"
        self.process = self.resources.enter_context(managed_process([
            "taskset", "-c", self.cpu, binary, "-c", config,
        ], self.log))
        wait_tcp(self.process, self.admin)
        wait_until(lambda: http_get(self.admin, "/readyz")[0] == 200, f"gateway {self.name} was not ready")
        if Path(f"/proc/{self.process.pid}/exe").resolve(strict=True) != (release / "bin/fluxgate"):
            raise AssertionError(f"gateway {self.name} started the wrong executable")

        self.starts.append({"revision": self.revision, "config": config.name, "requested": options,
                            "effective_gateway": effective})

    def drain_and_stop(self):
        wait_until(lambda: gateway_metrics(self.admin)["fluxgate_connections_in_use"] == 0,
                   f"gateway {self.name} still had connections after drain")
        self.process.terminate()
        if self.process.wait(timeout=7) != 0:
            raise AssertionError(f"gateway {self.name} failed graceful stop")
        final = final_gateway_metrics(self.log)
        if final["active"] or final["connections_in_use"] or final["closed_drain_deadline"]:
            raise AssertionError(f"gateway {self.name} did not release its sessions")


def reply(connection, path, close=False):
    headers = {"Connection": "close"} if close else {}
    connection.request("GET", path, headers=headers)
    response = connection.getresponse()
    if response.status != 200:
        raise AssertionError(f"unexpected status {response.status}: {path}")
    body = json.loads(response.read())
    # 合法JSON也可能是错误响应。统一转成探针能记录的失败，避免后台线程静默退出。
    if (not isinstance(body, dict) or body.get("path") != path
            or not isinstance(body.get("backend"), str) or not body["backend"]):
        raise AssertionError(f"wrong response payload: {path}")
    return body["backend"]


def new_request(port, path):
    connection = HTTPConnection(LOOPBACK, port, timeout=0.75)
    try:
        return reply(connection, path, close=True)
    finally:
        connection.close()


class LiveClient:
    def __init__(self, port, target, label):
        for attempt in range(24):
            self.connection = HTTPConnection(LOOPBACK, port, timeout=0.75)
            try:
                actual = reply(self.connection, f"/attach/{label}/{attempt}")
            except BaseException:
                self.connection.close()
                raise
            if actual == target and self.connection.sock is not None:
                break
            self.connection.close()
        else:
            raise AssertionError(f"could not attach a persistent client to {target}")
        # 探针必须沿用首次建好的连接，禁止HTTP客户端悄悄重连掩盖中断。
        self.connection.auto_open = False
        self.frames, self.failure = 1, None
        self.label = label
        self.stop = Event()

        def relay():
            while not self.stop.wait(0.008):
                try:
                    if (reply(self.connection, f"/live/{label}/{self.frames}") != target
                            or self.connection.sock is None):
                        raise AssertionError("established connection closed or changed backend")
                    self.frames += 1
                except (OSError, HTTPException, ValueError, AssertionError) as error:
                    self.failure = repr(error)
                    return

        self.thread = Thread(target=relay)
        self.thread.start()

    def close(self):
        self.stop.set()
        self.thread.join(timeout=2)
        self.connection.close()
        if self.thread.is_alive():
            raise AssertionError("persistent client did not close")

    def surviving(self):
        if self.failure:
            raise AssertionError(self.failure)
        return self.frames


class Ingress:
    def __init__(self, args, data_port, instances, resources):
        self.path = args.output / "nginx.conf"
        self.log = args.output / "ingress.log"
        self.port, self.instances = data_port, instances
        self.prefix = ["nginx", "-p", f"{args.output}/"]
        template = (ROOT / "deploy/nginx-fluxgate.stream.conf").read_text(encoding="utf-8")
        self.template = template.replace("18081", str(instances[0].data_port)).replace(
            "18082", str(instances[1].data_port)).replace("18080", str(data_port))
        self.header = (f"load_module {json.dumps(str(args.stream_module))};\nworker_processes 1;\n"
                       f"pid {json.dumps(str(args.output / 'ingress.pid'))};\nerror_log stderr notice;\n"
                       "events { worker_connections 4096; }\n")
        self.configure(self.path, instances)
        self.process = resources.enter_context(managed_process([
            "taskset", "-c", args.gateway_cpus, *self.prefix, "-c", self.path, "-g", "daemon off;",
        ], self.log, stop_signal=signal.SIGQUIT))
        wait_tcp(self.process, self.port)

    def configure(self, path, enabled):
        settings = self.template
        for instance in self.instances:
            if instance not in enabled:
                address = f"server {LOOPBACK}:{instance.data_port} "
                settings = settings.replace(address, address + "down ", 1)
        path.write_text(self.header + "stream {\n" + settings + "\n}\n", encoding="utf-8")

    def working(self, expected):
        def probe():
            try:
                targets = {new_request(self.port, f"/probe/{n}") for n in range(12)}
                return targets == expected
            except (OSError, HTTPException):
                return False

        wait_until(probe, f"unexpected ingress routes, expected {sorted(expected)}")

    def reload(self, enabled):
        previous_starts = self.log.read_text(encoding="utf-8").count("start worker process ")
        candidate = self.path.with_suffix(".next")
        self.configure(candidate, enabled)
        subprocess.run([*self.prefix, "-t", "-c", candidate], check=True)
        candidate.replace(self.path)
        self.process.send_signal(signal.SIGHUP)
        wait_until(lambda: self.log.read_text(encoding="utf-8").count("start worker process ") > previous_starts,
                   "ingress did not apply its new configuration")
        self.working({instance.name for instance in enabled})


def run(args):
    ports = reserve_ports(7)
    transitions, attempts = [], []
    with ExitStack() as resources:
        for name, port in zip(("a", "b"), ports[:2]):
            backend = resources.enter_context(managed_process([
                "taskset", "-c", args.backend_cpus, sys.executable, str(ROOT / "tools/async_upstream.py"),
                "--port", str(port), "--name", name,
            ], args.output / f"backend-{name}.log"))
            wait_tcp(backend, port)
        a = Instance("a", ports[2], ports[4], ports[0], args, resources)
        b = Instance("b", ports[3], ports[5], ports[1], args, resources)
        a.start(args.previous)
        b.start(args.previous)
        both = (a, b)
        ingress = Ingress(args, ports[6], both, resources)
        ingress.working({"a", "b"})

        probes = []

        def hold(target, label):
            probe = LiveClient(ingress.port, target, label)
            probes.append(probe)
            resources.callback(probe.close)
            return probe

        stop = Event()

        def offered():
            while not stop.is_set():
                started = time.monotonic()
                backend = error = None
                try:
                    backend = new_request(ingress.port, f"/arrival/{len(attempts)}")
                except (OSError, HTTPException, ValueError, AssertionError) as failure:
                    error = repr(failure)
                attempts.append({"started": started, "completed": time.monotonic(), "backend": backend, "error": error})
                stop.wait(0.006)

        traffic = Thread(target=offered)
        traffic.start()

        def stop_traffic():
            stop.set()
            traffic.join(timeout=2)

        resources.callback(stop_traffic)

        def replace(label, instance, other, retiring, surviving, release):
            started = time.monotonic()
            ingress.reload((other,))
            excluded = time.monotonic()
            minimum = retiring.surviving() + 8
            wait_until(lambda: retiring.surviving() >= minimum, "established traffic did not continue during drain")
            retiring.close()
            retiring.surviving()
            instance.drain_and_stop()
            instance.start(release)
            ingress.reload(both)
            transitions.append({"operation": label, "exclude_ms": (excluded - started) * 1000,
                                "duration_ms": (time.monotonic() - started) * 1000, "revision": instance.revision,
                                "retired_frames": retiring.frames, "surviving_frames": surviving.surviving()})

        a_old = hold("a", "a-before-rollout")
        b_old = hold("b", "b-before-rollout")
        replace("update_a", a, b, a_old, b_old, args.candidate)
        a_new = hold("a", "a-during-b-rollout")
        replace("update_b", b, a, b_old, a_new, args.candidate)
        b_new = hold("b", "b-during-rollback-and-fault")
        replace("rollback_a", a, b, a_new, b_new, args.previous)

        killed = hold("a", "a-before-sigkill")
        fault_started = time.monotonic()
        a.process.kill()
        if a.process.wait(timeout=2) != -signal.SIGKILL:
            raise AssertionError("fault injection did not terminate the intended instance")
        wait_until(lambda: killed.failure, "failed instance's established connection stayed open")
        recovered = wait_until(lambda: next((row for row in list(attempts) if row["started"] >= fault_started and
                                             row["backend"] == "b"), None), "new connections did not fall back to b")
        b_new.surviving()
        killed.close()
        ingress.reload((b,))
        a.start(args.previous)
        ingress.reload(both)
        transitions.append({"operation": "instance_loss", "first_success_ms": (recovered["completed"] - fault_started) * 1000,
                            "affected_session_error": killed.failure, "surviving_frames": b_new.surviving()})
        b_new.close()
        b_new.surviving()
        fault_ended = time.monotonic()
        stop_traffic()

    with (args.output / "requests.jsonl").open("w", encoding="utf-8") as output:
        for row in attempts:
            output.write(json.dumps(row) + "\n")
    planned_failures = sum(row["error"] is not None and
                           (row["completed"] < fault_started or row["started"] >= fault_ended) for row in attempts)
    fault_failures = sum(row["error"] is not None for row in attempts) - planned_failures
    latency = sorted((row["completed"] - row["started"]) * 1000 for row in attempts if row["error"] is None)
    result = {"transitions": transitions, "new_attempts": len(attempts), "planned_failures": planned_failures,
              "fault_window_failures": fault_failures, "new_request_p99_ms": latency[math.ceil(len(latency) * .99) - 1],
              "starts": {instance.name: instance.starts for instance in both},
              "probes": {probe.label: {"frames": probe.frames, "error": probe.failure} for probe in probes},
              "affected_established_sessions": int(killed.failure is not None),
              "other_established_interruptions": sum(probe.failure is not None for probe in probes if probe is not killed)}
    (args.output / "summary.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result), flush=True)
    if planned_failures:
        raise AssertionError("a planned rollout or rollback interrupted new traffic")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--stream-module", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--gateway-cpus", default="6-7")
    parser.add_argument("--backend-cpus", default="8-9")
    add_gateway_arguments(parser, compare=True)
    args = parser.parse_args()
    args.current_settings = gateway_options(parser, args)
    args.previous_settings = gateway_options(parser, args, previous=True)
    for field in ("previous", "candidate", "stream_module"):
        setattr(args, field, getattr(args, field).resolve(strict=True))
    if args.previous == args.candidate:
        parser.error("choose two different version directories")
    args.output = args.output.resolve()
    args.output.mkdir(parents=True)
    run(args)


if __name__ == "__main__":
    main()
