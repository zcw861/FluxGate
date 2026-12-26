"""每次压测在独立的Linux回环网络中启动全部参与者。只在显式选择时使用。"""

import argparse
from contextlib import redirect_stdout
from functools import partial
import json
import os
from pathlib import Path
import subprocess
import sys


def measure(args, profile, concurrency, variant, directory, body_root, schedule):
    # 按单次尝试新建，校时异常之后也不复用上一次的连接表。父进程始终留在原网络。
    request = dict(arguments=vars(args), profile=profile, concurrency=concurrency, variant=variant,
                   directory=directory, body_root=body_root, schedule=schedule)
    return launch("capacity", request)


def launch(workload, request):
    parent = os.readlink("/proc/self/ns/net")
    command = ["unshare", "--user", "--map-current-user", "--keep-caps", "--net", "--pid",
               "--fork", "--kill-child", "--mount-proc", sys.executable, "-I", "-B", str(Path(__file__).resolve()),
               "setup", parent, workload]
    reply = subprocess.run(command, input=json.dumps(request, default=str), stdout=subprocess.PIPE,
                           check=True, text=True)
    return json.loads(reply.stdout)


def check_namespace(parent, namespace, pid, links, *, setup):
    if pid != 1 or namespace == parent or [dev["ifname"] for dev in links] != ["lo"]:
        raise RuntimeError("expected private PID and loopback network namespaces")
    if ("UP" in links[0]["flags"]) == setup:
        raise RuntimeError("unexpected loopback state")


def check_permissions(status):
    # IP配置结束后启动新解释器。测试服务不能继承私有用户空间中的配置权限。
    fields = dict(line.split(":", 1) for line in status.splitlines() if ":" in line)
    caps = ("CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb")
    if any(int(fields[key], 16) for key in caps) or int(fields["NoNewPrivs"]) != 1:
        raise RuntimeError("unexpected process privileges in private loopback")


def prepare_timeout_network():
    # 10万条代理会话每条包含两段TCP。只在核实隔离的临时回环内提高上限，
    # 保留更大的原值。写入受限或读回不一致时终止，不回退到宿主网络。
    path = Path("/proc/sys/net/ipv4/tcp_max_tw_buckets")
    previous = int(path.read_text())
    if previous < 262144:
        path.write_text("262144\n", encoding="ascii")
        if int(path.read_text()) != 262144:
            raise RuntimeError("private TIME_WAIT limit did not take effect")
    return previous


def run_timeout(request, namespace, parent, previous):
    # 权限检查完成后才导入负载工具，复用同一份预检、计时和资源核对逻辑。
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import timeout_load
    args = argparse.Namespace(**request["arguments"])
    for key in ("binary", "backend", "output"):
        setattr(args, key, Path(getattr(args, key)))
    info = dict(parent=parent, namespace=namespace, uid=os.geteuid(), loopback_only=True,
                capabilities_dropped=True, initial_time_wait_limit=previous)
    with redirect_stdout(sys.stderr):
        return timeout_load.run(args, network=info)


def run_request(request, namespace, parent):
    # 使用-I启动，只有放弃临时配置权限后才加载项目的测试与发压代码。
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import capacity
    args = argparse.Namespace(**request["arguments"])
    out = Path(request["directory"])
    body = Path(request["body_root"])
    observer = None
    if request["schedule"] is not None:
        import worker_scaling
        import worker_stats
        layout = worker_stats.topology(args.gateway_cpus)
        observer = partial(worker_scaling.scheduler, layout=layout, **request["schedule"])

    try:
        with redirect_stdout(sys.stderr):
            result = capacity.run_case(args, request["profile"], request["concurrency"], request["variant"],
                                       out, body, observer=observer)
    except capacity.ClockAdjustment as error:
        return dict(clock_shift_ms=error.args[0], reason=error.reason)
    finally:
        if out.is_dir():
            info = dict(parent=parent, namespace=namespace, uid=os.geteuid(), loopback_only=True, capabilities_dropped=True)
            (out / "network.json").write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")

    # 隔离失败或一轮自身就耗尽记录时，原始目录可供排查，不能默默计作干净样本。
    tcp = result["tcp"]
    if tcp["time_wait_start"] != 0 or tcp["time_wait_overflows"] != 0:
        raise RuntimeError(f"expected empty TIME_WAIT table and no overflow, see {out}/tcp.json")
    return dict(result=result)


def main():
    operation, parent, workload, *saved = sys.argv[1:]
    if operation not in ("setup", "measure") or workload not in ("capacity", "timeout"):
        raise ValueError("invalid private loopback step")
    namespace = os.readlink("/proc/self/ns/net")
    links = json.loads(subprocess.check_output(["ip", "-j", "link"]))
    check_namespace(parent, namespace, os.getpid(), links, setup=operation == "setup")
    if operation == "setup":
        previous = prepare_timeout_network() if workload == "timeout" else 0
        subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
        # exec保持私有空间的首进程身份。首进程退出时，内核回收该空间内的剩余进程。
        os.execvp("setpriv", ["setpriv", "--bounding-set=-all", "--inh-caps=-all", "--ambient-caps=-all",
                              "--no-new-privs", sys.executable, "-I", "-B", __file__, "measure", parent, workload,
                              str(previous)])
    check_permissions(Path("/proc/self/status").read_text())
    request = json.load(sys.stdin)
    if workload == "timeout":
        result = run_timeout(request, namespace, parent, int(saved[0]))
    else:
        result = run_request(request, namespace, parent)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
