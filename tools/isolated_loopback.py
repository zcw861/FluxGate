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
    parent = os.readlink("/proc/self/ns/net")
    request = dict(arguments=vars(args), profile=profile, concurrency=concurrency, variant=variant,
                   directory=directory, body_root=body_root, schedule=schedule)
    command = ["unshare", "--user", "--map-current-user", "--keep-caps", "--net", "--pid",
               "--fork", "--kill-child", "--mount-proc", sys.executable, "-I", "-B", str(Path(__file__).resolve()),
               "setup", parent]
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
    operation, parent = sys.argv[1:]
    if operation not in ("setup", "measure"):
        raise ValueError("invalid private loopback step")
    namespace = os.readlink("/proc/self/ns/net")
    links = json.loads(subprocess.check_output(["ip", "-j", "link"]))
    check_namespace(parent, namespace, os.getpid(), links, setup=operation == "setup")
    if operation == "setup":
        subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
        # exec保持私有空间的首进程身份。首进程退出时，内核回收该空间内的剩余进程。
        os.execvp("setpriv", ["setpriv", "--bounding-set=-all", "--inh-caps=-all", "--ambient-caps=-all",
                              "--no-new-privs", sys.executable, "-I", "-B", __file__, "measure", parent])
    check_permissions(Path("/proc/self/status").read_text())
    print(json.dumps(run_request(json.load(sys.stdin), namespace, parent)))


if __name__ == "__main__":
    main()
