"""本机短连接实验的Linux工作线程定位、CPU布局和调度计数。"""

from collections import defaultdict
import os
from pathlib import Path
import re

from acceptance import wait_until


PLACEMENTS = ("free", "spread", "packed", "pool")


def topology(cpus):
    """只用本次可用的CPU，在同一插槽内按核心编号辨认共享执行资源的逻辑线程。"""
    result = {}
    for cpu in sorted(cpus):
        folder = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        result[cpu] = tuple(int((folder / key).read_text()) for key in ("physical_package_id", "core_id"))
    return result


def masks(layout, count, placement):
    if not layout or count < 1 or placement not in PLACEMENTS:
        raise ValueError("invalid CPU layout, worker count or placement")
    if placement == "free":
        return [sorted(layout) for _ in range(count)]
    groups = defaultdict(list)
    for cpu, core in sorted(layout.items()):
        if min(core) < 0:
            raise ValueError("kernel did not provide usable core identifiers")
        groups[core].append(cpu)

    # spread优先使用不同核心，packed先用同一核心的多个逻辑线程。
    # 线程数超过可用逻辑CPU数时轮流复用，不把CPU扩展到本轮预算以外。
    cores = list(groups.values())
    if placement == "packed":
        order = [cpu for group in cores for cpu in group]
    else:
        order = [group[i] for i in range(max(map(len, cores))) for group in cores if i < len(group)]
    if placement == "pool":
        # 与spread选择同一组CPU，只取消逐线程绑定，区分核心数量和迁移的影响。
        return [sorted(order[:count]) for _ in range(count)]
    return [[order[i % len(order)]] for i in range(count)]


def worker_paths(process, count):
    """只查本轮子进程。线程号的先后顺序不保证与工作线程编号一致。"""
    def ready():
        if process.poll() is not None:
            raise RuntimeError("gateway exited before workers were ready")
        paths = {}
        for task in Path(f"/proc/{process.pid}/task").iterdir():
            try:
                match = re.fullmatch(r"fg-worker-(\d+)", (task / "comm").read_text().strip())
            except FileNotFoundError:
                continue
            if match:
                index = int(match[1])
                if index >= count or index in paths:
                    raise ValueError("unexpected worker identity")
                paths[index] = task
        if len(paths) == count:
            return [paths[i] for i in range(count)]
        return None

    return wait_until(ready, f"{count} named workers (requires fg-worker thread names)")


def place_workers(process, layout, count, placement):
    paths = worker_paths(process, count)
    for path, mask in zip(paths, masks(layout, count, placement)):
        # 网关继承本轮taskset范围，只允许缩小。进程退出后不保留任何系统设置。
        tid = int(path.name)
        if os.sched_getaffinity(tid) != set(layout):
            raise RuntimeError("gateway did not inherit the expected CPUs")
        if placement != "free":
            os.sched_setaffinity(tid, mask)
        if sorted(os.sched_getaffinity(tid)) != mask:
            raise RuntimeError(f"worker {tid} affinity changed")
    return paths


def snapshot(path):
    # stat的第二列是带括号的名称，名称本身可能含空格或右括号。第22列是启动时刻。
    fields = (path / "stat").read_text().rsplit(")", 1)[1].split()
    # 第14、15列分别是用户态和内核态时钟节拍。计数精度低于schedstat，单独保留。
    ticks = os.sysconf("SC_CLK_TCK")
    user_ns = int(fields[11]) * 1_000_000_000 // ticks
    kernel_ns = int(fields[12]) * 1_000_000_000 // ticks
    status = (path / "status").read_text()
    switches = {key: int(value) for key, value in re.findall(
        r"^(voluntary_ctxt_switches|nonvoluntary_ctxt_switches):\s*(\d+)$", status, re.MULTILINE)}
    # 未编译调度统计的内核可能没有sched或schedstat。缺值保留为None，不能当作零次迁移。
    try:
        sched = (path / "sched").read_text()
    except FileNotFoundError:
        sched = ""
    migrations = re.search(r"^\s*(?:se\.)?nr_migrations\s*:\s*(\d+)$", sched, re.MULTILINE)
    try:
        cpu_ns, wait_ns, _ = map(int, (path / "schedstat").read_text().split())
        source = "schedstat"
    except FileNotFoundError:
        cpu_ns = (int(fields[11]) + int(fields[12])) * 1_000_000_000 // ticks
        wait_ns = None
        source = "stat"
    return dict(tid=int(path.name), start_ticks=int(fields[19]), cpus=sorted(os.sched_getaffinity(int(path.name))),
                source=source, cpu_ns=cpu_ns, wait_ns=wait_ns, user_ns=user_ns, kernel_ns=kernel_ns,
                voluntary=switches["voluntary_ctxt_switches"], involuntary=switches["nonvoluntary_ctxt_switches"],
                migrations=int(migrations[1]) if migrations else None)


def delta(before, after):
    # 排除线程退出后系统复用相同编号，或者外部修改CPU范围导致的无效对照。
    fixed = ("tid", "start_ticks", "cpus", "source")
    if any(before[key] != after[key] for key in fixed):
        raise ValueError("task identity, affinity or CPU clock changed")
    row = {key: before[key] for key in fixed}
    for field in ("cpu_ns", "wait_ns", "voluntary", "involuntary", "migrations", "user_ns", "kernel_ns"):
        # 旧版原始快照没有分态数据，复算时保留原结构。只有一端缺失就不能对照。
        if field in ("user_ns", "kernel_ns") and field not in before and field not in after:
            continue
        if field not in before or field not in after:
            raise ValueError(f"missing {field} counter")
        a, b = before[field], after[field]
        if (a is None) != (b is None) or (a is not None and b < a):
            raise ValueError(f"invalid {field} counter")
        row[field] = b - a if a is not None else None
    return row
