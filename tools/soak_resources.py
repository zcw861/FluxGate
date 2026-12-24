"""长稳实验的本机资源预检。只读取限制，不建立连接或修改系统配置。"""

import os
from pathlib import Path


def client_source(index, addresses):
    # 单地址由内核自动选择。指定多地址时把127.0.0.1留给网关连接各后端。
    return (f"127.0.0.{index % addresses + 2}", 0) if addresses > 1 else None


def _ports_per_pair(port_range, reserved_ports):
    """计算一个源地址到一个目标端点的临时端口上界，包含范围的两个端点。"""
    low, high = port_range
    if not 1 <= low <= high <= 65535:
        raise ValueError("invalid ip_local_port_range")
    reserved = set()
    for item in reserved_ports.strip().split(",") if reserved_ports.strip() else ():
        left, sep, right = item.partition("-")
        first, last = int(left), int(right if sep else left)
        if not 0 <= first <= last <= 65535:
            raise ValueError("invalid ip_local_reserved_ports")
        # 保留区间可能重叠，且只有落在临时端口范围内的部分需要扣除。
        reserved.update(range(max(low, first), min(high, last) + 1))
    return high - low + 1 - len(reserved)


def resource_plan(connections, *, fd_soft, fd_hard, port_range, reserved_ports="",
                  client_pairs=1, backend_count=2, short_per_second=20, short_burst=1,
                  source_max_connections=0, admission_observe_only=False,
                  buffer_size=65536, buffer_initial_size=0, buffer_budget_bytes=0):
    """按长连接目标和短连接峰值估算最低需求，便于使用固定输入复查。"""
    if min(connections, client_pairs, backend_count, short_burst) < 1 or short_per_second < 0:
        raise ValueError("invalid connection count, endpoint count or short-connection rate")
    if buffer_size <= 0 or not 0 <= buffer_initial_size <= buffer_size or buffer_budget_bytes < 0:
        raise ValueError("invalid buffer settings")
    errors, warnings = [], []
    # 网关每个会话持有两端套接字。沿用既有预留，额外考虑源地址和后端探测及监听。
    in_flight = min(short_burst, short_per_second) if short_per_second else 0
    fd_required = 2 * (connections + max(0, in_flight - 1)) + 4096 + (client_pairs - 1) + 2 * max(0, backend_count - 2)
    # Linux上的RLIM_INFINITY为-1，不能直接拿它和所需数量比较。
    if 0 <= fd_hard < fd_required:
        errors.append(f"file descriptor hard limit {fd_hard} below planned {fd_required} per process")
    elif 0 <= fd_soft < fd_required:
        warnings.append(f"file descriptor soft limit needs raising from {fd_soft} to {fd_required}")

    # 每次只允许一批短连接在途。两段TCP连接各有独立的四元组。
    peak = connections + in_flight
    # 长连接与一批短连接连续轮换地址，最忙来源的会话数等于向上取整的平均值。
    source_peak = (peak + client_pairs - 1) // client_pairs
    if source_max_connections and source_peak > source_max_connections:
        report = warnings if admission_observe_only else errors
        report.append(f"source_max_connections {source_max_connections} below source peak {source_peak}")
    ports = _ports_per_pair(port_range, reserved_ports)
    minimum = (peak + ports - 1) // ports if ports else None
    if not ports:
        errors.append("no ephemeral ports outside ip_local_reserved_ports")
    else:
        if client_pairs < minimum:
            errors.append(f"need at least {minimum} client source addresses, have {client_pairs}")
        if backend_count < minimum:
            errors.append(f"need at least {minimum} upstream endpoints, have {backend_count}")
        elif minimum > 1:
            warnings.append("upstream capacity assumes balanced routing; a busy endpoint may run out of ports")
        warnings.append("port counts are upper bounds before active sockets, listeners and TIME_WAIT")

    # 两个方向各一块。只统计初始申请量，实际驻留内存和后续扩容需由运行时采样。
    per_session = 2 * (buffer_initial_size or buffer_size)
    if buffer_budget_bytes and peak * per_session > buffer_budget_bytes:
        errors.append(f"buffer budget {buffer_budget_bytes} below initial peak {peak * per_session} bytes")
    return {
        "ok": not errors, "errors": errors, "warnings": warnings,
        "fd_soft": fd_soft, "fd_hard": fd_hard, "fd_required": fd_required,
        "connections": connections, "peak_sessions": peak, "peak_per_source": source_peak,
        "port_range": list(port_range), "reserved_ports": reserved_ports.strip(), "ports_per_pair": ports,
        "client_sources": [client_source(i, client_pairs)[0] for i in range(client_pairs)] if client_pairs > 1 else [],
        "client_pairs": client_pairs, "client_pairs_required": minimum,
        "backend_count": backend_count, "upstream_pairs_required": minimum,
        "initial_buffer_bytes": connections * per_session, "initial_peak_buffer_bytes": peak * per_session,
    }


def inspect_resources(connections, **settings):
    """仅在实际预检时访问Linux进程限制和当前网络命名空间。"""
    import resource

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    ipv4 = Path("/proc/sys/net/ipv4")
    ports = (ipv4 / "ip_local_port_range").read_text(encoding="ascii")
    reserved = (ipv4 / "ip_local_reserved_ports").read_text(encoding="ascii")
    plan = resource_plan(connections, fd_soft=soft, fd_hard=hard,
                         port_range=tuple(map(int, ports.split())), reserved_ports=reserved, **settings)
    plan["load_cpus"] = sorted(os.sched_getaffinity(0))
    # 初始缓冲只代表申请量。按需分配的物理页、套接字和应用内存还需要单独采样。
    for line in Path("/proc/meminfo").read_text(encoding="ascii").splitlines():
        if line.startswith("MemAvailable:"):
            plan["host_available_bytes"] = int(line.split()[1]) * 1024
            if plan["initial_peak_buffer_bytes"] > plan["host_available_bytes"]:
                plan["warnings"].append("initial buffers exceed available host memory if fully touched")
            break
    return plan
