"""长连接测试的网关资源快照与收尾检查。"""

import re


def sessions(metrics):
    # 逐个读取的原子计数可能来自相邻时刻。运行中用于观察，严格归零检查只在降载后执行。
    backends = {}
    for name, value in metrics.items():
        match = re.fullmatch(r'fluxgate_backend_active_connections\{backend="([^"]+)"\}', name)
        if match:
            backends[match[1]] = value
    if not backends:
        raise ValueError("missing backend connection gauges")
    return {
        "in_use": metrics["fluxgate_connections_in_use"],
        "pending": metrics["fluxgate_pending_connections"],
        "connecting": metrics['fluxgate_sessions{state="connecting"}'],
        "forwarding": metrics['fluxgate_sessions{state="forwarding"}'],
        "backend_active": backends,
        "buffer_bytes": metrics["fluxgate_buffer_bytes"],
        "cached_sessions": metrics["fluxgate_session_cached"],
        "resize_denied": metrics["fluxgate_buffer_resize_denied_total"],
        "accept_exhaustion": metrics["fluxgate_accept_resource_exhaustion_total"],
        "backoff": metrics["fluxgate_admission_backoff"],
        "connect_failures": metrics["fluxgate_upstream_connect_failures_total"],
        "rejected": sum(v for key, v in metrics.items() if key.startswith("fluxgate_connections_rejected_total{")),
    }


def reclaimed(sample, baseline_fds):
    # 已归还缓冲后，内存分配器仍可能保留空闲内存，不能用RSS判定会话是否泄漏。
    return (sample["fd_count"] <= baseline_fds + 4
            and not any(sample[key] for key in ("in_use", "pending", "connecting", "forwarding", "buffer_bytes"))
            and not any(sample["backend_active"].values()))


def check_totals(final, expected):
    # 业务端口无探针，每条长连接和每个成功短请求应恰好对应一次接入和一次正常关闭。
    errors = ("connections_in_use", "active", "connecting", "rejected", "connect_failures", "accept_resource_exhaustion")
    abnormal = {key: value for key, value in final.items()
                if key.startswith("closed_") and key != "closed_end_of_stream" and value}
    if (any(final[key] for key in errors) or abnormal or final["accepted"] != expected
            or final["closed_end_of_stream"] != expected):
        raise AssertionError(f"expected {expected} clean sessions, got {final}")
