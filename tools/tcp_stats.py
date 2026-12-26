"""在发压区间外记录当前Linux网络命名空间的TCP状态。"""

from contextlib import contextmanager
import json
import os
from pathlib import Path


def _text(path):
    try:
        return Path(path).read_text(encoding="ascii")
    except OSError:
        # 受限环境可以没有相关proc文件。不能把不可读的计数报告成零次。
        return ""


def _number(value):
    return int(value) if value and value.isdecimal() else None


def _fields(text, group):
    # netstat和snmp中，同一组的第一行是字段名，第二行是值。内核版本间列顺序可能不同。
    lines = [line.split()[1:] for line in text.splitlines() if line.startswith(group + ":")]
    if len(lines) != 2 or len(lines[0]) != len(lines[1]):
        return {}
    return dict(zip(*lines))


def snapshot():
    try:
        namespace = os.readlink("/proc/self/ns/net")
    except OSError:
        namespace = None
    status = _text("/proc/net/sockstat")
    tcp = next((line.split()[1:] for line in status.splitlines() if line.startswith("TCP:")), [])
    sockets = dict(zip(tcp[::2], tcp[1::2]))
    ext = _fields(_text("/proc/net/netstat"), "TcpExt")
    snmp = _fields(_text("/proc/net/snmp"), "Tcp")
    return dict(namespace=namespace, time_wait=_number(sockets.get("tw")),
                time_wait_limit=_number(_text("/proc/sys/net/ipv4/tcp_max_tw_buckets").strip()),
                time_wait_overflows=_number(ext.get("TCPTimeWaitOverflow")),
                listen_drops=_number(ext.get("ListenDrops")), listen_overflows=_number(ext.get("ListenOverflows")),
                retransmitted_segments=_number(snmp.get("RetransSegs")))


def delta(before, after):
    # TIME_WAIT是当前数量，允许自然下降。溢出和重传是累计值，回退时该项不能做差。
    if before["namespace"] != after["namespace"]:
        raise ValueError("network namespace changed during the run")
    result = dict(time_wait_start=before["time_wait"], time_wait_end=after["time_wait"])
    for field in ("time_wait_overflows", "listen_drops", "listen_overflows", "retransmitted_segments"):
        first, last = before[field], after[field]
        result[field] = last - first if first is not None and last is not None and last >= first else None
    return result


@contextmanager
def observe(directory):
    # 先于后端、网关进入，后于它们退出。异常轮次也要留下TCP环境，便于核对校时补测。
    before = snapshot()
    changes = {}
    try:
        yield changes
    finally:
        after = snapshot()
        changes.update(delta(before, after))
        record = dict(before=before, after=after, changes=changes)
        (directory / "tcp.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
        if changes["time_wait_overflows"]:
            print(f"{directory.name}: TCPTimeWaitOverflow +{changes['time_wait_overflows']}", flush=True)
