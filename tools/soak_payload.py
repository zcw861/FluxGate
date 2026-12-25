"""容量测试夹具使用的固定大响应，只在显式启用的回环后端处理。"""

import asyncio
from collections import Counter
import math
import time

from merge_soak import PAYLOAD_BYTES, summarize


PAYLOAD_PATH = "/fixture/payload"
BLOCK = bytes(range(256)) * 16
PAYLOAD = BLOCK * (PAYLOAD_BYTES // len(BLOCK))
REQUEST = f"GET {PAYLOAD_PATH} HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n".encode("ascii")


async def read_payload(reader, slow):
    header = await reader.readuntil(b"\r\n\r\n")
    lines = header.lower().split(b"\r\n")
    if (lines[0].split()[:2] != [b"http/1.1", b"200"]
            or f"content-length: {len(PAYLOAD)}".encode("ascii") not in lines):
        raise AssertionError("unexpected payload status or length")
    for _ in range(len(PAYLOAD) // len(BLOCK)):
        if await reader.readexactly(len(BLOCK)) != BLOCK:
            raise AssertionError("corrupt response body")
        if slow:
            await asyncio.sleep(0.002)


async def payload_load(clients, *, started, duration, slow, histogram=None):
    # 复用已预热的连接，每个会话每秒一次，在一秒内错开。调度落后一整秒时该轮失败。
    # 多个发压端合并时需要各毫秒桶原始数量，本机单独运行只取摘要。
    latencies = Counter() if histogram is None else histogram

    async def transfer(position, reader, writer):
        for second in range(duration):
            due = started + second + position / len(clients)
            await asyncio.sleep(max(0, due - time.monotonic()))
            begin = time.monotonic()
            if begin >= min(due + 1, started + duration):
                raise AssertionError("missed payload interval")
            async with asyncio.timeout(5):
                writer.write(REQUEST)
                await writer.drain()
                await read_payload(reader, slow)
            latencies[math.ceil((time.monotonic() - begin) * 1000)] += 1

    async with asyncio.TaskGroup() as tasks:
        for pos, (_, reader, writer) in enumerate(clients):
            tasks.create_task(transfer(pos, reader, writer))
    return {"sessions": len(clients), "bytes": sum(latencies.values()) * len(PAYLOAD), **summarize(latencies)}
