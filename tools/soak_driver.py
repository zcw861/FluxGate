"""可选的独立短连接发压进程，与心跳端共用本机单调时钟。"""

import asyncio
from collections import Counter
from contextlib import contextmanager
import multiprocessing
import os
from pathlib import Path

from baseline import process_sample


def _drive(channel, port, settings):
    # spawn创建全新解释器，不继承长连接、事件循环以及监听套接字。
    from soak import churn

    with channel:
        channel.send(os.getpid())
        start = channel.recv()
        short = Counter()
        before = process_sample(Path("/proc/self"))
        report = asyncio.run(churn(port, started=start, histogram=short, **settings))
        after = process_sample(Path("/proc/self"))
        report["short_driver"] = {"pid": os.getpid(), "cpus": sorted(os.sched_getaffinity(0)),
                                  "cpu_seconds": after["cpu_seconds"] - before["cpu_seconds"],
                                  "final_rss_kib": after["rss_kib"]}
        channel.send((report, short))


@contextmanager
def short_driver(port, settings):
    context = multiprocessing.get_context("spawn")
    parent, child = context.Pipe()
    process = context.Process(target=_drive, args=(child, port, settings))
    with parent, child:
        process.start()
        child.close()
        try:
            if not parent.poll(10) or parent.recv() != process.pid:
                raise RuntimeError("short-connection driver did not start")

            async def drive(started, histogram):
                # 只交换起点和最终直方图，不为每个请求跨进程同步。
                parent.send(started)
                async with asyncio.timeout(settings["duration"] + 10):
                    report, counts = await asyncio.to_thread(parent.recv)
                if sum(counts.values()) + report["short_deficit"] != report["target_short_requests"]:
                    raise AssertionError("independent short request total mismatch")
                histogram.update(counts)
                return report

            yield drive
        finally:
            # 异常退出时先让子进程结束，确保仍在等结果的线程也能收到EOF。
            if process.is_alive():
                process.join(timeout=1)
            if process.is_alive():
                process.terminate()
                process.join(timeout=2)
            if process.is_alive():
                process.kill()
                process.join()
            process.close()
