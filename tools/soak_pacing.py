"""按单调时钟安排短连接，保留实际完成量和未发送量。"""

import asyncio
import time


def due_batch(next_index, ready, rate, burst, target):
    """返回本次要发的编号区间，赶不上计划时跳过已经过去的批次。"""
    slot = int(max(0.0, ready) * rate) // burst * burst
    first = min(target, max(next_index, slot))
    return range(first, min(first + burst, target))


async def paced_requests(request, *, started, duration, rate, burst):
    # 每个编号的计划时间相对于共同起点计算，单个请求耗时不会使后面的整轮不断漂移。
    target = duration * rate
    next_index = sent = 0
    max_lag = 0.0
    while next_index < target:
        await asyncio.sleep(max(0.0, started + next_index / rate - time.monotonic()))
        elapsed = time.monotonic() - started
        if elapsed >= duration:
            break
        batch = due_batch(next_index, elapsed, rate, burst, target)
        max_lag = max(max_lag, elapsed - batch.start / rate)
        if len(batch) == 1:
            await request(batch.start)
        else:
            # 等待本批完成，限制在途请求数。过载时保留缺口，禁止补发形成额外突发。
            async with asyncio.TaskGroup() as tasks:
                for sequence in batch:
                    tasks.create_task(request(sequence))
        sent += len(batch)
        next_index = batch.stop
    return {"target_short_requests": target, "short_deficit": target - sent,
            "short_target_met": target == sent, "short_max_lag_ms": round(1000 * max_lag, 3)}
