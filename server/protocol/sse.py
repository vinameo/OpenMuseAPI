"""SSE heartbeat wrapper that emits keepalive comments without cancelling the upstream stream."""
from __future__ import annotations

import asyncio
from typing import AsyncIterator

from server.config import SSE_HEARTBEAT_INTERVAL_S


async def sse_with_heartbeat(
    chunks: AsyncIterator[str],
    *,
    interval_s: float | None = None,
) -> AsyncIterator[str]:
    """Yield SSE payload strings from `chunks`, emitting `: keepalive` when idle."""
    period = SSE_HEARTBEAT_INTERVAL_S if interval_s is None else max(0.0, float(interval_s))
    if period <= 0:
        async for item in chunks:
            yield item
        return

    q: asyncio.Queue[tuple[str, object]] = asyncio.Queue()

    async def _pump() -> None:
        try:
            async for item in chunks:
                await q.put(("data", item))
        except BaseException as exc:
            await q.put(("err", exc))
        finally:
            await q.put(("done", None))

    task = asyncio.create_task(_pump())
    try:
        while True:
            try:
                kind, val = await asyncio.wait_for(q.get(), timeout=period)
            except asyncio.TimeoutError:
                yield ": keepalive\n\n"
                continue
            if kind == "data":
                yield str(val)
            elif kind == "err":
                raise val  # type: ignore[misc]
            else:
                break
    finally:
        if not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        aclose = getattr(chunks, "aclose", None)
        if callable(aclose):
            try:
                await aclose()
            except Exception:
                pass
