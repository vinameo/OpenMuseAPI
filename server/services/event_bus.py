"""In-memory pub/sub EventBus for Chrome Side Panel live updates."""
import asyncio
import json
import time
from typing import Any


class EventBus:
    """Broadcasts JSON events to connected /ws/dashboard Side Panel clients."""

    def __init__(self) -> None:
        self._subscribers: set[asyncio.Queue[str]] = set()

    def subscribe(self) -> asyncio.Queue[str]:
        q: asyncio.Queue[str] = asyncio.Queue(maxsize=200)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue[str]) -> None:
        self._subscribers.discard(q)

    async def emit(self, event_type: str, data: Any = None) -> None:
        if not self._subscribers:
            return
        payload = json.dumps(
            {
                "type": event_type,
                "ts": time.time(),
                "data": data or {},
            },
            ensure_ascii=False,
        )
        for q in list(self._subscribers):
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                pass


event_bus = EventBus()
