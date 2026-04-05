"""Queue-backed event sink for TUI/CLI tooling."""

from __future__ import annotations

import asyncio

from acty_core.events.sinks.base import EventSink
from acty_core.events.types import Event


class EventQueueSink(EventSink):
    def __init__(self, queue: asyncio.Queue[Event]) -> None:
        self._queue = queue

    async def handle(self, event: Event) -> None:
        try:
            self._queue.put_nowait(event)
        except asyncio.QueueFull:
            return
