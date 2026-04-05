"""Event bus with optional buffering and drop policies."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections import deque
from dataclasses import dataclass
from typing import Iterable, Literal

import structlog

from acty_core.events.sinks.base import EventSink
from acty_core.events.types import Event

DropPolicy = Literal["block", "drop_newest", "drop_oldest"]

logger = structlog.get_logger(__name__)


@dataclass
class EventBusStats:
    emitted: int = 0
    dropped: int = 0
    handled: int = 0
    errors: int = 0


class EventBus:
    """Fan-out bus for events with optional buffering."""

    def __init__(
        self,
        sinks: Iterable[EventSink] | None = None,
        *,
        queue_size: int = 0,
        drop_policy: DropPolicy = "block",
        auto_start: bool = True,
        error_limit: int = 100,
        raise_on_sink_error: bool = False,
        run_id: str | None = None,
        schema_version: int = 1,
    ) -> None:
        self._sinks = list(sinks or [])
        self._queue: asyncio.Queue[Event] | None = (
            asyncio.Queue(maxsize=queue_size) if queue_size > 0 else None
        )
        self._drop_policy = drop_policy
        self._auto_start = auto_start
        self._task: asyncio.Task[None] | None = None
        self._stats = EventBusStats()
        self._errors = deque(maxlen=error_limit)
        self._raise_on_sink_error = raise_on_sink_error
        self._stop_sentinel: Event | None = None
        self._run_id = run_id or uuid.uuid4().hex
        self._schema_version = schema_version
        self._seq = 0

    @property
    def stats(self) -> EventBusStats:
        return self._stats

    @property
    def errors(self) -> list[str]:
        return list(self._errors)

    @property
    def run_id(self) -> str:
        return self._run_id

    @property
    def schema_version(self) -> int:
        return self._schema_version

    def add_sink(self, sink: EventSink) -> None:
        self._sinks.append(sink)

    async def start(self) -> None:
        if self._queue is None:
            return
        if self._task is not None and not self._task.done():
            return
        self._stop_sentinel = self._new_event(type="_stop")
        self._task = asyncio.create_task(self._run())
        logger.info(
            "Event bus started",
            run_id=self._run_id,
            drop_policy=self._drop_policy,
            queue_size=self._queue.maxsize if self._queue is not None else 0,
        )

    async def stop(self) -> None:
        if self._queue is None:
            return
        if self._task is None:
            return
        if self._stop_sentinel is None:
            self._stop_sentinel = self._new_event(type="_stop")
        await self._queue.put(self._stop_sentinel)
        await self._task
        self._task = None
        logger.info(
            "Event bus stopped",
            run_id=self._run_id,
            drop_policy=self._drop_policy,
        )

    async def flush(self) -> None:
        if self._queue is None:
            return
        if self._task is None and self._auto_start:
            await self.start()
        await self._queue.join()

    def _new_event(self, *, type: str, **kwargs) -> Event:
        self._seq += 1
        return Event(
            schema_version=self._schema_version,
            run_id=self._run_id,
            seq=self._seq,
            ts=time.time(),
            type=type,
            **kwargs,
        )

    async def emit(self, type: str, **kwargs) -> None:
        """Create and emit an event. Payload and identifiers are passed via kwargs."""
        self._stats.emitted += 1
        event = self._new_event(type=type, **kwargs)

        if self._queue is None:
            await self._dispatch(event)
            return

        if self._task is None and self._auto_start:
            await self.start()

        if self._drop_policy == "block":
            await self._queue.put(event)
            return

        if self._drop_policy == "drop_newest":
            if self._queue.full():
                self._stats.dropped += 1
                logger.debug(
                    "Event dropped (drop_newest)",
                    run_id=self._run_id,
                    event_type=type,
                    drop_policy=self._drop_policy,
                )
                return
            self._queue.put_nowait(event)
            return

        if self._drop_policy == "drop_oldest":
            if self._queue.full():
                try:
                    _ = self._queue.get_nowait()
                    self._queue.task_done()
                except asyncio.QueueEmpty:
                    logger.debug(
                        "Event queue empty while dropping oldest",
                        run_id=self._run_id,
                        event_type=type,
                        drop_policy=self._drop_policy,
                        queue_maxsize=self._queue.maxsize,
                        queue_size=self._queue.qsize(),
                    )
                self._stats.dropped += 1
                logger.debug(
                    "Event dropped (drop_oldest)",
                    run_id=self._run_id,
                    event_type=type,
                    drop_policy=self._drop_policy,
                )
            self._queue.put_nowait(event)
            return

        raise ValueError(f"Unknown drop_policy: {self._drop_policy}")

    async def _run(self) -> None:
        if self._queue is None:
            return
        while True:
            event = await self._queue.get()
            try:
                if self._stop_sentinel is not None and event is self._stop_sentinel:
                    return
                await self._dispatch(event)
            finally:
                self._queue.task_done()

    async def _dispatch(self, event: Event) -> None:
        for sink in self._sinks:
            try:
                await sink.handle(event)
            except Exception as exc:  # noqa: BLE001 - isolated sink errors
                self._stats.errors += 1
                self._errors.append(str(exc))
                logger.exception(
                    "Event sink error",
                    run_id=event.run_id,
                    seq=event.seq,
                    event_type=event.type,
                    sink=type(sink).__name__,
                )
                if self._raise_on_sink_error:
                    raise
        self._stats.handled += 1
