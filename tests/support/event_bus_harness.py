from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import pytest

from acty_core.events import EventBus


class RecordingEventSink:
    """Capture events in-memory and allow waiting for specific types."""

    def __init__(self) -> None:
        self.events: list[Any] = []
        self._cond = asyncio.Condition()

    async def handle(self, event: Any) -> None:
        async with self._cond:
            self.events.append(event)
            self._cond.notify_all()

    async def wait_for(self, event_type: Any, count: int, timeout: float = 1.0) -> None:
        async with self._cond:
            await asyncio.wait_for(
                self._cond.wait_for(
                    lambda: sum(1 for e in self.events if e.type == event_type) >= count
                ),
                timeout=timeout,
            )


@pytest.fixture
def recording_event_sink() -> RecordingEventSink:
    return RecordingEventSink()


@pytest.fixture(name="recording_sink")
def recording_sink_fixture(recording_event_sink: RecordingEventSink) -> RecordingEventSink:
    return recording_event_sink


@pytest.fixture
def event_bus_factory():
    def _factory(sinks=None, **kwargs):
        return EventBus(sinks or [], **kwargs)

    return _factory


@asynccontextmanager
async def run_event_bus(bus: EventBus) -> AsyncIterator[EventBus]:
    await bus.start()
    try:
        yield bus
    finally:
        await bus.flush()
        await bus.stop()


@pytest.fixture
def event_bus_runner():
    return run_event_bus


@pytest.fixture
def event_bus(recording_event_sink: RecordingEventSink, event_bus_factory):
    return event_bus_factory([recording_event_sink])
