import asyncio

import pytest

from acty_core.events.sinks.queue import EventQueueSink
from acty_core.events.types import Event


def _event(seq: int) -> Event:
    return Event(schema_version=1, run_id="run", seq=seq, ts=0.0, type="job_queued")


@pytest.mark.asyncio
async def test_event_queue_sink_enqueues() -> None:
    queue: asyncio.Queue[Event] = asyncio.Queue(maxsize=1)
    sink = EventQueueSink(queue)
    event = _event(1)

    await sink.handle(event)

    assert queue.get_nowait() == event


@pytest.mark.asyncio
async def test_event_queue_sink_drops_when_full() -> None:
    queue: asyncio.Queue[Event] = asyncio.Queue(maxsize=1)
    sink = EventQueueSink(queue)
    first = _event(1)
    second = _event(2)

    await sink.handle(first)
    await sink.handle(second)

    assert queue.qsize() == 1
    assert queue.get_nowait() == first
