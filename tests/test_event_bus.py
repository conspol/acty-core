import asyncio

import pytest

from acty_core.events import EventBus

from .utils import RecordingSink


class FailingSink:
    def __init__(self, error: Exception) -> None:
        self.error = error
        self.events = []

    async def handle(self, event) -> None:
        self.events.append(event)
        raise self.error


@pytest.mark.asyncio
async def test_event_bus_seq_and_run_id() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])

    await bus.emit(type="alpha", payload={"x": 1})
    await bus.emit(type="beta", payload={"y": 2})
    await bus.emit(type="gamma", payload={"z": 3})

    assert len(sink.events) == 3
    run_id = sink.events[0].run_id
    assert all(event.run_id == run_id for event in sink.events)
    assert [event.seq for event in sink.events] == [1, 2, 3]
    assert sink.events[0].schema_version == 1


@pytest.mark.asyncio
async def test_event_bus_drop_newest() -> None:
    sink = RecordingSink()
    bus = EventBus([sink], queue_size=1, drop_policy="drop_newest", auto_start=False)

    await bus.emit(type="one")
    await bus.emit(type="two")

    # No consumer running; second emit should be dropped.
    assert bus.stats.dropped == 1


@pytest.mark.asyncio
async def test_event_bus_drop_oldest() -> None:
    sink = RecordingSink()
    bus = EventBus([sink], queue_size=1, drop_policy="drop_oldest", auto_start=False)

    await bus.emit(type="one")
    await bus.emit(type="two")

    # Oldest should be dropped and replaced.
    assert bus.stats.dropped == 1

    # Start consumer to drain and check it receives the newest event.
    await bus.start()
    await asyncio.sleep(0)
    await bus.flush()

    assert any(event.type == "two" for event in sink.events)


@pytest.mark.asyncio
async def test_event_bus_records_sink_errors() -> None:
    err = RuntimeError("boom")
    sink = FailingSink(err)
    bus = EventBus([sink])

    await bus.emit(type="alpha")

    assert bus.stats.errors == 1
    assert bus.errors == [str(err)]
