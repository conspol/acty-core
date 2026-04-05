import asyncio

import pytest

from acty_core.core.types import Job, JobId, JobResult
from acty_core.events import EventBus
from acty_core.events.collector import RuntimeStatsCollector
from acty_core.lifecycle import GroupLifecycleController, GroupSpec, GroupTaskKind
from acty_core.scheduler import PoolConfig, WorkStealingScheduler

from .utils import AsyncIterSource, RecordingSink


@pytest.mark.asyncio
async def test_all_lifecycle_events_emitted() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)

    spec = GroupSpec(group_id="g1", followers_total=1, warm_delay_s=0.001, payload={})
    await controller.add_group(spec)

    job = await anext(controller.stream_jobs())
    await controller.mark_primer_started("g1")
    await controller.mark_primer_done("g1")

    await sink.wait_for("followers_ready", count=1, timeout=1.0)

    job = await anext(controller.stream_jobs())
    await controller.mark_follower_done("g1")

    await sink.wait_for("group_done", count=1, timeout=1.0)
    await controller.close()

    event_types = {e.type for e in sink.events}
    expected = {
        "group_activated",
        "warm_delay_start",
        "warm_delay_end",
        "followers_ready",
        "group_done",
    }
    assert expected.issubset(event_types)


@pytest.mark.asyncio
async def test_group_done_payload_summary() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)

    spec = GroupSpec(group_id="g-summary", followers_total=1, warm_delay_s=0.0, payload={})
    await controller.add_group(spec)

    _ = await anext(controller.stream_jobs())
    await controller.mark_primer_started("g-summary")
    await controller.mark_primer_done("g-summary")

    await sink.wait_for("followers_ready", count=1, timeout=1.0)

    _ = await anext(controller.stream_jobs())
    await controller.mark_follower_done("g-summary")

    await sink.wait_for("group_done", count=1, timeout=1.0)
    await controller.close()

    done = next(event for event in sink.events if event.type == "group_done")
    payload = done.payload or {}
    assert payload.get("ok") is True
    assert payload.get("reason") is None
    assert payload.get("followers_total") == 1
    assert payload.get("followers_enqueued") == 1
    assert payload.get("followers_done") == 1
    assert payload.get("followers_failed") == 0
    assert payload.get("followers_succeeded") == 1
    assert payload.get("primer_ok") is True


@pytest.mark.asyncio
async def test_scheduler_events_include_worker_info() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    pools = [PoolConfig(name="test_pool", preferred_kinds=["test"], workers=1)]
    scheduler = WorkStealingScheduler(pools, event_bus=bus)

    class SimpleExecutor:
        async def execute(self, job: Job, *, pool: str) -> JobResult:
            return JobResult(job_id=job.id, kind=job.kind, ok=True)

    async def source():
        yield Job(id=JobId("j1"), kind="test", payload={})

    await scheduler.run(AsyncIterSource(source()), SimpleExecutor())
    await bus.flush()

    started_events = [e for e in sink.events if e.type == "job_started"]
    assert len(started_events) == 1
    assert started_events[0].pool == "test_pool"
    assert "worker" in started_events[0].payload
    assert started_events[0].payload.get("attempt") == 1
    assert started_events[0].payload.get("original_job_id") == started_events[0].job_id


@pytest.mark.asyncio
async def test_event_bus_stats_accuracy() -> None:
    sink = RecordingSink()
    bus = EventBus([sink], queue_size=5, drop_policy="drop_newest", auto_start=False)

    for _ in range(100):
        await bus.emit(type="test")

    await bus.start()
    await bus.flush()
    await bus.stop()

    assert bus.stats.emitted == 100
    assert bus.stats.handled + bus.stats.dropped == 100


@pytest.mark.asyncio
async def test_scheduler_report_accuracy() -> None:
    pools = [PoolConfig(name="main", preferred_kinds=["test"], workers=2)]
    scheduler = WorkStealingScheduler(pools)

    fail_ids = {"j3", "j7"}

    class MixedExecutor:
        async def execute(self, job: Job, *, pool: str) -> JobResult:
            ok = str(job.id) not in fail_ids
            return JobResult(job_id=job.id, kind=job.kind, ok=ok)

    async def source():
        for i in range(10):
            yield Job(id=JobId(f"j{i}"), kind="test", payload={})

    report = await scheduler.run(AsyncIterSource(source()), MixedExecutor())

    assert report.queued == 10
    assert report.started == 10
    assert report.finished == 8
    assert report.failed == 2


@pytest.mark.asyncio
async def test_stats_collector_tracks_dropped_events() -> None:
    sink = RecordingSink()
    bus = EventBus([sink], queue_size=1, drop_policy="drop_newest", auto_start=False)
    collector = RuntimeStatsCollector(dropped_events_provider=lambda: bus.stats.dropped)
    bus.add_sink(collector)

    for _ in range(10):
        await bus.emit(type="test")

    await bus.start()
    await bus.flush()
    await bus.stop()

    snap = collector.snapshot()
    assert snap.dropped_events == bus.stats.dropped
