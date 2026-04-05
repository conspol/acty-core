import asyncio

import pytest

from acty_core.core.types import Job, JobId, JobResult
from acty_core.events import EventBus
from acty_core.scheduler import PoolConfig, WorkStealingScheduler

from .utils import ListSource, RecordingSink


class RecordingExecutor:
    def __init__(self) -> None:
        self.executed: list[tuple[str, str]] = []

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        self.executed.append((pool, job.kind))
        return JobResult(job_id=job.id, kind=job.kind, ok=True)


class BlockingExecutor:
    def __init__(self) -> None:
        self.executed: list[tuple[str, str]] = []
        self.follower_started = asyncio.Event()

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        if pool == "seed":
            # Ensure follower pool gets a chance to start at least one job.
            await self.follower_started.wait()
        if pool == "follower":
            self.follower_started.set()
        self.executed.append((pool, job.kind))
        return JobResult(job_id=job.id, kind=job.kind, ok=True)


@pytest.mark.asyncio
async def test_requeue_when_preferred_pending() -> None:
    # follower appears before seed, but seed is preferred and pending -> requeue follower once
    jobs = [
        Job(id=JobId("job-1"), kind="follower"),
        Job(id=JobId("job-2"), kind="seed"),
    ]
    source = ListSource(jobs)

    event_sink = RecordingSink()
    bus = EventBus([event_sink])

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="seed", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
        max_deferrals=1,
    )
    executor = RecordingExecutor()
    report = await scheduler.run(source, executor)

    assert report.requeued == 1
    requeued = [event for event in event_sink.events if event.type == "job_requeued"]
    assert requeued
    payload = requeued[0].payload or {}
    assert payload.get("reason") == "work_steal_deferral"
    assert payload.get("max_deferrals") == 1

    # After requeue, seed should run before follower
    assert executor.executed == [("seed", "seed"), ("seed", "follower")]


@pytest.mark.asyncio
async def test_requeue_failure_falls_back_to_steal(monkeypatch: pytest.MonkeyPatch) -> None:
    jobs = [
        Job(id=JobId("job-1"), kind="follower"),
        Job(id=JobId("job-2"), kind="seed"),
    ]
    source = ListSource(jobs)

    event_sink = RecordingSink()
    bus = EventBus([event_sink])

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="seed", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
        queue_maxsize=1,
        max_deferrals=1,
    )

    original_put_nowait = scheduler._queue.put_nowait

    def _queue_full_on_requeue(item, *args, **kwargs):
        if getattr(item, "deferrals", 0) > 0:
            raise asyncio.QueueFull
        return original_put_nowait(item, *args, **kwargs)

    monkeypatch.setattr(scheduler._queue, "put_nowait", _queue_full_on_requeue)

    executor = RecordingExecutor()
    report = await scheduler.run(source, executor)

    assert report.requeued == 0
    assert not any(event.type == "job_requeued" for event in event_sink.events)
    dropped = [event for event in event_sink.events if event.type == "job_requeue_dropped"]
    assert dropped
    payload = dropped[0].payload or {}
    assert payload.get("reason") == "queue_full"

    started = [event for event in event_sink.events if event.type == "job_started"]
    assert any(event.kind == "follower" and event.payload.get("stolen") is True for event in started)
    assert any(event.kind == "follower" and event.payload.get("preferred_pending", 0) > 0 for event in started)


@pytest.mark.asyncio
async def test_no_requeue_when_max_deferrals_zero() -> None:
    jobs = [
        Job(id=JobId("job-1"), kind="follower"),
        Job(id=JobId("job-2"), kind="seed"),
    ]
    source = ListSource(jobs)

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="seed", preferred_kinds=["seed"], workers=1)],
        max_deferrals=0,
    )
    executor = RecordingExecutor()
    report = await scheduler.run(source, executor)

    assert report.requeued == 0
    # Without requeue, follower executes first
    assert executor.executed == [("seed", "follower"), ("seed", "seed")]


@pytest.mark.asyncio
async def test_worker_steals_when_no_preferred_pending() -> None:
    # Only seed jobs exist; follower pool should steal seed work
    jobs = [
        Job(id=JobId("job-1"), kind="seed"),
        Job(id=JobId("job-2"), kind="seed"),
    ]
    source = ListSource(jobs)

    event_sink = RecordingSink()
    bus = EventBus([event_sink])

    scheduler = WorkStealingScheduler(
        pools=[
            PoolConfig(name="seed", preferred_kinds=["seed"], workers=1),
            PoolConfig(name="follower", preferred_kinds=["follower"], workers=1),
        ],
        event_bus=bus,
    )
    executor = BlockingExecutor()
    await scheduler.run(source, executor)

    # Ensure follower pool started at least one job (stealing).
    started = [event for event in event_sink.events if event.type == "job_started"]
    assert any(event.pool == "follower" for event in started)
    assert any(
        event.pool == "follower" and event.payload.get("stolen") is True
        for event in started
    )


@pytest.mark.asyncio
async def test_run_started_includes_pool_configs() -> None:
    event_sink = RecordingSink()
    bus = EventBus([event_sink])

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="seed", preferred_kinds=["seed"], workers=2)],
        event_bus=bus,
    )

    source = ListSource([])
    executor = RecordingExecutor()
    await scheduler.run(source, executor)

    run_started = next(event for event in event_sink.events if event.type == "run_started")
    assert run_started.payload["pool_configs"][0]["name"] == "seed"
    assert run_started.payload["pool_configs"][0]["workers"] == 2


@pytest.mark.asyncio
async def test_producer_first_requires_unbounded_queue() -> None:
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="seed", preferred_kinds=["seed"], workers=1)],
        producer_first=True,
        queue_maxsize=1,
    )

    source = ListSource([])
    executor = RecordingExecutor()

    with pytest.raises(ValueError):
        await scheduler.run(source, executor)
