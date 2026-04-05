import asyncio

import pytest

from acty_core.core.types import Job, JobId, JobResult
from acty_core.events import EventBus
from acty_core.lifecycle import GroupLifecycleController, GroupSpec, GroupTaskKind
from acty_core.scheduler import PoolConfig, WorkStealingScheduler

from .utils import AsyncIterSource, RecordingSink, wait_for_group_absent, wait_for_no_groups


@pytest.mark.asyncio
async def test_event_bus_concurrent_emit_from_multiple_tasks() -> None:
    sink = RecordingSink()
    bus = EventBus([sink], queue_size=100, drop_policy="block")
    await bus.start()

    async def emit_batch(prefix: str, count: int) -> None:
        for i in range(count):
            await bus.emit(type=f"{prefix}_{i}")

    await asyncio.gather(
        emit_batch("a", 50),
        emit_batch("b", 50),
        emit_batch("c", 50),
    )
    await bus.flush()
    await bus.stop()

    assert len(sink.events) == 150
    seqs = [e.seq for e in sink.events]
    assert len(set(seqs)) == 150
    assert max(seqs) - min(seqs) + 1 == 150


@pytest.mark.asyncio
async def test_event_bus_drop_oldest_under_contention() -> None:
    sink = RecordingSink()
    bus = EventBus([sink], queue_size=5, drop_policy="drop_oldest", auto_start=False)

    for i in range(20):
        await bus.emit(type="flood", payload={"i": i})

    await bus.start()
    await bus.flush()
    await bus.stop()

    received_ids = [e.payload["i"] for e in sink.events if e.type == "flood"]
    assert len(received_ids) == 5
    assert set(received_ids) == set(range(15, 20))


@pytest.mark.asyncio
async def test_controller_concurrent_group_operations() -> None:
    controller = GroupLifecycleController()
    group_ids = [f"g{i}" for i in range(20)]

    async def drain_jobs() -> None:
        async for job in controller.stream_jobs():
            group_id = str(job.group_id)
            if job.kind == GroupTaskKind.PRIMER.value:
                await controller.mark_primer_started(group_id)
                await controller.mark_primer_done(group_id)
            elif job.kind == GroupTaskKind.FOLLOWER.value:
                await controller.mark_follower_done(group_id)

    async def add_group_and_followers(gid: str) -> None:
        spec = GroupSpec(group_id=gid, followers_total=None, warm_delay_s=0.0, payload={})
        await controller.add_group(spec)
        await controller.add_followers(gid, [{"f": i} for i in range(10)])
        await controller.close_group(gid)

    drain_task = asyncio.create_task(drain_jobs())
    await asyncio.gather(*(add_group_and_followers(gid) for gid in group_ids))

    await wait_for_no_groups(controller, timeout=5.0)
    assert await controller.list_group_ids() == []

    await controller.close()
    await asyncio.gather(drain_task, return_exceptions=True)


@pytest.mark.asyncio
async def test_controller_mark_done_race_with_close() -> None:
    controller = GroupLifecycleController()
    spec = GroupSpec(group_id="g1", followers_total=None, warm_delay_s=0.0, payload={})
    await controller.add_group(spec)

    job = await anext(controller.stream_jobs())
    assert job.kind == GroupTaskKind.PRIMER.value
    await controller.mark_primer_started("g1")
    await controller.mark_primer_done("g1")
    await asyncio.sleep(0)

    await controller.add_followers("g1", [{"f": i} for i in range(10)])

    async def consume_followers() -> int:
        count = 0
        async for job in controller.stream_jobs():
            if job.kind == GroupTaskKind.FOLLOWER.value:
                await controller.mark_follower_done("g1")
                count += 1
                if count == 10:
                    return count
        return count

    consumer_task = asyncio.create_task(consume_followers())
    close_task = asyncio.create_task(controller.close_group("g1"))

    await asyncio.wait_for(asyncio.gather(consumer_task, close_task), timeout=5.0)

    await wait_for_group_absent(controller, "g1", timeout=5.0)
    assert "g1" not in await controller.list_group_ids()

    await controller.close()


@pytest.mark.asyncio
async def test_scheduler_steals_under_contention() -> None:
    pools = [
        PoolConfig(name="preferred", preferred_kinds=["A"], workers=1),
        PoolConfig(name="stealer1", preferred_kinds=["B"], workers=2),
        PoolConfig(name="stealer2", preferred_kinds=["C"], workers=2),
    ]
    scheduler = WorkStealingScheduler(pools, max_deferrals=3)

    executed = []

    class RecordingExecutor:
        async def execute(self, job: Job, *, pool: str) -> JobResult:
            executed.append(pool)
            if pool == "preferred":
                await asyncio.sleep(0.002)
            else:
                await asyncio.sleep(0)
            return JobResult(job_id=job.id, kind=job.kind, ok=True, group_id=job.group_id)

    async def source():
        for i in range(50):
            yield Job(id=JobId(f"j{i}"), kind="A", payload={})

    report = await scheduler.run(AsyncIterSource(source()), RecordingExecutor())

    assert report.finished == 50
    assert report.failed == 0
    assert "preferred" in executed
    assert any(pool != "preferred" for pool in executed)
