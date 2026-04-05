import asyncio

import pytest

from acty_core.core.types import Job, JobId, JobResult
from acty_core.events import EventBus
from acty_core.lifecycle import GroupAdmissionScheduler, GroupLifecycleController, GroupSpec, GroupTaskKind
from acty_core.scheduler import PoolConfig, WorkStealingScheduler

from tests.support.asyncio_tools import wait_until

from .utils import AsyncIterSource, RecordingSink, wait_for_group_absent


@pytest.mark.asyncio
async def test_controller_group_with_zero_followers() -> None:
    controller = GroupLifecycleController()
    spec = GroupSpec(group_id="g1", followers_total=0, warm_delay_s=0.0, payload={})
    await controller.add_group(spec)

    job = await anext(controller.stream_jobs())
    assert job.kind == GroupTaskKind.PRIMER.value
    await controller.mark_primer_started("g1")
    await controller.mark_primer_done("g1")

    await wait_for_group_absent(controller, "g1", timeout=1.0)
    await controller.close()


@pytest.mark.asyncio
async def test_admission_single_group_capacity() -> None:
    class ControlledController:
        def __init__(self) -> None:
            self.added: list[str] = []
            self._done: dict[str, asyncio.Event] = {}

        async def add_group(self, spec, **kwargs):
            self.added.append(spec.group_id)
            self._done.setdefault(spec.group_id, asyncio.Event())
            return None

        async def wait_group_done(self, group_id: str) -> None:
            await self._done[group_id].wait()

        async def close_group(self, group_id: str) -> None:
            self._done.setdefault(group_id, asyncio.Event()).set()

    controller = ControlledController()
    admission = GroupAdmissionScheduler(
        controller=controller,
        max_active_groups=1,
        tick_interval_s=0.01,
    )

    await admission.start()

    for i in range(3):
        spec = GroupSpec(group_id=f"g{i}", followers_total=1, payload={})
        await admission.submit_group(spec)

    # Wait for the first group to be admitted and ensure no second admission occurs
    await wait_until(lambda: len(controller.added) >= 1, timeout=1.0)
    await asyncio.sleep(0.01)
    assert controller.added == ["g0"]
    assert admission.active_count == 1

    # Retire each active group and ensure admission proceeds one at a time
    await controller.close_group("g0")
    await wait_until(lambda: len(controller.added) >= 2, timeout=1.0)
    assert controller.added == ["g0", "g1"]
    assert admission.active_count <= 1

    await controller.close_group("g1")
    await wait_until(lambda: len(controller.added) >= 3, timeout=1.0)
    assert controller.added == ["g0", "g1", "g2"]

    await controller.close_group("g2")
    await admission.close()


@pytest.mark.asyncio
async def test_controller_many_groups() -> None:
    controller = GroupLifecycleController()
    group_ids = [f"g{i}" for i in range(200)]

    async def drain():
        processed = 0
        async for job in controller.stream_jobs():
            group_id = str(job.group_id)
            if job.kind == GroupTaskKind.PRIMER.value:
                await controller.mark_primer_started(group_id)
                await controller.mark_primer_done(group_id)
                processed += 1
            elif job.kind == GroupTaskKind.FOLLOWER.value:
                await controller.mark_follower_done(group_id)
        return processed

    drain_task = asyncio.create_task(drain())

    for gid in group_ids:
        spec = GroupSpec(group_id=gid, followers_total=None, warm_delay_s=0.0, payload={})
        await controller.add_group(spec)
        await controller.close_group(gid)

    for gid in group_ids:
        await wait_for_group_absent(controller, gid, timeout=2.0)

    await controller.close()
    processed = await asyncio.gather(drain_task, return_exceptions=True)
    assert processed[0] == len(group_ids)
    assert await controller.list_group_ids() == []


@pytest.mark.asyncio
async def test_scheduler_high_volume_jobs() -> None:
    pools = [PoolConfig(name="main", preferred_kinds=["test"], workers=5)]
    scheduler = WorkStealingScheduler(pools)

    executed = 0

    class CountingExecutor:
        async def execute(self, job: Job, *, pool: str) -> JobResult:
            nonlocal executed
            executed += 1
            return JobResult(job_id=job.id, kind=job.kind, ok=True)

    async def source():
        for i in range(2000):
            yield Job(id=JobId(f"j{i}"), kind="test", payload={})

    report = await scheduler.run(AsyncIterSource(source()), CountingExecutor())

    assert report.finished == 2000
    assert report.failed == 0
    assert executed == 2000


@pytest.mark.asyncio
async def test_event_bus_high_frequency_emit() -> None:
    sink = RecordingSink()
    bus = EventBus([sink], queue_size=1000, drop_policy="drop_oldest")

    total = 5000
    for i in range(total):
        await bus.emit(type="highfreq", payload={"i": i})

    await bus.flush()
    await bus.stop()

    assert sink.events
    assert sink.events[-1].payload["i"] == total - 1


@pytest.mark.asyncio
async def test_warm_delay_zero() -> None:
    controller = GroupLifecycleController()
    spec = GroupSpec(group_id="g1", followers_total=5, warm_delay_s=0.0, payload={})
    await controller.add_group(spec)

    job = await anext(controller.stream_jobs())
    assert job.kind == GroupTaskKind.PRIMER.value
    await controller.mark_primer_started("g1")
    await controller.mark_primer_done("g1")

    follower = await asyncio.wait_for(anext(controller.stream_jobs()), timeout=0.5)
    assert follower.kind == GroupTaskKind.FOLLOWER.value
    await controller.close()


@pytest.mark.asyncio
async def test_warm_delay_cancelled_mid_sleep() -> None:
    controller = GroupLifecycleController()
    spec = GroupSpec(group_id="g1", followers_total=5, warm_delay_s=0.2, payload={})
    await controller.add_group(spec)

    job = await anext(controller.stream_jobs())
    assert job.kind == GroupTaskKind.PRIMER.value
    await controller.mark_primer_started("g1")
    await controller.mark_primer_done("g1")

    await asyncio.sleep(0.01)
    await controller.cancel_group("g1", reason="test")

    await wait_for_group_absent(controller, "g1", timeout=1.0)
    await controller.close()
