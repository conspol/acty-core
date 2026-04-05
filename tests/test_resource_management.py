import asyncio

import pytest

from acty_core.core.types import Job, JobId, JobResult
from acty_core.lifecycle import GroupAdmissionScheduler, GroupLifecycleController, GroupSpec, GroupTaskKind
from acty_core.results import AwaitableResultSink
from acty_core.scheduler import PoolConfig, WorkStealingScheduler

from tests.support.asyncio_tools import wait_until, wait_until_async

from .utils import AsyncIterSource


async def wait_for_admission_empty(admission: GroupAdmissionScheduler, *, timeout: float = 1.0) -> None:
    await wait_until(
        lambda: admission.pending_count == 0 and admission.active_count == 0,
        timeout=timeout,
        on_timeout=lambda: (
            f"admission not empty: pending={admission.pending_count} active={admission.active_count}"
        ),
    )


@pytest.mark.asyncio
async def test_controller_no_warm_task_leak() -> None:
    controller = GroupLifecycleController()
    job_stream = controller.stream_jobs()

    for i in range(20):
        group_id = f"g{i}"
        spec = GroupSpec(group_id=group_id, followers_total=5, warm_delay_s=0.5, payload={})
        await controller.add_group(spec)

        job = await anext(job_stream)
        assert job.kind == GroupTaskKind.PRIMER.value
        await controller.mark_primer_started(group_id)
        await controller.mark_primer_done(group_id)

        await controller.cancel_group(group_id, reason="test")

    async def _warm_tasks_cleared() -> bool:
        stats = await controller.get_stats()
        return stats.warm_tasks == 0

    await wait_until_async(
        _warm_tasks_cleared,
        timeout=1.0,
        on_timeout=lambda: "warm tasks still present",
    )
    await controller.close()


@pytest.mark.asyncio
async def test_controller_stream_ends_on_close() -> None:
    controller = GroupLifecycleController()
    job_stream = controller.stream_jobs()

    spec = GroupSpec(group_id="g1", followers_total=1, warm_delay_s=0.2, payload={})
    await controller.add_group(spec)
    job = await anext(job_stream)
    assert job.kind == GroupTaskKind.PRIMER.value
    await controller.mark_primer_started("g1")
    await controller.mark_primer_done("g1")

    await controller.close()
    with pytest.raises(StopAsyncIteration):
        await anext(job_stream)


@pytest.mark.asyncio
async def test_awaitable_sink_future_cleanup() -> None:
    sink = AwaitableResultSink()

    futures = [sink.register(JobId(f"j{i}")) for i in range(100)]
    sink.cancel_pending()

    assert all(f.done() and f.cancelled() for f in futures)
    assert sink._futures == {}


@pytest.mark.asyncio
async def test_admission_close_completes() -> None:
    class MockController:
        def __init__(self) -> None:
            self._done = {}

        async def add_group(self, spec, **kwargs):
            self._done.setdefault(spec.group_id, asyncio.Event())
            return None

        async def wait_group_done(self, group_id: str) -> None:
            await self._done[group_id].wait()

        async def close_group(self, group_id: str) -> None:
            self._done.setdefault(group_id, asyncio.Event()).set()

    controller = MockController()
    admission = GroupAdmissionScheduler(
        controller=controller,
        max_active_groups=2,
        tick_interval_s=0.01,
    )

    await admission.start()
    for i in range(3):
        await admission.submit_group(GroupSpec(group_id=f"g{i}", followers_total=1, payload={}))

    await admission.close_all_groups()
    await wait_for_admission_empty(admission, timeout=1.0)
    await asyncio.wait_for(admission.close(), timeout=1.0)


@pytest.mark.asyncio
async def test_scheduler_bounded_queue_backpressure() -> None:
    producer_done = asyncio.Event()
    release = asyncio.Event()

    class BlockingExecutor:
        async def execute(self, job: Job, *, pool: str) -> JobResult:
            if job.id == JobId("j0"):
                await release.wait()
            return JobResult(job_id=job.id, kind=job.kind, ok=True)

    async def source():
        try:
            for i in range(3):
                yield Job(id=JobId(f"j{i}"), kind="test", payload={})
        finally:
            producer_done.set()

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="slow", preferred_kinds=["test"], workers=1)],
        queue_maxsize=1,
    )

    run_task = asyncio.create_task(scheduler.run(AsyncIterSource(source()), BlockingExecutor()))

    await wait_until(
        lambda: scheduler.stats().queue_depth > 0,
        timeout=1.0,
        on_timeout=lambda: f"queue depth did not increase (depth={scheduler.stats().queue_depth})",
    )
    assert not producer_done.is_set()

    release.set()
    report = await asyncio.wait_for(run_task, timeout=2.0)

    assert producer_done.is_set()
    assert report.finished == 3
    assert report.failed == 0


@pytest.mark.asyncio
async def test_scheduler_session_close_completes() -> None:
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="main", preferred_kinds=["test"], workers=1)],
    )

    class Executor:
        async def execute(self, job: Job, *, pool: str) -> JobResult:
            return JobResult(job_id=job.id, kind=job.kind, ok=True)

    async with scheduler.session(Executor()) as session:
        await session.submit(Job(id=JobId("j1"), kind="test"))
        await session.submit(Job(id=JobId("j2"), kind="test"))
        report = await asyncio.wait_for(session.close(), timeout=1.0)
        assert report.finished == 2
        with pytest.raises(RuntimeError):
            await session.submit(Job(id=JobId("j3"), kind="test"))
