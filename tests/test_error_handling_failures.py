import asyncio

import pytest

from acty_core.core.types import Job, JobId, JobResult
from acty_core.lifecycle import GroupAdmissionScheduler, GroupLifecycleController, GroupSpec, GroupTaskKind
from acty_core.results import ResultFanout, ResultSink
from acty_core.scheduler import PoolConfig, WorkStealingScheduler

from tests.support.asyncio_tools import wait_until

from .utils import AsyncIterSource


@pytest.mark.asyncio
async def test_scheduler_executor_raises_exception() -> None:
    class FailingExecutor:
        def __init__(self) -> None:
            self.call_count = 0

        async def execute(self, job: Job, *, pool: str) -> JobResult:
            self.call_count += 1
            if self.call_count % 3 == 0:
                raise RuntimeError("Simulated failure")
            return JobResult(job_id=job.id, kind=job.kind, ok=True)

    pools = [PoolConfig(name="main", preferred_kinds=["test"], workers=2)]
    scheduler = WorkStealingScheduler(pools)

    async def source():
        for i in range(10):
            yield Job(id=JobId(f"j{i}"), kind="test", payload={})

    report = await scheduler.run(AsyncIterSource(source()), FailingExecutor())

    assert report.queued == 10
    assert report.started == 10
    assert report.failed == 3
    assert report.finished == 7
    assert report.rejected == 0


@pytest.mark.asyncio
async def test_controller_close_during_warm_delay() -> None:
    controller = GroupLifecycleController()
    spec = GroupSpec(group_id="g1", followers_total=5, warm_delay_s=0.05, payload={})
    await controller.add_group(spec)

    job_stream = controller.stream_jobs()
    job = await anext(job_stream)
    assert job.kind == GroupTaskKind.PRIMER.value
    await controller.mark_primer_started("g1")
    await controller.mark_primer_done("g1")
    await job_stream.aclose()

    await asyncio.wait_for(controller.close(), timeout=1.0)
    with pytest.raises(StopAsyncIteration):
        await asyncio.wait_for(anext(controller.stream_jobs()), timeout=0.1)


@pytest.mark.asyncio
async def test_result_fanout_continues_after_sink_exception() -> None:
    class FailingSink(ResultSink):
        async def handle(self, result: JobResult) -> None:
            raise RuntimeError("Sink failure")

    class RecordingSink(ResultSink):
        def __init__(self) -> None:
            self.results = []

        async def handle(self, result: JobResult) -> None:
            self.results.append(result)

    failing = FailingSink()
    recording = RecordingSink()
    fanout = ResultFanout([failing, recording])

    result = JobResult(job_id=JobId("j1"), kind="test", ok=True)
    await fanout.handle(result)

    assert len(recording.results) == 1


@pytest.mark.asyncio
async def test_admission_recovers_from_controller_add_group_failure() -> None:
    class FailingController:
        def __init__(self) -> None:
            self.fail_next = True
            self.added = []
            self._done = {}

        async def add_group(self, spec, **kwargs):
            if self.fail_next:
                self.fail_next = False
                raise RuntimeError("Controller failure")
            self.added.append(spec.group_id)
            event = self._done.setdefault(spec.group_id, asyncio.Event())
            event.set()
            return None

        async def wait_group_done(self, group_id: str) -> None:
            await self._done[group_id].wait()

        async def close_group(self, group_id: str) -> None:
            event = self._done.setdefault(group_id, asyncio.Event())
            event.set()

    controller = FailingController()
    admission = GroupAdmissionScheduler(
        controller=controller,
        max_active_groups=5,
        tick_interval_s=0.01,
    )

    await admission.start()
    spec1 = GroupSpec(group_id="g1", followers_total=1, payload={})
    spec2 = GroupSpec(group_id="g2", followers_total=1, payload={})

    await admission.submit_group(spec1)
    await admission.submit_group(spec2)

    await wait_until(lambda: "g2" in controller.added, timeout=2.0, interval=0.01)
    assert "g1" not in controller.added

    await admission.close()
