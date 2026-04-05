import asyncio

import pytest

from acty_core.core.types import Job, JobId, JobResult
from acty_core.scheduler import PoolConfig, WorkStealingScheduler


class GeneratorSource:
    def __init__(self, count: int) -> None:
        self._count = count

    async def stream_jobs(self):
        for i in range(self._count):
            yield Job(id=JobId(f"job-{i}"), kind="seed")


class SlowExecutor:
    def __init__(self, delay_s: float) -> None:
        self._delay_s = delay_s

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        await asyncio.sleep(self._delay_s)
        return JobResult(job_id=job.id, kind=job.kind, ok=True)


@pytest.mark.asyncio
async def test_bounded_queue_completes_under_pressure() -> None:
    # Small queue + slow executor, but scheduler should still complete without deadlock.
    source = GeneratorSource(10)
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        queue_maxsize=1,
    )
    report = await scheduler.run(source, SlowExecutor(0.005))

    assert report.queued == 10
    assert report.finished == 10
    assert report.failed == 0
