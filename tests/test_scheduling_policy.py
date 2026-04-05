import asyncio

import pytest

from acty_core.core.types import Job, JobId, JobResult
from acty_core.scheduler import PoolConfig, WorkStealingScheduler
from acty_core.scheduler.policies import SchedulingPolicy

from .utils import AsyncIterSource


@pytest.mark.asyncio
async def test_custom_scheduling_policy_rejects_jobs() -> None:
    class RejectOddPolicy(SchedulingPolicy):
        def admit(self, job: Job) -> bool:
            return int(str(job.id).split("j")[1]) % 2 == 0

        def queue_name(self, job: Job) -> str:
            return job.kind

        def on_job_started(self, job: Job) -> None:
            return None

        def on_job_finished(self, job: Job, ok: bool) -> None:
            return None

    pools = [PoolConfig(name="main", preferred_kinds=["test"], workers=2)]
    scheduler = WorkStealingScheduler(pools, policy=RejectOddPolicy())

    executed: list[str] = []

    class RecordingExecutor:
        async def execute(self, job: Job, *, pool: str) -> JobResult:
            executed.append(str(job.id))
            await asyncio.sleep(0)
            return JobResult(job_id=job.id, kind=job.kind, ok=True)

    async def source():
        for i in range(10):
            yield Job(id=JobId(f"j{i}"), kind="test", payload={})

    report = await scheduler.run(AsyncIterSource(source()), RecordingExecutor())

    assert report.rejected == 5
    assert report.queued == 5
    assert report.finished == 5
    assert all(int(jid.split("j")[1]) % 2 == 0 for jid in executed)
