import asyncio

import pytest

from acty_core.core.types import Job, JobResult
from acty_core.lifecycle import (
    FollowerFailurePolicy,
    FollowerRetryDecision,
    GroupLifecycleController,
    GroupSpec,
    GroupTaskKind,
)
from acty_core.results import AsyncQueueResultSink
from acty_core.scheduler import PoolConfig, WorkStealingScheduler


class RetryExecutor:
    def __init__(self, controller: GroupLifecycleController) -> None:
        self._controller = controller
        self._follower_attempts = 0

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        group_id = str(job.group_id) if job.group_id is not None else ""
        if job.kind == GroupTaskKind.PRIMER.value:
            await self._controller.mark_primer_started(group_id)
            await self._controller.mark_primer_done(group_id)
            return JobResult(job_id=job.id, kind=job.kind, ok=True, group_id=job.group_id)

        if job.kind == GroupTaskKind.FOLLOWER.value:
            if self._follower_attempts == 0:
                self._follower_attempts += 1
                await self._controller.mark_follower_failed(
                    group_id,
                    RuntimeError("follower-fail"),
                    payload=job.payload,
                    job_id=job.id,
                    follower_id="f1",
                )
                return JobResult(job_id=job.id, kind=job.kind, ok=False, error="follower-fail")
            await self._controller.mark_follower_done(group_id)
            return JobResult(job_id=job.id, kind=job.kind, ok=True, group_id=job.group_id)

        return JobResult(job_id=job.id, kind=job.kind, ok=True)


async def _collect(queue: asyncio.Queue[JobResult | None], expected: int) -> list[JobResult]:
    results: list[JobResult] = []
    while len(results) < expected:
        item = await asyncio.wait_for(queue.get(), timeout=1.0)
        if item is None:
            queue.task_done()
            break
        results.append(item)
        queue.task_done()
    return results


@pytest.mark.asyncio
async def test_retry_results_stream_includes_failed_and_success() -> None:
    async def on_retry(group_id, attempt, error, payload, meta, follower_id=None):
        return FollowerRetryDecision(payload={"retry": attempt}, delay_s=0.0)

    controller = GroupLifecycleController(
        follower_failure_policy=FollowerFailurePolicy.RETRY,
        follower_retry_callback=on_retry,
    )
    result_sink = AsyncQueueResultSink()
    scheduler = WorkStealingScheduler(
        pools=[
            PoolConfig(name="primer", preferred_kinds=["primer"], workers=1),
            PoolConfig(name="follower", preferred_kinds=["follower"], workers=1),
        ],
        result_sink=result_sink,
    )
    executor = RetryExecutor(controller)

    collector_task = asyncio.create_task(_collect(result_sink.queue, expected=3))
    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))

    await controller.add_group(GroupSpec(group_id="g-stream", followers_total=1, warm_delay_s=0.0))
    await controller.wait_group_done("g-stream")
    await controller.close()
    await scheduler_task
    await result_sink.close()

    results = await collector_task
    assert len(results) == 3
    assert sum(1 for r in results if r.ok) == 2  # primer success + follower retry success
    assert sum(1 for r in results if not r.ok) == 1
    follower_results = [r for r in results if r.kind == GroupTaskKind.FOLLOWER.value]
    assert len(follower_results) == 2
    follower_attempts = sorted([r.meta.get("attempt") for r in follower_results if r.meta])
    assert follower_attempts == [1, 2]
    original_ids = {r.meta.get("original_job_id") for r in follower_results if r.meta}
    assert len(original_ids) == 1
