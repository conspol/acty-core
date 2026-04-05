import asyncio

import pytest

from acty_core.events import EventBus
from acty_core.events.types import Event
from acty_core.lifecycle import (
    FollowerFailurePolicy,
    FollowerRetryDecision,
    GroupLifecycleController,
    GroupSpec,
    GroupTaskKind,
    PrimerFailurePolicy,
    PrimerRetryDecision,
)
from acty_core.scheduler import PoolConfig, WorkStealingScheduler
from acty_core.core.types import Job, JobResult


class EventRecorder:
    def __init__(self) -> None:
        self.events: list[Event] = []
        self._cond = asyncio.Condition()

    async def handle(self, event: Event) -> None:
        async with self._cond:
            self.events.append(event)
            self._cond.notify_all()

    def count(self, event_type: str) -> int:
        return sum(1 for event in self.events if event.type == event_type)

    async def wait_for(self, event_type: str, count: int, timeout: float = 2.0) -> None:
        async with self._cond:
            await asyncio.wait_for(
                self._cond.wait_for(lambda: self.count(event_type) >= count),
                timeout=timeout,
            )


class RetryExecutor:
    def __init__(self, controller: GroupLifecycleController, *, fail_primer: bool = True) -> None:
        self._controller = controller
        self._primer_attempts = 0
        self._follower_attempts = 0
        self._fail_primer = fail_primer

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        group_id = str(job.group_id) if job.group_id is not None else ""
        if job.kind == GroupTaskKind.PRIMER.value:
            await self._controller.mark_primer_started(group_id)
            if self._fail_primer and self._primer_attempts == 0:
                self._primer_attempts += 1
                await self._controller.mark_primer_failed(
                    group_id,
                    RuntimeError("primer-fail"),
                    payload=job.payload,
                    job_id=job.id,
                )
                return JobResult(job_id=job.id, kind=job.kind, ok=False, error="primer-fail")
            await self._controller.mark_primer_done(group_id)
            return JobResult(job_id=job.id, kind=job.kind, ok=True)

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
            return JobResult(job_id=job.id, kind=job.kind, ok=True)

        return JobResult(job_id=job.id, kind=job.kind, ok=True)


@pytest.mark.asyncio
async def test_primer_retry_integrates_with_scheduler() -> None:
    calls: list[tuple[str, int]] = []

    async def on_retry(group_id, attempt, error, payload, meta):
        calls.append((group_id, attempt))
        return PrimerRetryDecision(payload={"retry": attempt}, delay_s=0.0)

    recorder = EventRecorder()
    bus = EventBus([recorder])
    controller = GroupLifecycleController(
        event_bus=bus,
        primer_failure_policy=PrimerFailurePolicy.RETRY,
        primer_retry_callback=on_retry,
    )
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
        event_bus=bus,
    )
    executor = RetryExecutor(controller, fail_primer=True)

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(GroupSpec(group_id="g-primer", followers_total=0, warm_delay_s=0.0))

    await controller.wait_group_done("g-primer")
    await controller.close()
    await scheduler_task

    assert calls == [("g-primer", 1)]
    assert recorder.count("primer_failed") == 1
    primer_failed = next(event for event in recorder.events if event.type == "primer_failed")
    primer_payload = primer_failed.payload or {}
    primer_error_info = primer_payload.get("error_info")
    assert primer_error_info is not None
    assert primer_error_info.get("message") == "primer-fail"
    assert primer_error_info.get("type") == "RuntimeError"
    assert recorder.count("primer_retrying") == 1
    assert recorder.count("job_retrying") == 1
    retry_event = next(event for event in recorder.events if event.type == "job_retrying")
    assert retry_event.payload is not None
    assert retry_event.payload.get("attempt") == 1
    assert retry_event.payload.get("original_job_id") == retry_event.job_id
    assert retry_event.payload.get("source") == "core"
    assert recorder.count("job_failed") == 1
    assert recorder.count("job_succeeded") == 1
    assert recorder.count("group_done") == 1


@pytest.mark.asyncio
async def test_follower_retry_integrates_with_scheduler() -> None:
    calls: list[tuple[str, int, str | None]] = []

    async def on_retry(group_id, attempt, error, payload, meta, follower_id=None):
        calls.append((group_id, attempt, follower_id))
        return FollowerRetryDecision(payload={"retry": attempt}, delay_s=0.0)

    recorder = EventRecorder()
    bus = EventBus([recorder])
    controller = GroupLifecycleController(
        event_bus=bus,
        follower_failure_policy=FollowerFailurePolicy.RETRY,
        follower_retry_callback=on_retry,
    )
    scheduler = WorkStealingScheduler(
        pools=[
            PoolConfig(name="primer", preferred_kinds=["primer"], workers=1),
            PoolConfig(name="follower", preferred_kinds=["follower"], workers=1),
        ],
        event_bus=bus,
    )
    executor = RetryExecutor(controller, fail_primer=False)

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(GroupSpec(group_id="g-follow", followers_total=1, warm_delay_s=0.0))

    await controller.wait_group_done("g-follow")
    await controller.close()
    await scheduler_task

    assert calls == [("g-follow", 1, "f1")]
    assert recorder.count("follower_failed") == 1
    follower_failed = next(event for event in recorder.events if event.type == "follower_failed")
    follower_payload = follower_failed.payload or {}
    follower_error_info = follower_payload.get("error_info")
    assert follower_error_info is not None
    assert follower_error_info.get("message") == "follower-fail"
    assert follower_error_info.get("type") == "RuntimeError"
    assert recorder.count("follower_retrying") == 1
    assert recorder.count("job_retrying") == 1
    retry_event = next(event for event in recorder.events if event.type == "job_retrying")
    assert retry_event.payload is not None
    assert retry_event.payload.get("attempt") == 1
    assert retry_event.payload.get("original_job_id") == retry_event.job_id
    assert retry_event.payload.get("source") == "core"
    assert recorder.count("job_failed") == 1
    # primer success + follower retry success
    assert recorder.count("job_succeeded") == 2
    assert recorder.count("group_done") == 1
