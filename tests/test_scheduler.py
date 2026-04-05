import asyncio
import threading
import time

import pytest
from structlog.testing import capture_logs

from acty_core.core.types import GroupId, Job, JobId, JobResult
from acty_core.events import EventBus
from acty_core.executors import ensure_lifecycle_executor
from acty_core.lifecycle import GroupLifecycleController, GroupSpec, GroupTaskKind
from acty_core.results import ResultSink
from acty_core.scheduler import LaneConfig, PoolConfig, WorkStealingScheduler

from tests.support.asyncio_tools import wait_until

from .utils import ListSource, RecordingSink


class RecordingResultSink(ResultSink):
    def __init__(self) -> None:
        self.results: list[JobResult] = []

    async def handle(self, result: JobResult) -> None:
        self.results.append(result)


class FailingResultSink(ResultSink):
    async def handle(self, result: JobResult) -> None:
        raise RuntimeError("sink failed")


class CancelOnStartSink:
    def __init__(self, scheduler: WorkStealingScheduler) -> None:
        self._scheduler = scheduler
        self.events = []

    async def handle(self, event) -> None:
        self.events.append(event)
        if event.type == "job_started" and event.job_id is not None:
            self._scheduler.cancel_jobs([JobId(event.job_id)])


class OkExecutor:
    async def execute(self, job: Job, *, pool: str) -> JobResult:
        return JobResult(job_id=job.id, kind=job.kind, ok=True)


class FailingExecutor:
    async def execute(self, job: Job, *, pool: str) -> JobResult:
        raise RuntimeError("boom")


class BlockingExecutor:
    def __init__(self) -> None:
        self.started: list[JobId] = []
        self._started_event = asyncio.Event()
        self._release_event = asyncio.Event()

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        self.started.append(job.id)
        if len(self.started) == 1:
            self._started_event.set()
        await self._release_event.wait()
        return JobResult(job_id=job.id, kind=job.kind, ok=True)

    async def wait_for_start(self, timeout: float = 1.0) -> None:
        await asyncio.wait_for(self._started_event.wait(), timeout=timeout)

    def release(self) -> None:
        self._release_event.set()


class HoldingExecutor:
    def __init__(self) -> None:
        self.started: list[JobId] = []
        self._release_event = asyncio.Event()

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        self.started.append(job.id)
        await self._release_event.wait()
        return JobResult(job_id=job.id, kind=job.kind, ok=True)

    def release(self) -> None:
        self._release_event.set()


class GateExecutor:
    def __init__(self) -> None:
        self.started: list[JobId] = []
        self._start_gate = asyncio.Event()

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        await self._start_gate.wait()
        self.started.append(job.id)
        return JobResult(job_id=job.id, kind=job.kind, ok=True)


class RecordingExecutor:
    def __init__(self) -> None:
        self.started: list[JobId] = []

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        self.started.append(job.id)
        return JobResult(job_id=job.id, kind=job.kind, ok=True)


class SlowFollowerExecutor:
    def __init__(self) -> None:
        self.follower_started = asyncio.Event()
        self.release = asyncio.Event()

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        if job.kind == GroupTaskKind.PRIMER.value:
            return JobResult(job_id=job.id, kind=job.kind, ok=True)
        if job.kind == GroupTaskKind.FOLLOWER.value:
            self.follower_started.set()
            await self.release.wait()
            return JobResult(job_id=job.id, kind=job.kind, ok=True)
        return JobResult(job_id=job.id, kind=job.kind, ok=True)


class SlowExecutor:
    async def execute(self, job: Job, *, pool: str) -> JobResult:
        await asyncio.sleep(0.01)
        return JobResult(job_id=job.id, kind=job.kind, ok=True)


def test_job_positional_priority_compatibility() -> None:
    job = Job(JobId("job-1"), "seed", {}, GroupId("g1"), None, None, None, 7)
    assert job.priority == 7
    assert job.cache_handle is None


@pytest.mark.asyncio
async def test_work_stealing_scheduler_emits_events_and_results() -> None:
    jobs = [
        Job(id=JobId("job-1"), kind="seed", group_id=GroupId("g1")),
        Job(id=JobId("job-2"), kind="follower", group_id=GroupId("g1")),
    ]
    source = ListSource(jobs)

    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    result_sink = RecordingResultSink()

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed", "follower"], workers=1)],
        event_bus=bus,
        result_sink=result_sink,
    )

    report = await scheduler.run(source, OkExecutor())

    assert report.queued == 2
    assert report.finished == 2
    assert report.failed == 0

    types = [event.type for event in event_sink.events]
    assert "run_started" in types
    assert "job_queued" in types
    assert "job_started" in types
    assert "job_succeeded" in types
    assert "run_finished" in types
    queued = next(event for event in event_sink.events if event.type == "job_queued")
    assert queued.payload is not None
    assert queued.payload.get("attempt") == 1
    assert queued.payload.get("original_job_id") == queued.job_id

    assert len(result_sink.results) == 2
    assert all(r.ok for r in result_sink.results)


@pytest.mark.asyncio
async def test_job_timing_fields_emitted() -> None:
    jobs = [Job(id=JobId("job-1"), kind="seed")]
    source = ListSource(jobs)

    event_sink = RecordingSink()
    bus = EventBus([event_sink])

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
    )

    await scheduler.run(source, SlowExecutor())

    started = next(event for event in event_sink.events if event.type == "job_started")
    succeeded = next(event for event in event_sink.events if event.type == "job_succeeded")
    started_payload = started.payload or {}
    succeeded_payload = succeeded.payload or {}

    assert started_payload.get("queue_wait_s") is not None
    assert started_payload["queue_wait_s"] >= 0
    assert succeeded_payload.get("queue_wait_s") is not None
    assert succeeded_payload["queue_wait_s"] >= 0
    assert succeeded_payload.get("exec_duration_s") is not None
    assert succeeded_payload["exec_duration_s"] >= 0


@pytest.mark.asyncio
async def test_scheduler_session_submit_and_close() -> None:
    result_sink = RecordingResultSink()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        result_sink=result_sink,
    )

    async with scheduler.session(OkExecutor()) as session:
        await session.submit(Job(id=JobId("job-1"), kind="seed"))
        await session.submit(Job(id=JobId("job-2"), kind="seed"))

    assert len(result_sink.results) == 2


@pytest.mark.asyncio
async def test_job_failure_emits_failed_and_result_sink() -> None:
    payload = {
        "trace_id": "trace-1",
        "prefix_group": "pg-1",
        "structured_mode": "prompted",
        "retry_attempts": 2,
        "invoke_kwargs": {"config": {"run_name": "run-1"}},
        "meta": {"cache_hint": "bypass", "repair_attempt": 2},
    }
    jobs = [Job(id=JobId("job-1"), kind="seed", payload=payload)]
    source = ListSource(jobs)

    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    result_sink = RecordingResultSink()

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
        result_sink=result_sink,
    )

    report = await scheduler.run(source, FailingExecutor())

    assert report.failed == 1
    failed_events = [event for event in event_sink.events if event.type == "job_failed"]
    assert failed_events
    assert failed_events[0].payload is not None
    assert failed_events[0].payload.get("attempt") == 1
    assert failed_events[0].payload.get("original_job_id") == failed_events[0].job_id
    error_info = failed_events[0].payload.get("error_info")
    assert error_info is not None
    assert error_info.get("message") == "boom"
    assert error_info.get("type") == "RuntimeError"
    assert error_info.get("raw_error_truncated") is None
    assert error_info.get("raw_error_hash") is not None
    assert failed_events[0].payload.get("queue_wait_s") is not None
    assert failed_events[0].payload["queue_wait_s"] >= 0
    assert failed_events[0].payload.get("exec_duration_s") is not None
    assert failed_events[0].payload["exec_duration_s"] >= 0
    job_context = failed_events[0].payload.get("job_context")
    assert job_context is not None
    assert job_context.get("run_name") == "run-1"
    assert job_context.get("trace_id") == "trace-1"
    assert job_context.get("prefix_group") == "pg-1"
    assert job_context.get("structured_mode") == "prompted"
    assert job_context.get("retry_attempts") == 2
    assert job_context.get("cache_hint") == "bypass"
    assert job_context.get("repair_attempt") == 2
    queued_event = next(event for event in event_sink.events if event.type == "job_queued")
    queued_payload = queued_event.payload or {}
    assert queued_payload.get("job_context") == job_context
    assert len(result_sink.results) == 1
    assert result_sink.results[0].ok is False


@pytest.mark.asyncio
async def test_job_context_prefix_group_fallback_from_group_context() -> None:
    job = Job(
        id=JobId("job-prefix-fallback"),
        kind="seed",
        payload={},
        context={"group_context": {"prefix_group": "pg-from-context"}},
    )
    source = ListSource([job])

    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
    )

    await scheduler.run(source, OkExecutor())

    queued = next(event for event in event_sink.events if event.type == "job_queued")
    payload = queued.payload or {}
    job_context = payload.get("job_context") or {}
    assert job_context.get("prefix_group") == "pg-from-context"


@pytest.mark.asyncio
async def test_non_string_lane_defaults_in_job_context() -> None:
    job = Job(
        id=JobId("job-non-string-lane"),
        kind="seed",
        payload={},
        context={"group_context": {"lane": 123}},
    )
    source = ListSource([job])

    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
    )

    await scheduler.run(source, OkExecutor())

    queued = next(event for event in event_sink.events if event.type == "job_queued")
    payload = queued.payload or {}
    job_context = payload.get("job_context") or {}
    assert job_context.get("lane") == "default"


@pytest.mark.asyncio
async def test_result_sink_errors_recorded() -> None:
    jobs = [Job(id=JobId("job-1"), kind="seed")]
    source = ListSource(jobs)

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        result_sink=FailingResultSink(),
    )

    await scheduler.run(source, OkExecutor())

    assert scheduler.result_sink_errors == 1


@pytest.mark.asyncio
async def test_cancelled_jobs_are_skipped() -> None:
    executor = BlockingExecutor()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
    )
    job1 = Job(id=JobId("job-1"), kind="seed")
    job2 = Job(id=JobId("job-2"), kind="seed")

    async with scheduler.session(executor) as session:
        await session.submit(job1)
        await session.submit(job2)
        await executor.wait_for_start(timeout=1.0)
        scheduler.cancel_jobs([job2.id])
        executor.release()

    assert executor.started == [job1.id]


@pytest.mark.asyncio
async def test_cancelled_inflight_job_emits_event() -> None:
    executor = BlockingExecutor()
    job = Job(id=JobId("job-cancelled"), kind="seed")
    source = ListSource([job])

    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
    )

    async def cancel_after_start() -> None:
        await executor.wait_for_start(timeout=1.0)
        scheduler.cancel_jobs([job.id])
        executor.release()

    canceller = asyncio.create_task(cancel_after_start())
    report = await scheduler.run(source, executor)
    await canceller

    cancel_events = [
        event
        for event in event_sink.events
        if event.job_id == str(job.id) and event.type == "job_cancelled"
    ]
    assert cancel_events
    assert cancel_events[0].payload is not None
    assert cancel_events[0].payload.get("reason") == "cancelled_inflight"
    assert cancel_events[0].payload.get("phase") == "inflight"
    assert report.started == 1
    assert report.failed == 0
    assert report.cancelled == 1
    assert report.finished == 0
    run_finished = next(event for event in event_sink.events if event.type == "run_finished")
    assert run_finished.payload.get("cancelled") == 1


@pytest.mark.asyncio
async def test_cancelled_job_ids_are_bounded() -> None:
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        cancelled_job_ids_max=5,
    )
    job_ids = [JobId(f"job-{idx}") for idx in range(25)]
    scheduler.cancel_jobs(job_ids)

    assert len(scheduler._cancelled_job_ids) <= 5


@pytest.mark.asyncio
async def test_cancelled_job_tombstones_exceed_lru_cap() -> None:
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        cancelled_job_ids_max=3,
    )
    job_ids = [JobId(f"job-tombstone-{idx}") for idx in range(12)]
    scheduler.cancel_jobs(job_ids)

    assert len(scheduler._cancelled_job_ids) <= 3
    assert len(scheduler._cancelled_job_tombstones) == len(job_ids)
    assert len(scheduler._cancelled_job_tombstones) > scheduler._cancelled_job_ids_max


@pytest.mark.asyncio
async def test_cancelled_job_before_enqueue_is_skipped() -> None:
    executor = RecordingExecutor()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        cancelled_job_ids_max=5,
    )
    job = Job(id=JobId("job-pre-cancel"), kind="seed")
    scheduler.cancel_jobs([job.id])

    await scheduler.run(ListSource([job]), executor)

    assert executor.started == []


@pytest.mark.asyncio
async def test_cancelled_job_evicted_then_enqueued_is_still_skipped() -> None:
    executor = RecordingExecutor()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        cancelled_job_ids_max=2,
    )
    job = Job(id=JobId("job-evicted"), kind="seed")
    scheduler.cancel_jobs([job.id])
    scheduler.cancel_jobs([JobId("job-other-1"), JobId("job-other-2"), JobId("job-other-3")])

    await scheduler.run(ListSource([job]), executor)

    assert executor.started == []


@pytest.mark.asyncio
async def test_cancel_race_window_prevents_execution() -> None:
    class RecordingExecutor:
        def __init__(self) -> None:
            self.started: list[JobId] = []

        async def execute(self, job: Job, *, pool: str) -> JobResult:
            self.started.append(job.id)
            return JobResult(job_id=job.id, kind=job.kind, ok=True)

    executor = RecordingExecutor()
    bus = EventBus()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
    )
    cancel_sink = CancelOnStartSink(scheduler)
    bus.add_sink(cancel_sink)

    job = Job(id=JobId("job-race"), kind="seed")
    await scheduler.run(ListSource([job]), executor)

    assert not executor.started


@pytest.mark.asyncio
async def test_cancel_on_start_emits_cancelled_and_result() -> None:
    executor = RecordingExecutor()
    event_sink = RecordingSink()
    result_sink = RecordingResultSink()
    bus = EventBus([event_sink])
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
        result_sink=result_sink,
    )
    cancel_sink = CancelOnStartSink(scheduler)
    bus.add_sink(cancel_sink)

    job = Job(id=JobId("job-cancelled-on-start"), kind="seed")
    report = await scheduler.run(ListSource([job]), executor)

    assert executor.started == []
    assert report.started == 1
    assert report.failed == 0
    assert report.cancelled == 1
    assert report.finished == 0
    assert len(result_sink.results) == 1
    assert result_sink.results[0].ok is False
    assert result_sink.results[0].error == "cancelled"
    cancel_events = [
        event
        for event in event_sink.events
        if event.type == "job_cancelled" and event.job_id == str(job.id)
    ]
    assert cancel_events
    assert cancel_events[0].payload is not None
    assert cancel_events[0].payload.get("reason") == "cancelled_inflight"
    assert cancel_events[0].payload.get("phase") == "inflight"


@pytest.mark.asyncio
async def test_cancel_after_inflight_before_execute() -> None:
    executor = GateExecutor()
    event_sink = RecordingSink()
    result_sink = RecordingResultSink()
    bus = EventBus([event_sink])
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
        result_sink=result_sink,
    )
    job = Job(id=JobId("job-cancelled-inflight"), kind="seed")

    async def cancel_when_inflight() -> None:
        while job.id not in scheduler._inflight:
            await asyncio.sleep(0)
        scheduler.cancel_jobs([job.id])

    canceller = asyncio.create_task(cancel_when_inflight())
    report = await asyncio.wait_for(scheduler.run(ListSource([job]), executor), timeout=2.0)
    await canceller

    assert executor.started == []
    assert report.started == 1
    assert report.failed == 0
    assert report.cancelled == 1
    assert report.finished == 0
    assert len(result_sink.results) == 1
    assert result_sink.results[0].ok is False
    assert result_sink.results[0].error == "cancelled"
    cancel_events = [
        event
        for event in event_sink.events
        if event.type == "job_cancelled" and event.job_id == str(job.id)
    ]
    assert cancel_events
    assert cancel_events[0].payload is not None
    assert cancel_events[0].payload.get("reason") == "cancelled_inflight"
    assert cancel_events[0].payload.get("phase") == "inflight"


@pytest.mark.asyncio
async def test_late_result_emits_job_ignored() -> None:
    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    controller = GroupLifecycleController(event_bus=bus)
    scheduler = WorkStealingScheduler(
        pools=[
            PoolConfig(name="primer", preferred_kinds=["primer"], workers=1),
            PoolConfig(name="follower", preferred_kinds=["follower"], workers=1),
        ],
        event_bus=bus,
    )
    executor = SlowFollowerExecutor()
    lifecycle_executor = ensure_lifecycle_executor(executor, controller)

    scheduler_task = asyncio.create_task(scheduler.run(controller, lifecycle_executor))
    await controller.add_group(GroupSpec(group_id="g-late", followers_total=1, warm_delay_s=0.0))

    await asyncio.wait_for(executor.follower_started.wait(), timeout=1.0)
    await controller.mark_group_failed("g-late", reason="manual_fail")
    executor.release.set()
    await controller.close()
    await scheduler_task

    ignored = next(event for event in event_sink.events if event.type == "job_ignored")
    payload = ignored.payload or {}
    assert payload.get("reason") == "group_finalized"
    assert payload.get("group_state") == "done"
    assert not any(
        event.type == "job_failed" and event.job_id == ignored.job_id
        for event in event_sink.events
    )
    assert not any(
        event.type == "job_succeeded" and event.job_id == ignored.job_id
        for event in event_sink.events
    )


@pytest.mark.asyncio
async def test_job_ignored_forwarded_to_result_sink() -> None:
    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    controller = GroupLifecycleController(event_bus=bus)
    result_sink = RecordingResultSink()
    scheduler = WorkStealingScheduler(
        pools=[
            PoolConfig(name="primer", preferred_kinds=["primer"], workers=1),
            PoolConfig(name="follower", preferred_kinds=["follower"], workers=1),
        ],
        event_bus=bus,
        result_sink=result_sink,
    )
    executor = SlowFollowerExecutor()
    lifecycle_executor = ensure_lifecycle_executor(executor, controller)

    scheduler_task = asyncio.create_task(scheduler.run(controller, lifecycle_executor))
    await controller.add_group(GroupSpec(group_id="g-ignored-sink", followers_total=1, warm_delay_s=0.0))

    await asyncio.wait_for(executor.follower_started.wait(), timeout=1.0)
    await controller.mark_group_failed("g-ignored-sink", reason="manual_fail")
    executor.release.set()
    await controller.close()
    await scheduler_task

    ignored = next(event for event in event_sink.events if event.type == "job_ignored")
    assert result_sink.results
    ignored_results = [res for res in result_sink.results if str(res.job_id) == ignored.job_id]
    assert ignored_results
    assert (ignored_results[0].meta or {}).get("ignored") is True


@pytest.mark.asyncio
async def test_job_succeeded_payload_includes_retry_meta() -> None:
    jobs = [Job(id=JobId("job-1"), kind="seed", group_id=GroupId("g1"))]
    source = ListSource(jobs)

    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
    )

    await scheduler.run(source, OkExecutor())

    succeeded = [event for event in event_sink.events if event.type == "job_succeeded"]
    assert succeeded
    assert succeeded[0].payload is not None
    assert succeeded[0].payload.get("attempt") == 1
    assert succeeded[0].payload.get("original_job_id") == "job-1"


@pytest.mark.asyncio
async def test_scheduler_merges_retry_meta_without_overwrite() -> None:
    class MetaExecutor:
        async def execute(self, job: Job, *, pool: str) -> JobResult:
            return JobResult(
                job_id=job.id,
                kind=job.kind,
                ok=True,
                meta={"attempt": 7, "custom": "x"},
            )

    result_sink = RecordingResultSink()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        result_sink=result_sink,
    )
    job = Job(
        id=JobId("job-meta"),
        kind="seed",
        attempt=2,
        original_job_id=JobId("orig-1"),
    )

    await scheduler.run(ListSource([job]), MetaExecutor())

    assert len(result_sink.results) == 1
    meta = result_sink.results[0].meta or {}
    assert meta.get("attempt") == 7
    assert meta.get("original_job_id") == "orig-1"
    assert meta.get("custom") == "x"


def _lane_job(job_id: str, lane: str) -> Job:
    return Job(
        id=JobId(job_id),
        kind="seed",
        context={"group_context": {"lane": lane}},
    )


@pytest.mark.asyncio
async def test_lane_deferral_emits_requeue_event() -> None:
    jobs = [
        _lane_job("a1", "lane-a"),
        _lane_job("a2", "lane-a"),
        _lane_job("b1", "lane-b"),
    ]
    source = ListSource(jobs)
    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    executor = HoldingExecutor()

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=2)],
        event_bus=bus,
        lane_configs={
            "lane-a": LaneConfig(weight=2),
            "lane-b": LaneConfig(weight=1),
        },
    )

    run_task = asyncio.create_task(scheduler.run(source, executor))

    await wait_until(
        lambda: any(
            event.type == "job_requeued"
            and (event.payload or {}).get("reason") == "lane_balance_deferral"
            for event in event_sink.events
        ),
        timeout=1.0,
        message="lane deferral event not observed",
    )

    requeued = next(
        event
        for event in event_sink.events
        if event.type == "job_requeued"
        and (event.payload or {}).get("reason") == "lane_balance_deferral"
    )
    payload = requeued.payload or {}
    assert payload.get("lane") == "lane-a"
    assert payload.get("lane_target") == 1
    assert payload.get("lane_inflight") == 1
    assert payload.get("pending_other_lanes") >= 1

    executor.release()
    await asyncio.wait_for(run_task, timeout=2.0)


@pytest.mark.asyncio
async def test_lane_deferral_fractional_weights_tie_breaker() -> None:
    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    executor = HoldingExecutor()

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=3)],
        event_bus=bus,
        lane_configs={
            "lane-a": LaneConfig(weight=0.5),
            "lane-b": LaneConfig(weight=0.5),
        },
    )

    async with scheduler.session(executor) as session:
        await session.submit(_lane_job("a1", "lane-a"))
        await session.submit(_lane_job("a2", "lane-a"))
        await session.submit(_lane_job("a3", "lane-a"))
        await session.submit(_lane_job("b1", "lane-b"))
        await session.submit(_lane_job("b2", "lane-b"))

        await wait_until(
            lambda: any(
                event.type == "job_requeued"
                and (event.payload or {}).get("reason") == "lane_balance_deferral"
                and (event.payload or {}).get("lane") == "lane-a"
                for event in event_sink.events
            ),
            timeout=1.0,
            message="expected lane-a deferral with fractional weights",
        )

        requeued = next(
            event
            for event in event_sink.events
            if event.type == "job_requeued"
            and (event.payload or {}).get("reason") == "lane_balance_deferral"
            and (event.payload or {}).get("lane") == "lane-a"
        )
        payload = requeued.payload or {}
        assert payload.get("lane_target") == 2

        executor.release()


@pytest.mark.asyncio
async def test_lane_share_targets_balance_inflight() -> None:
    jobs = [
        _lane_job("a1", "lane-a"),
        _lane_job("a2", "lane-a"),
        _lane_job("a3", "lane-a"),
        _lane_job("b1", "lane-b"),
        _lane_job("b2", "lane-b"),
    ]
    source = ListSource(jobs)
    executor = HoldingExecutor()

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=3)],
        lane_configs={
            "lane-a": LaneConfig(weight=2),
            "lane-b": LaneConfig(weight=1),
        },
    )

    run_task = asyncio.create_task(scheduler.run(source, executor))

    await wait_until(
        lambda: sum(scheduler.stats().inflight_by_lane.values()) == 3,
        timeout=1.0,
        on_timeout=lambda: (
            f"expected 3 inflight jobs, got {scheduler.stats().inflight_by_lane}"
        ),
    )

    inflight = scheduler.stats().inflight_by_lane
    assert inflight.get("lane-a") == 2
    assert inflight.get("lane-b") == 1

    executor.release()
    await asyncio.wait_for(run_task, timeout=2.0)


@pytest.mark.asyncio
async def test_lane_max_inflight_is_enforced() -> None:
    jobs = [
        _lane_job("a1", "lane-a"),
        _lane_job("a2", "lane-a"),
        _lane_job("b1", "lane-b"),
    ]
    source = ListSource(jobs)
    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    executor = HoldingExecutor()

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=2)],
        event_bus=bus,
        lane_configs={
            "lane-a": LaneConfig(weight=10, max_inflight=1),
            "lane-b": LaneConfig(weight=1),
        },
    )

    run_task = asyncio.create_task(scheduler.run(source, executor))

    await wait_until(
        lambda: sum(scheduler.stats().inflight_by_lane.values()) == 2,
        timeout=1.0,
        on_timeout=lambda: (
            f"expected 2 inflight jobs, got {scheduler.stats().inflight_by_lane}"
        ),
    )

    inflight = scheduler.stats().inflight_by_lane
    assert inflight.get("lane-a") == 1
    assert inflight.get("lane-b") == 1

    requeued = next(
        event
        for event in event_sink.events
        if event.type == "job_requeued"
        and (event.payload or {}).get("reason") == "lane_balance_deferral"
    )
    payload = requeued.payload or {}
    assert payload.get("lane") == "lane-a"
    assert payload.get("lane_target") == 1

    executor.release()
    await asyncio.wait_for(run_task, timeout=2.0)


@pytest.mark.asyncio
async def test_lane_deferral_with_group_controller() -> None:
    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    controller = GroupLifecycleController(event_bus=bus)
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=2)],
        event_bus=bus,
        lane_configs={
            "lane-a": LaneConfig(weight=2),
            "lane-b": LaneConfig(weight=1),
        },
    )
    executor = HoldingExecutor()
    lifecycle_executor = ensure_lifecycle_executor(executor, controller)

    scheduler_task = asyncio.create_task(scheduler.run(controller, lifecycle_executor))

    await controller.add_group(
        GroupSpec(group_id="g-a1", followers_total=0, warm_delay_s=0.0, group_context={"lane": "lane-a"})
    )
    await controller.add_group(
        GroupSpec(group_id="g-a2", followers_total=0, warm_delay_s=0.0, group_context={"lane": "lane-a"})
    )
    await controller.add_group(
        GroupSpec(group_id="g-b1", followers_total=0, warm_delay_s=0.0, group_context={"lane": "lane-b"})
    )

    await wait_until(
        lambda: any(
            event.type == "job_requeued"
            and (event.payload or {}).get("reason") == "lane_balance_deferral"
            for event in event_sink.events
        ),
        timeout=1.0,
        message="expected lane deferral with controller source",
    )

    executor.release()
    await controller.close()
    await asyncio.wait_for(scheduler_task, timeout=2.0)


@pytest.mark.asyncio
async def test_lane_configs_update_changes_deferral_target() -> None:
    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    executor = HoldingExecutor()

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=3)],
        event_bus=bus,
        lane_configs={
            "lane-a": LaneConfig(weight=1),
            "lane-b": LaneConfig(weight=3),
        },
    )

    async with scheduler.session(executor) as session:
        await session.submit(_lane_job("a1", "lane-a"))
        await session.submit(_lane_job("b1", "lane-b"))

        await wait_until(
            lambda: scheduler.stats().inflight_by_lane.get("lane-a") == 1
            and scheduler.stats().inflight_by_lane.get("lane-b") == 1,
            timeout=1.0,
            message="expected initial inflight jobs for lane-a and lane-b",
        )

        scheduler.update_lane_configs(
            lane_configs={
                "lane-a": LaneConfig(weight=3),
                "lane-b": LaneConfig(weight=1),
            }
        )

        await session.submit(_lane_job("b2", "lane-b"))
        await session.submit(_lane_job("a2", "lane-a"))

        await wait_until(
            lambda: any(
                event.type == "job_requeued"
                and (event.payload or {}).get("reason") == "lane_balance_deferral"
                and (event.payload or {}).get("lane") == "lane-b"
                and (event.payload or {}).get("lane_target") == 1
                for event in event_sink.events
            ),
            timeout=1.0,
            message="expected lane-b deferral after lane config update",
        )

        executor.release()


@pytest.mark.asyncio
async def test_unknown_lane_uses_default_config_after_update() -> None:
    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    executor = HoldingExecutor()

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=3)],
        event_bus=bus,
        lane_configs={
            "lane-a": LaneConfig(weight=1),
            "lane-x": LaneConfig(weight=1),
        },
    )

    async with scheduler.session(executor) as session:
        await session.submit(_lane_job("x1", "lane-x"))
        await session.submit(_lane_job("a1", "lane-a"))

        await wait_until(
            lambda: scheduler.stats().inflight_by_lane.get("lane-a") == 1
            and scheduler.stats().inflight_by_lane.get("lane-x") == 1,
            timeout=1.0,
            message="expected initial inflight jobs for lane-a and lane-x",
        )

        scheduler.update_lane_configs(
            lane_configs={"lane-a": LaneConfig(weight=1)},
            default_config=LaneConfig(weight=1, max_inflight=1),
        )

        await session.submit(_lane_job("x2", "lane-x"))
        await session.submit(_lane_job("a2", "lane-a"))

        await wait_until(
            lambda: any(
                event.type == "job_requeued"
                and (event.payload or {}).get("reason") == "lane_balance_deferral"
                and (event.payload or {}).get("lane") == "lane-x"
                and (event.payload or {}).get("lane_target") == 1
                for event in event_sink.events
            ),
            timeout=1.0,
            message="expected lane-x to use default max_inflight after update",
        )

        executor.release()


@pytest.mark.asyncio
async def test_rapid_lane_config_updates_do_not_deadlock() -> None:
    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=2)],
        event_bus=bus,
        lane_configs={"lane-a": LaneConfig(weight=1), "lane-b": LaneConfig(weight=1)},
    )
    jobs = [_lane_job(f"a{i}", "lane-a") for i in range(5)] + [
        _lane_job(f"b{i}", "lane-b") for i in range(5)
    ]

    task = asyncio.create_task(scheduler.run(ListSource(jobs), SlowExecutor()))
    await wait_until(
        lambda: any(event.type == "run_started" for event in event_sink.events),
        timeout=1.0,
        message="expected scheduler to start before updates",
    )

    def updater() -> None:
        for i in range(200):
            scheduler.update_lane_configs(
                lane_configs={
                    "lane-a": LaneConfig(weight=1 + (i % 2)),
                    "lane-b": LaneConfig(weight=2 - (i % 2)),
                },
                default_config=LaneConfig(weight=1),
            )

    thread = threading.Thread(target=updater)
    thread.start()
    await asyncio.wait_for(task, timeout=2.0)
    thread.join(timeout=1.0)
    assert not thread.is_alive()

    assert scheduler.stats().counts["finished"] == len(jobs)


@pytest.mark.asyncio
async def test_lane_config_update_applies_after_requeue() -> None:
    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    executor = HoldingExecutor()

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=5)],
        event_bus=bus,
        lane_configs={
            "lane-a": LaneConfig(weight=3),
            "lane-b": LaneConfig(weight=1),
        },
    )

    session = scheduler.session(executor)
    await session.__aenter__()
    try:
        await session.submit(_lane_job("b1", "lane-b"))
        await session.submit(_lane_job("a1", "lane-a"))

        await wait_until(
            lambda: scheduler.stats().inflight_by_lane.get("lane-a") == 1
            and scheduler.stats().inflight_by_lane.get("lane-b") == 1,
            timeout=1.0,
            message="expected initial inflight jobs for lane-a and lane-b",
        )

        await session.submit(_lane_job("b2", "lane-b"))
        await session.submit(_lane_job("a2", "lane-a"))

        await wait_until(
            lambda: any(
                event.type == "job_requeued"
                and (event.payload or {}).get("reason") == "lane_balance_deferral"
                and (event.payload or {}).get("lane") == "lane-b"
                for event in event_sink.events
            ),
            timeout=1.0,
            message="expected initial lane-b deferral before update",
        )

        events_before = len(event_sink.events)
        scheduler.update_lane_configs(
            lane_configs={
                "lane-a": LaneConfig(weight=1),
                "lane-b": LaneConfig(weight=3),
            }
        )

        await wait_until(
            lambda: scheduler.stats().inflight_workers == 4,
            timeout=1.0,
            message="expected one free worker after initial deferral",
        )

        await session.submit(_lane_job("a3", "lane-a"))
        await session.submit(_lane_job("b3", "lane-b"))

        await wait_until(
            lambda: any(
                event.type == "job_requeued"
                and (event.payload or {}).get("reason") == "lane_balance_deferral"
                and (event.payload or {}).get("lane") == "lane-a"
                and (event.payload or {}).get("lane_target") == 1
                for event in event_sink.events[events_before:]
            ),
            timeout=1.0,
            message="expected lane-a deferral with updated target after update",
        )
    finally:
        executor.release()
        await asyncio.wait_for(session.close(), timeout=2.0)


@pytest.mark.asyncio
async def test_lane_configs_updated_event_payload() -> None:
    event_sink = RecordingSink()
    bus = EventBus([event_sink])
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
    )
    scheduler.update_lane_configs(
        lane_configs={
            "lane-a": LaneConfig(weight=2, max_inflight=3),
            "lane-b": LaneConfig(weight=1, max_inflight=None),
        },
        default_config=LaneConfig(weight=4, max_inflight=2),
    )
    await event_sink.wait_for("lane_configs_updated", 1)
    updated = next(event for event in event_sink.events if event.type == "lane_configs_updated")

    assert updated.payload == {
        "lane_configs": [
            {"lane": "lane-a", "weight": 2, "max_inflight": 3},
            {"lane": "lane-b", "weight": 1, "max_inflight": None},
        ],
        "default_config": {"weight": 4, "max_inflight": 2},
    }


def test_lane_config_snapshot_is_consistent_under_updates() -> None:
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        lane_configs={"lane-a": LaneConfig(weight=1)},
    )
    config_a = {"lane-a": LaneConfig(weight=1)}
    default_a = LaneConfig(weight=1, max_inflight=None)
    config_b = {"lane-b": LaneConfig(weight=2)}
    default_b = LaneConfig(weight=3, max_inflight=2)
    expected_states = {
        (tuple(sorted(config_a.items())), default_a),
        (tuple(sorted(config_b.items())), default_b),
    }
    seen_states: set[tuple[tuple[tuple[str, LaneConfig], ...], LaneConfig]] = set()
    stop_event = threading.Event()

    def writer() -> None:
        while not stop_event.is_set():
            scheduler.update_lane_configs(lane_configs=config_a, default_config=default_a)
            scheduler.update_lane_configs(lane_configs=config_b, default_config=default_b)
            time.sleep(0)

    thread = threading.Thread(target=writer)
    thread.start()
    try:
        for _ in range(1_000):
            snapshot = scheduler._lane_snapshot
            state = (tuple(sorted(snapshot.lane_configs.items())), snapshot.default_config)
            seen_states.add(state)
            assert state in expected_states
            time.sleep(0)
    finally:
        stop_event.set()
        thread.join(timeout=1.0)


def test_update_lane_configs_logs_summary() -> None:
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
    )
    lane_configs = {
        "lane-a": LaneConfig(weight=2, max_inflight=3),
        "lane-b": LaneConfig(weight=1, max_inflight=None),
    }
    default_config = LaneConfig(weight=1, max_inflight=4)
    with capture_logs() as logs:
        scheduler.update_lane_configs(
            lane_configs=lane_configs,
            default_config=default_config,
        )
    update_logs = [
        entry for entry in logs if entry.get("event") == "Scheduler lane configs updated"
    ]
    assert update_logs, "expected scheduler lane config update log"
    entry = update_logs[0]
    assert entry.get("lane_configs") == [
        {"lane": "lane-a", "weight": 2, "max_inflight": 3},
        {"lane": "lane-b", "weight": 1, "max_inflight": None},
    ]
    assert entry.get("default_config") == {"weight": 1, "max_inflight": 4}


def test_reset_lane_configs_clears_lanes_and_default() -> None:
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        lane_configs={"lane-a": LaneConfig(weight=2)},
        lane_default=LaneConfig(weight=3, max_inflight=2),
    )
    scheduler.reset_lane_configs()

    assert scheduler._lane_configs == {}
    assert scheduler._lane_default == LaneConfig()


def test_update_lane_configs_none_clears_lanes_preserves_default() -> None:
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        lane_configs={"lane-a": LaneConfig(weight=2)},
        lane_default=LaneConfig(weight=3, max_inflight=2),
    )
    scheduler.update_lane_configs(lane_configs=None, default_config=None)

    assert scheduler._lane_configs == {}
    assert scheduler._lane_default == LaneConfig(weight=3, max_inflight=2)


@pytest.mark.parametrize("weight", [0, -1, -0.5])
def test_update_lane_configs_rejects_non_positive_weight(weight: float) -> None:
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
    )
    with pytest.raises(ValueError):
        scheduler.update_lane_configs(lane_configs={"lane-a": LaneConfig(weight=weight)})


@pytest.mark.parametrize("weight", [float("nan"), float("inf"), float("-inf")])
def test_update_lane_configs_rejects_non_finite_weight(weight: float) -> None:
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
    )
    with pytest.raises(ValueError):
        scheduler.update_lane_configs(lane_configs={"lane-a": LaneConfig(weight=weight)})


@pytest.mark.parametrize("max_inflight", [0, -1, 1.5])
def test_update_lane_configs_rejects_invalid_max_inflight(max_inflight: float) -> None:
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
    )
    with pytest.raises(ValueError):
        scheduler.update_lane_configs(
            lane_configs={"lane-a": LaneConfig(weight=1, max_inflight=max_inflight)}
        )


def test_update_lane_configs_accepts_float_weights() -> None:
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
    )
    scheduler.update_lane_configs(lane_configs={"lane-a": LaneConfig(weight=2.5)})
    assert scheduler._lane_configs.get("lane-a") == LaneConfig(weight=2.5)
