import asyncio

import pytest

from acty_core.core.types import Job, JobId, JobResult
from acty_core.events import EventBus
from acty_core.executors import ensure_lifecycle_executor
from acty_core.lifecycle import GroupLifecycleController, GroupSpec, GroupState, GroupTaskKind
from acty_core.result_handlers import AcceptResult, ResubmitJob, ResultHandlerTelemetryConfig
from acty_core.scheduler import PoolConfig, WorkStealingScheduler

from .utils import ListSource, RecordingSink


class MetaExecutor:
    def __init__(self, result: JobResult) -> None:
        self._result = result

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        return self._result


@pytest.mark.asyncio
async def test_job_result_handled_emitted_after_job_succeeded() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
    )
    result = JobResult(
        job_id=JobId("job-1"),
        kind="seed",
        ok=True,
        meta={
            "result_handler_name": "TestHandler",
            "result_handler_action": "replace",
            "result_handler_attempt": 1,
            "result_handler_reason": "swap",
        },
    )
    await scheduler.run(ListSource([Job(id=JobId("job-1"), kind="seed")]), MetaExecutor(result))

    types = [event.type for event in sink.events]
    assert "job_succeeded" in types
    assert "job_result_handled" in types
    assert types.index("job_succeeded") < types.index("job_result_handled")

    handled = next(event for event in sink.events if event.type == "job_result_handled")
    payload = handled.payload or {}
    assert payload.get("handler") == "TestHandler"
    assert payload.get("action") == "replace"
    assert payload.get("result_handler_attempt") == 1
    assert payload.get("original_job_id") == "job-1"
    assert payload.get("reason") == "swap"


@pytest.mark.asyncio
async def test_job_result_handler_failed_emitted_and_handled_skipped() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
    )
    result = JobResult(
        job_id=JobId("job-err"),
        kind="seed",
        ok=True,
        meta={
            "result_handler_name": "TestHandler",
            "result_handler_error_type": "ValueError",
            "result_handler_error": "boom",
            "result_handler_error_policy": "fail",
        },
    )
    await scheduler.run(ListSource([Job(id=JobId("job-err"), kind="seed")]), MetaExecutor(result))

    types = [event.type for event in sink.events]
    assert "job_result_handler_failed" in types
    assert "job_result_handled" not in types

    failed = next(event for event in sink.events if event.type == "job_result_handler_failed")
    payload = failed.payload or {}
    assert payload.get("handler") == "TestHandler"
    assert payload.get("error_type") == "ValueError"
    assert payload.get("error") == "boom"
    assert payload.get("policy") == "fail"
    error_info = payload.get("error_info")
    assert error_info is not None
    assert error_info.get("message") == "boom"
    assert error_info.get("type") == "ValueError"


class SuccessExecutor:
    async def execute(self, job: Job, *, pool: str) -> JobResult:
        _ = pool
        return JobResult(
            job_id=job.id,
            kind=job.kind,
            ok=True,
            output={"payload": dict(job.payload) if isinstance(job.payload, dict) else {}},
            group_id=job.group_id,
            follower_id=job.follower_id,
        )


class TraceContextExecutor:
    def __init__(self, trace_context: dict[str, str]) -> None:
        self._trace_context = trace_context

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        _ = pool
        return JobResult(
            job_id=job.id,
            kind=job.kind,
            ok=True,
            output={"payload": dict(job.payload) if isinstance(job.payload, dict) else {}},
            group_id=job.group_id,
            follower_id=job.follower_id,
            meta={"trace_context": self._trace_context},
        )


def _assert_resubmit_job_queued_after_handled(events, *, kind: str) -> None:
    handled = next(
        event
        for event in events
        if event.type == "job_result_handled"
        and event.payload
        and event.payload.get("action") == "resubmit"
        and event.kind == kind
    )
    original_job_id = handled.payload.get("original_job_id")
    resubmitted = next(
        event
        for event in events
        if event.type == "job_resubmitted"
        and event.payload
        and event.payload.get("original_job_id") == original_job_id
        and event.kind == kind
    )
    resubmit_queued = next(
        event
        for event in events
        if event.type == "job_queued"
        and event.payload
        and event.payload.get("original_job_id") == original_job_id
        and event.job_id != original_job_id
    )
    assert events.index(handled) < events.index(resubmit_queued)
    assert events.index(handled) < events.index(resubmitted)
    assert not any(
        event.type == "job_failed"
        and event.payload
        and event.payload.get("error") == "result_handler_resubmit"
        for event in events
    )


@pytest.mark.asyncio
async def test_job_result_handled_emits_resubmit_skipped_for_cancelled_group() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
        event_bus=bus,
    )

    started = asyncio.Event()
    proceed = asyncio.Event()

    class BlockingExecutor:
        async def execute(self, job: Job, *, pool: str) -> JobResult:
            _ = pool
            started.set()
            await proceed.wait()
            return JobResult(
                job_id=job.id,
                kind=job.kind,
                ok=False,
                error="boom",
                group_id=job.group_id,
                follower_id=job.follower_id,
            )

    async def handler(result, ctx):
        _ = result
        _ = ctx
        return ResubmitJob(payload={"value": "retry"}, reason="repair")

    executor = ensure_lifecycle_executor(
        BlockingExecutor(),
        controller,
        result_handler=handler,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(GroupSpec(group_id="g-cancelled", followers_total=0, warm_delay_s=0.0))
    await asyncio.wait_for(started.wait(), timeout=1.0)
    await controller.cancel_group("g-cancelled", reason="test_cancel")
    proceed.set()

    await sink.wait_for("job_result_handled", count=1, timeout=1.0)
    await controller.wait_group_done("g-cancelled")
    await controller.close()
    await scheduler_task

    handled = [
        event
        for event in sink.events
        if event.type == "job_result_handled"
        and event.payload
        and event.payload.get("action") == "resubmit_skipped"
    ]
    assert handled
    payload = handled[0].payload or {}
    assert payload.get("reason") == "group_cancelled"
    assert not any(event.type == "job_resubmitted" for event in sink.events)


@pytest.mark.asyncio
async def test_job_result_handled_emits_resubmit_skipped_for_done_group() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)
    scheduler = WorkStealingScheduler(
        pools=[
            PoolConfig(name="primer", preferred_kinds=["primer"], workers=1),
            PoolConfig(name="follower", preferred_kinds=["follower"], workers=1),
        ],
        event_bus=bus,
    )

    started = asyncio.Event()
    proceed = asyncio.Event()

    class BlockingExecutor:
        async def execute(self, job: Job, *, pool: str) -> JobResult:
            _ = pool
            if job.kind == GroupTaskKind.FOLLOWER.value:
                started.set()
                await proceed.wait()
            return JobResult(
                job_id=job.id,
                kind=job.kind,
                ok=True,
                group_id=job.group_id,
                follower_id=job.follower_id,
            )

    async def handler(result, ctx):
        if ctx.kind == GroupTaskKind.FOLLOWER.value:
            return ResubmitJob(payload={"value": "retry"})
        return None

    executor = ensure_lifecycle_executor(
        BlockingExecutor(),
        controller,
        result_handler=handler,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(GroupSpec(group_id="g-done", followers_total=1, warm_delay_s=0.0))
    await asyncio.wait_for(started.wait(), timeout=1.0)

    # No public API to force a group into DONE state; use private state for this edge-case test.
    async with controller._lock:
        state = controller._groups.get("g-done")
        assert state is not None
        state.state = GroupState.DONE

    proceed.set()
    await sink.wait_for("job_result_handled", count=1, timeout=1.0)

    handled = [
        event
        for event in sink.events
        if event.type == "job_result_handled"
        and event.payload
        and event.payload.get("action") == "resubmit_skipped"
    ]
    assert handled
    payload = handled[0].payload or {}
    assert payload.get("reason") == "group_done"
    assert not any(event.type == "job_resubmitted" for event in sink.events)
    assert not any(
        event.type == "job_failed"
        and event.payload
        and event.payload.get("error") == "result_handler_resubmit"
        for event in sink.events
    )

    await controller._finalize_group("g-done", ok=True, reason=None)
    await controller.close()
    await scheduler_task


@pytest.mark.asyncio
async def test_job_result_handled_emits_resubmit_skipped_for_missing_group() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
        event_bus=bus,
    )

    class SuccessExecutor:
        async def execute(self, job: Job, *, pool: str) -> JobResult:
            _ = pool
            return JobResult(
                job_id=job.id,
                kind=job.kind,
                ok=True,
                group_id=job.group_id,
                follower_id=job.follower_id,
            )

    async def handler(result, ctx):
        _ = result
        _ = ctx
        return ResubmitJob(payload={"value": "retry"})

    async def _raise_unknown(*args, **kwargs):
        _ = args
        _ = kwargs
        raise ValueError("unknown group: g-missing")

    controller.schedule_primer_resubmit = _raise_unknown  # type: ignore[assignment]

    executor = ensure_lifecycle_executor(
        SuccessExecutor(),
        controller,
        result_handler=handler,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(GroupSpec(group_id="g-missing", followers_total=0, warm_delay_s=0.0))
    await sink.wait_for("job_result_handled", count=1, timeout=1.0)

    handled = [
        event
        for event in sink.events
        if event.type == "job_result_handled"
        and event.payload
        and event.payload.get("action") == "resubmit_skipped"
    ]
    assert handled
    payload = handled[0].payload or {}
    assert payload.get("reason") == "group_missing"
    assert not any(event.type == "job_resubmitted" for event in sink.events)

    await controller.wait_group_done("g-missing")
    await controller.close()
    await scheduler_task


@pytest.mark.asyncio
async def test_job_queued_after_result_handled_for_primer_resubmit() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)
    scheduler = WorkStealingScheduler(
        pools=[
            PoolConfig(name="primer", preferred_kinds=["primer"], workers=1),
            PoolConfig(name="follower", preferred_kinds=["follower"], workers=1),
        ],
        event_bus=bus,
    )

    async def handler(result, ctx):
        if ctx.kind == GroupTaskKind.PRIMER.value and ctx.result_handler_attempt == 1:
            return ResubmitJob(payload={"value": "retry"})
        return None

    executor = ensure_lifecycle_executor(
        SuccessExecutor(),
        controller,
        result_handler=handler,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(GroupSpec(group_id="g-primer", followers_total=0, warm_delay_s=0.0))
    await controller.wait_group_done("g-primer")
    await controller.close()
    await scheduler_task

    _assert_resubmit_job_queued_after_handled(sink.events, kind=GroupTaskKind.PRIMER.value)
    run_finished = next(event for event in sink.events if event.type == "run_finished")
    payload = run_finished.payload or {}
    assert payload.get("resubmitted") == 1


@pytest.mark.asyncio
async def test_job_queued_after_result_handled_for_follower_resubmit() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)
    scheduler = WorkStealingScheduler(
        pools=[
            PoolConfig(name="primer", preferred_kinds=["primer"], workers=1),
            PoolConfig(name="follower", preferred_kinds=["follower"], workers=1),
        ],
        event_bus=bus,
    )

    async def handler(result, ctx):
        if ctx.kind == GroupTaskKind.FOLLOWER.value and ctx.result_handler_attempt == 1:
            return ResubmitJob(payload={"value": "retry"})
        return None

    executor = ensure_lifecycle_executor(
        SuccessExecutor(),
        controller,
        result_handler=handler,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(GroupSpec(group_id="g-follow", followers_total=1, warm_delay_s=0.0))
    await controller.wait_group_done("g-follow")
    await controller.close()
    await scheduler_task

    _assert_resubmit_job_queued_after_handled(sink.events, kind=GroupTaskKind.FOLLOWER.value)


@pytest.mark.asyncio
async def test_result_handler_resubmit_propagates_trace_context() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
        event_bus=bus,
    )
    trace_context = {"trace_id": "a" * 32, "span_id": "b" * 16}

    async def handler(result, ctx):
        if ctx.kind == GroupTaskKind.PRIMER.value and ctx.result_handler_attempt == 1:
            return ResubmitJob(payload={"value": "retry"})
        return None

    executor = ensure_lifecycle_executor(
        TraceContextExecutor(trace_context),
        controller,
        result_handler=handler,
        result_handler_telemetry=ResultHandlerTelemetryConfig(emit_job_span=False),
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(GroupSpec(group_id="g-trace", followers_total=0, warm_delay_s=0.0))
    await controller.wait_group_done("g-trace")
    await controller.close()
    await scheduler_task

    retrying = next(
        event
        for event in sink.events
        if event.type == "job_retrying"
        and event.payload
        and event.payload.get("source") == "result_handler"
    )
    resubmitted = next(event for event in sink.events if event.type == "job_resubmitted")
    handled = next(
        event
        for event in sink.events
        if event.type == "job_result_handled"
        and event.payload
        and event.payload.get("action") == "resubmit"
    )

    assert retrying.payload.get("trace_context") == trace_context
    assert resubmitted.payload.get("trace_context") == trace_context
    assert handled.payload.get("trace_context") == trace_context


@pytest.mark.asyncio
async def test_accept_result_emits_no_handler_events() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)
    scheduler = WorkStealingScheduler(
        pools=[
            PoolConfig(name="primer", preferred_kinds=["primer"], workers=1),
            PoolConfig(name="follower", preferred_kinds=["follower"], workers=1),
        ],
        event_bus=bus,
    )

    async def handler(result, ctx):
        if ctx.kind == GroupTaskKind.PRIMER.value:
            return AcceptResult()
        return None

    executor = ensure_lifecycle_executor(
        SuccessExecutor(),
        controller,
        result_handler=handler,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(GroupSpec(group_id="g-accept", followers_total=1, warm_delay_s=0.0))
    await controller.wait_group_done("g-accept")
    await controller.close()
    await scheduler_task

    types = [event.type for event in sink.events]
    assert "job_result_handled" not in types
    assert "job_result_handler_failed" not in types
