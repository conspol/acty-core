import asyncio

import pytest

from opentelemetry import trace as otel_trace
from opentelemetry.sdk.trace import TracerProvider as SDKTracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from acty_core.core.types import Job, JobId, JobResult
from acty_core.executors import ensure_lifecycle_executor
import acty_core.executors as executors_module
from acty_core.lifecycle import GroupLifecycleController, GroupSpec, GroupTaskKind
from acty_core.result_handlers import FailResult, ReplaceResult, ResubmitJob
from acty_core.telemetry import TelemetryPrivacyConfig
from acty_core.scheduler import PoolConfig, WorkStealingScheduler
from acty_core.lifecycle import PrimerFailurePolicy, PrimerRetryDecision


class DummySchema:
    pass


class StaticExecutor:
    def __init__(self, output: str) -> None:
        self._output = output

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        _ = pool
        return JobResult(
            job_id=job.id,
            kind=job.kind,
            ok=True,
            output={"result": self._output},
            group_id=job.group_id,
            follower_id=job.follower_id,
        )


def _install_exporter() -> tuple[InMemorySpanExporter, SDKTracerProvider]:
    exporter = InMemorySpanExporter()
    provider = otel_trace.get_tracer_provider()
    if not isinstance(provider, SDKTracerProvider):
        provider = SDKTracerProvider()
        otel_trace.set_tracer_provider(provider)
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return exporter, provider


def test_parse_failed_event_payload_truncates_snippet(monkeypatch) -> None:
    monkeypatch.setattr(executors_module, "_should_emit_snippet", lambda *_: True)

    class DummySpan:
        def __init__(self) -> None:
            self.events = []

        def is_recording(self) -> bool:
            return True

        def add_event(self, name, attributes=None) -> None:
            self.events.append((name, attributes))

    job = Job(
        id=JobId("job-1"),
        kind="primer",
        payload={"structured_mode": "prompted", "prompted_schema": DummySchema},
    )
    result = JobResult(job_id=job.id, kind=job.kind, ok=True, output={"result": "x" * 20})
    span = DummySpan()

    executors_module._maybe_emit_parse_failed(
        span,
        job,
        result,
        reason="prompted_parse_failed",
        action="resubmit",
        attempt=1,
        result_handler_attempt=2,
        max_snippet_chars=5,
    )

    assert span.events
    name, attrs = span.events[0]
    assert name == "acty.parse_failed"
    assert attrs["reason"] == "prompted_parse_failed"
    assert attrs["action"] == "resubmit"
    assert attrs["attempt"] == 1
    assert attrs["result_handler_attempt"] == 2
    assert attrs["snippet"] == "xxxxx"


@pytest.mark.asyncio
async def test_parse_failed_event_respects_snippet_privacy_gate() -> None:
    exporter, provider = _install_exporter()
    controller = GroupLifecycleController()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
    )

    async def handler(result, ctx):
        _ = result
        _ = ctx
        return FailResult(error="parse_failed", reason="prompted_parse_failed")

    executor = ensure_lifecycle_executor(
        StaticExecutor("not json"),
        controller,
        result_handler=handler,
        telemetry_privacy=TelemetryPrivacyConfig(emit_output_snippets=False),
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(
        GroupSpec(
            group_id="g-privacy",
            followers_total=0,
            warm_delay_s=0.0,
            payload={
                "structured_mode": "prompted",
                "prompted_schema": DummySchema,
            },
        )
    )
    await controller.wait_group_done("g-privacy")
    await controller.close()
    await scheduler_task
    provider.force_flush()

    spans = exporter.get_finished_spans()
    parse_failed = [
        event
        for span in spans
        if span.name.startswith("acty.job")
        for event in span.events
        if event.name == "acty.parse_failed"
    ]
    assert parse_failed
    assert all("snippet" not in event.attributes for event in parse_failed)


@pytest.mark.asyncio
async def test_parse_failed_and_repaired_events_emitted() -> None:
    exporter, provider = _install_exporter()
    controller = GroupLifecycleController()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
    )

    async def handler(result, ctx):
        if ctx.result_handler_attempt == 1:
            payload = dict(ctx.job.payload)
            payload["meta"] = {"repair_attempt": 1}
            return ResubmitJob(
                payload=payload,
                reason="prompted_parse_failed",
                context_policy="drop_cache",
            )
        return None

    executor = ensure_lifecycle_executor(
        StaticExecutor("not json"),
        controller,
        result_handler=handler,
        max_result_handler_attempts=3,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(
        GroupSpec(
            group_id="g-otel",
            followers_total=0,
            warm_delay_s=0.0,
            payload={
                "structured_mode": "prompted",
                "prompted_schema": DummySchema,
            },
        )
    )
    await controller.wait_group_done("g-otel")
    await controller.close()
    await scheduler_task
    provider.force_flush()

    spans = exporter.get_finished_spans()
    parse_failed = [
        event
        for span in spans
        if span.name.startswith("acty.job")
        for event in span.events
        if event.name == "acty.parse_failed"
    ]
    parse_repaired = [
        event
        for span in spans
        if span.name.startswith("acty.job")
        for event in span.events
        if event.name == "acty.parse_repaired"
    ]
    assert any(event.attributes.get("action") == "resubmit" for event in parse_failed)
    assert any(event.attributes.get("reason") == "prompted_parse_failed" for event in parse_failed)
    assert any(event.attributes.get("repair_attempt") == 1 for event in parse_repaired)


@pytest.mark.asyncio
async def test_parse_failed_marks_span_error_on_final_failure() -> None:
    exporter, provider = _install_exporter()
    controller = GroupLifecycleController()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
    )

    async def handler(result, ctx):
        _ = result
        _ = ctx
        return FailResult(error="parse_failed", reason="prompted_parse_failed")

    executor = ensure_lifecycle_executor(
        StaticExecutor("still bad"),
        controller,
        result_handler=handler,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(
        GroupSpec(
            group_id="g-final",
            followers_total=0,
            warm_delay_s=0.0,
            payload={
                "structured_mode": "prompted",
                "prompted_schema": DummySchema,
            },
        )
    )
    await controller.wait_group_done("g-final")
    await controller.close()
    await scheduler_task
    provider.force_flush()

    spans = [span for span in exporter.get_finished_spans() if span.name.startswith("acty.job")]
    assert spans
    assert any(span.status.status_code is StatusCode.ERROR for span in spans)


@pytest.mark.asyncio
async def test_job_span_persists_across_repairs_and_uses_run_name() -> None:
    exporter, provider = _install_exporter()
    controller = GroupLifecycleController()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
    )

    async def handler(result, ctx):
        if ctx.result_handler_attempt == 1:
            payload = dict(ctx.job.payload)
            payload["meta"] = {"repair_attempt": 1}
            invoke_kwargs = dict(payload.get("invoke_kwargs") or {})
            config = dict(invoke_kwargs.get("config") or {})
            config["run_name"] = "state_consistency/repair-1"
            invoke_kwargs["config"] = config
            payload["invoke_kwargs"] = invoke_kwargs
            return ResubmitJob(
                payload=payload,
                reason="prompted_parse_failed",
                context_policy="drop_cache",
            )
        return ReplaceResult(result, reason="prompted_repairer_exhausted")

    executor = ensure_lifecycle_executor(
        StaticExecutor("not json"),
        controller,
        result_handler=handler,
        max_result_handler_attempts=3,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(
        GroupSpec(
            group_id="g-span-name",
            followers_total=0,
            warm_delay_s=0.0,
            payload={
                "structured_mode": "prompted",
                "prompted_schema": DummySchema,
                "invoke_kwargs": {"config": {"run_name": "state_consistency"}},
            },
        )
    )
    await controller.wait_group_done("g-span-name")
    await controller.close()
    await scheduler_task
    provider.force_flush()

    spans = [span for span in exporter.get_finished_spans() if span.name == "state_consistency"]
    assert len(spans) == 1
    assert spans[0].status.status_code is StatusCode.ERROR


@pytest.mark.asyncio
async def test_job_span_persists_across_multiple_repairs() -> None:
    exporter, provider = _install_exporter()
    controller = GroupLifecycleController()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
    )

    async def handler(result, ctx):
        if ctx.result_handler_attempt <= 2:
            payload = dict(ctx.job.payload)
            payload["meta"] = {"repair_attempt": ctx.result_handler_attempt}
            invoke_kwargs = dict(payload.get("invoke_kwargs") or {})
            config = dict(invoke_kwargs.get("config") or {})
            config["run_name"] = f"state_consistency/repair-{ctx.result_handler_attempt}"
            invoke_kwargs["config"] = config
            payload["invoke_kwargs"] = invoke_kwargs
            return ResubmitJob(
                payload=payload,
                reason="prompted_parse_failed",
                context_policy="drop_cache",
            )
        return ReplaceResult(result, reason="prompted_repairer_exhausted")

    executor = ensure_lifecycle_executor(
        StaticExecutor("not json"),
        controller,
        result_handler=handler,
        max_result_handler_attempts=3,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(
        GroupSpec(
            group_id="g-multi-repair",
            followers_total=0,
            warm_delay_s=0.0,
            payload={
                "structured_mode": "prompted",
                "prompted_schema": DummySchema,
                "invoke_kwargs": {"config": {"run_name": "state_consistency"}},
            },
        )
    )
    await controller.wait_group_done("g-multi-repair")
    await controller.close()
    await scheduler_task
    provider.force_flush()

    spans = [span for span in exporter.get_finished_spans() if span.name == "state_consistency"]
    assert len(spans) == 1
    assert spans[0].status.status_code is StatusCode.ERROR


@pytest.mark.asyncio
async def test_job_span_normalizes_repair_suffix() -> None:
    exporter, provider = _install_exporter()
    controller = GroupLifecycleController()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
    )

    executor = ensure_lifecycle_executor(
        StaticExecutor("ok"),
        controller,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(
        GroupSpec(
            group_id="g-repair-suffix",
            followers_total=0,
            warm_delay_s=0.0,
            payload={"invoke_kwargs": {"config": {"run_name": "metric_x/repair-2"}}},
        )
    )
    await controller.wait_group_done("g-repair-suffix")
    await controller.close()
    await scheduler_task
    provider.force_flush()

    spans = [span for span in exporter.get_finished_spans() if span.name == "metric_x"]
    assert len(spans) == 1


@pytest.mark.asyncio
async def test_job_span_survives_core_retry() -> None:
    exporter, provider = _install_exporter()

    async def primer_retry_callback(group_id, attempt, error, payload, meta):
        _ = (group_id, error, meta)
        if attempt == 1:
            return PrimerRetryDecision(payload=payload, delay_s=0.0)
        return None

    controller = GroupLifecycleController(
        primer_failure_policy=PrimerFailurePolicy.RETRY,
        primer_retry_callback=primer_retry_callback,
    )
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
    )

    class FlakyExecutor:
        def __init__(self) -> None:
            self.calls = 0

        async def execute(self, job: Job, *, pool: str) -> JobResult:
            _ = pool
            self.calls += 1
            if self.calls == 1:
                return JobResult(job_id=job.id, kind=job.kind, ok=False, error="boom", group_id=job.group_id)
            return JobResult(job_id=job.id, kind=job.kind, ok=True, output={"ok": True}, group_id=job.group_id)

    executor = ensure_lifecycle_executor(
        FlakyExecutor(),
        controller,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(
        GroupSpec(
            group_id="g-core-retry",
            followers_total=0,
            warm_delay_s=0.0,
            payload={"invoke_kwargs": {"config": {"run_name": "core_retry_metric"}}},
        )
    )
    await controller.wait_group_done("g-core-retry")
    await controller.close()
    await scheduler_task
    provider.force_flush()

    spans = [span for span in exporter.get_finished_spans() if span.name == "core_retry_metric"]
    assert len(spans) == 1
    assert spans[0].status.status_code is not StatusCode.ERROR


@pytest.mark.asyncio
async def test_job_span_closes_when_resubmit_skipped_after_cancel() -> None:
    exporter, provider = _install_exporter()
    controller = GroupLifecycleController()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
    )

    async def handler(result, ctx):
        await controller.cancel_group(str(ctx.group_id), reason="cancelled")
        payload = dict(ctx.job.payload)
        payload["meta"] = {"repair_attempt": 1}
        return ResubmitJob(
            payload=payload,
            reason="prompted_parse_failed",
            context_policy="drop_cache",
        )

    executor = ensure_lifecycle_executor(
        StaticExecutor("not json"),
        controller,
        result_handler=handler,
    )

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(
        GroupSpec(
            group_id="g-cancel-repair",
            followers_total=0,
            warm_delay_s=0.0,
            payload={
                "structured_mode": "prompted",
                "prompted_schema": DummySchema,
                "invoke_kwargs": {"config": {"run_name": "state_consistency"}},
            },
        )
    )
    await controller.wait_group_done("g-cancel-repair")
    await controller.close()
    await scheduler_task
    provider.force_flush()

    spans = [span for span in exporter.get_finished_spans() if span.name == "state_consistency"]
    assert len(spans) == 1
