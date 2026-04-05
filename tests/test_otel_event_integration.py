import asyncio

import pytest

from opentelemetry import trace as otel_trace
from opentelemetry.sdk.trace import TracerProvider as SDKTracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from acty_core.core.types import Job, JobResult
from acty_core.events import EventBus
from acty_core.events.sinks.otel import OtelEventSink
from acty_core.executors import ensure_lifecycle_executor
from acty_core.lifecycle import GroupLifecycleController, GroupSpec
from acty_core.scheduler import PoolConfig, WorkStealingScheduler


class FailingExecutor:
    async def execute(self, job: Job, *, pool: str) -> JobResult:
        _ = pool
        raise RuntimeError(f"boom-{job.id}")


def _install_exporter() -> tuple[InMemorySpanExporter, SDKTracerProvider]:
    exporter = InMemorySpanExporter()
    provider = otel_trace.get_tracer_provider()
    if not isinstance(provider, SDKTracerProvider):
        provider = SDKTracerProvider()
        otel_trace.set_tracer_provider(provider)
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return exporter, provider


@pytest.mark.asyncio
async def test_otel_event_sink_links_to_job_span() -> None:
    exporter, provider = _install_exporter()
    sink = OtelEventSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="primer", preferred_kinds=["primer"], workers=1)],
        event_bus=bus,
    )

    executor = ensure_lifecycle_executor(FailingExecutor(), controller)

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    await controller.add_group(
        GroupSpec(
            group_id="g-otel-event",
            followers_total=0,
            warm_delay_s=0.0,
            payload={},
        )
    )
    await controller.wait_group_done("g-otel-event")
    await controller.close()
    await scheduler_task
    provider.force_flush()

    spans = exporter.get_finished_spans()
    job_spans = [span for span in spans if span.name == "acty.job"]
    event_spans = [span for span in spans if span.name == "acty.event.job_failed"]
    assert job_spans
    assert event_spans
    job_span = job_spans[0]
    event_span = event_spans[0]
    assert event_span.links
    link = event_span.links[0]
    assert link.context.trace_id == job_span.context.trace_id
    assert link.context.span_id == job_span.context.span_id
