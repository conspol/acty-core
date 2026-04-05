import pytest

from opentelemetry import trace as otel_trace
from opentelemetry.sdk.trace import TracerProvider as SDKTracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from acty_core.events import Event
from acty_core.events.sinks.otel import OtelEventSink


def _install_exporter() -> tuple[InMemorySpanExporter, SDKTracerProvider]:
    exporter = InMemorySpanExporter()
    provider = otel_trace.get_tracer_provider()
    if not isinstance(provider, SDKTracerProvider):
        provider = SDKTracerProvider()
        otel_trace.set_tracer_provider(provider)
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return exporter, provider


@pytest.mark.asyncio
async def test_otel_event_sink_filters_and_truncates() -> None:
    exporter, provider = _install_exporter()
    sink = OtelEventSink(include_event_types=["job_failed"], max_text_chars=5)
    event = Event(
        schema_version=1,
        run_id="run",
        seq=1,
        ts=0.0,
        type="job_failed",
        payload={"error": "abcdefgh", "reason": "ijklmnop", "attempt": 2},
        job_id="job-1",
        group_id="group-1",
        follower_id="follower-1",
        pool="pool-a",
        kind="primer",
    )

    await sink.handle(event)
    provider.force_flush()

    spans = exporter.get_finished_spans()
    assert spans
    span = next(span for span in spans if span.name == "acty.event.job_failed")
    attrs = span.attributes
    assert attrs["acty.event_type"] == "job_failed"
    assert attrs["acty.job_id"] == "job-1"
    assert attrs["acty.group_id"] == "group-1"
    assert attrs["acty.follower_id"] == "follower-1"
    assert attrs["acty.pool"] == "pool-a"
    assert attrs["acty.kind"] == "primer"
    assert attrs["attempt"] == 2
    assert attrs["error"] == "abcde"
    assert attrs["reason"] == "ijklm"


@pytest.mark.asyncio
async def test_otel_event_sink_links_when_trace_context_present() -> None:
    exporter, provider = _install_exporter()
    sink = OtelEventSink(include_event_types=["job_failed"])

    tracer = provider.get_tracer(__name__)
    with tracer.start_as_current_span("llm-span") as llm_span:
        span_context = llm_span.get_span_context()
        trace_context = {
            "trace_id": f"{span_context.trace_id:032x}",
            "span_id": f"{span_context.span_id:016x}",
        }

    event = Event(
        schema_version=1,
        run_id="run",
        seq=2,
        ts=0.0,
        type="job_failed",
        payload={"trace_context": trace_context},
        job_id="job-2",
        group_id="group-2",
        follower_id=None,
        pool=None,
        kind=None,
    )

    await sink.handle(event)
    provider.force_flush()

    spans = exporter.get_finished_spans()
    event_span = next(span for span in spans if span.name == "acty.event.job_failed")
    assert event_span.links
    link = event_span.links[0]
    assert link.context.trace_id == span_context.trace_id
    assert link.context.span_id == span_context.span_id


@pytest.mark.asyncio
async def test_otel_event_sink_links_without_parent_under_active_span() -> None:
    exporter, provider = _install_exporter()
    sink = OtelEventSink(include_event_types=["job_failed"])

    tracer = provider.get_tracer(__name__)
    with tracer.start_as_current_span("llm-span") as llm_span:
        span_context = llm_span.get_span_context()
        trace_context = {
            "trace_id": f"{span_context.trace_id:032x}",
            "span_id": f"{span_context.span_id:016x}",
        }

    event = Event(
        schema_version=1,
        run_id="run",
        seq=3,
        ts=0.0,
        type="job_failed",
        payload={"trace_context": trace_context},
        job_id="job-3",
        group_id="group-3",
        follower_id=None,
        pool=None,
        kind=None,
    )

    with tracer.start_as_current_span("unrelated"):
        await sink.handle(event)
    provider.force_flush()

    event_span = next(span for span in exporter.get_finished_spans() if span.name == "acty.event.job_failed")
    assert event_span.parent is None
    assert event_span.links
    link = event_span.links[0]
    assert link.context.trace_id == span_context.trace_id
    assert link.context.span_id == span_context.span_id


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "event_type,payload,expected_attrs",
    [
        (
            "job_retrying",
            {"attempt": 2, "action": "resubmit", "reason": "retry", "source": "core"},
            {"acty.event_type": "job_retrying"},
        ),
        (
            "job_failed",
            {"attempt": 1, "error": "boom", "error_type": "RuntimeError"},
            {"acty.event_type": "job_failed"},
        ),
        (
            "job_result_handled",
            {"action": "resubmit", "result_handler_attempt": 3, "reason": "prompted_parse_failed"},
            {"acty.event_type": "job_result_handled"},
        ),
        (
            "group_failed",
            {"reason": "follower_failed", "error": "boom"},
            {"acty.event_type": "group_failed"},
        ),
        (
            "group_done",
            {"reason": "complete"},
            {"acty.event_type": "group_done"},
        ),
    ],
)
async def test_otel_event_sink_emits_required_attributes(
    event_type: str,
    payload: dict,
    expected_attrs: dict,
) -> None:
    exporter, provider = _install_exporter()
    sink = OtelEventSink(include_event_types=[event_type])
    event = Event(
        schema_version=1,
        run_id="run",
        seq=10,
        ts=0.0,
        type=event_type,
        payload=payload,
        job_id="job-attr",
        group_id="group-attr",
        follower_id="follower-attr",
        pool="pool-attr",
        kind="primer",
    )

    await sink.handle(event)
    provider.force_flush()

    span = next(span for span in exporter.get_finished_spans() if span.name == f"acty.event.{event_type}")
    attrs = span.attributes
    assert attrs["acty.event_type"] == expected_attrs["acty.event_type"]
    assert attrs["acty.job_id"] == "job-attr"
    assert attrs["acty.group_id"] == "group-attr"
    assert attrs["acty.follower_id"] == "follower-attr"
    assert attrs["acty.pool"] == "pool-attr"
    assert attrs["acty.kind"] == "primer"


@pytest.mark.asyncio
async def test_otel_event_sink_redacts_secrets() -> None:
    exporter, provider = _install_exporter()
    sink = OtelEventSink(include_event_types=["job_failed"], max_text_chars=2000)
    event = Event(
        schema_version=1,
        run_id="run",
        seq=3,
        ts=0.0,
        type="job_failed",
        payload={
            "error": "Bearer sk-abcdef1234567890 should be hidden",
            "reason": "api_key=secretvalue",
        },
        job_id="job-3",
        group_id="group-3",
        follower_id=None,
        pool=None,
        kind=None,
    )

    await sink.handle(event)
    provider.force_flush()

    span = next(span for span in exporter.get_finished_spans() if span.name == "acty.event.job_failed")
    attrs = span.attributes
    assert "sk-abcdef1234567890" not in attrs["error"]
    assert "[redacted]" in attrs["error"]
    assert "secretvalue" not in attrs["reason"]


@pytest.mark.asyncio
async def test_otel_event_sink_uses_root_span_without_trace_context() -> None:
    exporter, provider = _install_exporter()
    sink = OtelEventSink(include_event_types=["job_failed"])
    tracer = provider.get_tracer(__name__)

    with tracer.start_as_current_span("unrelated"):
        event = Event(
            schema_version=1,
            run_id="run",
            seq=4,
            ts=0.0,
            type="job_failed",
            payload={"error": "oops"},
            job_id="job-root",
            group_id="group-root",
            follower_id=None,
            pool=None,
            kind=None,
        )
        await sink.handle(event)
    provider.force_flush()

    event_span = next(span for span in exporter.get_finished_spans() if span.name == "acty.event.job_failed")
    assert event_span.parent is None
