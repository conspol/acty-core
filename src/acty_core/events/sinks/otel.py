"""OTel event sink for high-value runtime events."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from acty_core.events.payloads import redact_secrets, sanitize_for_event
from acty_core.events.sinks.base import EventSink
from acty_core.events.types import Event

try:  # Optional OpenTelemetry dependency.
    from opentelemetry import context as otel_context
    from opentelemetry import trace as otel_trace
    from opentelemetry.trace import Link, SpanContext, TraceFlags, TraceState
except Exception:  # pragma: no cover - optional dependency
    otel_context = None
    otel_trace = None
    Link = None
    SpanContext = None
    TraceFlags = None
    TraceState = None

_DEFAULT_EVENT_TYPES = (
    "job_retrying",
    "job_failed",
    "job_result_handled",
    "group_failed",
    "group_done",
)


class OtelEventSink(EventSink):
    def __init__(
        self,
        *,
        enabled: bool = True,
        include_event_types: Sequence[str] | None = None,
        max_text_chars: int = 2000,
    ) -> None:
        self._enabled = bool(enabled)
        if include_event_types is None:
            self._include_event_types = frozenset(_DEFAULT_EVENT_TYPES)
        else:
            self._include_event_types = frozenset(str(item) for item in include_event_types)
        self._max_text_chars = max(0, int(max_text_chars))

    async def handle(self, event: Event) -> None:
        if not self._enabled:
            return
        if event.type not in self._include_event_types:
            return
        if otel_trace is None:
            return

        payload = event.payload if isinstance(event.payload, Mapping) else None
        links, root_context = _build_link_context(payload)
        tracer = otel_trace.get_tracer(__name__)
        span_name = f"acty.event.{event.type}"
        with tracer.start_as_current_span(span_name, links=links, context=root_context) as span:
            _set_span_attributes(span, _build_attributes(event, payload, max_text_chars=self._max_text_chars))


def _build_attributes(
    event: Event,
    payload: Mapping[str, Any] | None,
    *,
    max_text_chars: int,
) -> dict[str, Any]:
    attributes: dict[str, Any] = {
        "acty.event_type": event.type,
    }
    if event.job_id is not None:
        attributes["acty.job_id"] = str(event.job_id)
    if event.group_id is not None:
        attributes["acty.group_id"] = str(event.group_id)
    if event.follower_id is not None:
        attributes["acty.follower_id"] = str(event.follower_id)
    if event.kind is not None:
        attributes["acty.kind"] = str(event.kind)
    if event.pool is not None:
        attributes["acty.pool"] = str(event.pool)

    if payload is None:
        return attributes

    for key in (
        "attempt",
        "error_type",
        "error",
        "action",
        "reason",
        "source",
        "result_handler_attempt",
    ):
        if key not in payload:
            continue
        value = payload.get(key)
        if value is None:
            continue
        if key in {"error", "reason"}:
            text = _stringify(value)
            if text is not None:
                redacted = redact_secrets(text)
                attributes[key] = _truncate(redacted, max_text_chars)
            continue
        attributes[key] = sanitize_for_event(value)
    return attributes


def _stringify(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _truncate(text: str, limit: int) -> str:
    if limit <= 0:
        return ""
    if len(text) <= limit:
        return text
    return text[:limit]



def _set_span_attributes(span: Any, attributes: Mapping[str, Any]) -> None:
    if span is None or not getattr(span, "is_recording", lambda: False)():
        return
    for key, value in attributes.items():
        if value is None:
            continue
        span.set_attribute(key, value)


def _build_link_context(
    payload: Mapping[str, Any] | None,
) -> tuple[Sequence[Link] | None, otel_context.Context | None]:
    if otel_context is None:
        return None, None
    if payload is None or Link is None:
        return None, otel_context.Context()
    trace_context = _extract_trace_context(payload)
    if trace_context is None:
        return None, otel_context.Context()
    span_context = _span_context_from_trace_context(trace_context)
    if span_context is None:
        return None, otel_context.Context()
    return [Link(span_context)], otel_context.Context()


def _extract_trace_context(payload: Mapping[str, Any]) -> Mapping[str, Any] | None:
    trace_context = payload.get("trace_context")
    if isinstance(trace_context, Mapping):
        return trace_context
    job_context = payload.get("job_context")
    if isinstance(job_context, Mapping):
        trace_context = job_context.get("trace_context")
        if isinstance(trace_context, Mapping):
            return trace_context
    return None


def _span_context_from_trace_context(trace_context: Mapping[str, Any]) -> SpanContext | None:
    if SpanContext is None or TraceFlags is None or TraceState is None:
        return None
    trace_id = _parse_hex_id(trace_context.get("trace_id"), length=32)
    span_id = _parse_hex_id(trace_context.get("span_id"), length=16)
    if trace_id is None or span_id is None:
        return None
    span_context = SpanContext(
        trace_id=trace_id,
        span_id=span_id,
        is_remote=True,
        trace_flags=TraceFlags(1),
        trace_state=TraceState(),
    )
    return span_context if span_context.is_valid else None


def _parse_hex_id(value: Any, *, length: int) -> int | None:
    if value is None:
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    if not isinstance(value, str):
        value = str(value)
    cleaned = value.strip().lower()
    if cleaned.startswith("0x"):
        cleaned = cleaned[2:]
    if not cleaned:
        return None
    try:
        parsed = int(cleaned, 16)
    except ValueError:
        return None
    max_bits = 4 * length
    if parsed < 0 or parsed >= (1 << max_bits):
        return None
    return parsed
