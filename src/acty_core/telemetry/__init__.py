"""Telemetry privacy policy helpers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable

import structlog

try:  # Optional OpenInference dependency.
    from openinference.instrumentation.config import TraceConfig as _TraceConfig
except Exception:  # pragma: no cover - optional dependency
    _TraceConfig = None

logger = structlog.get_logger(__name__)


def _load_trace_config() -> Any | None:
    if _TraceConfig is None:
        return None
    try:
        return _TraceConfig()
    except Exception:
        return None


def _trace_config_hides(trace_config: Any, flags: Iterable[str]) -> bool:
    for flag in flags:
        try:
            if getattr(trace_config, flag):
                return True
        except Exception:
            continue
    return False


@dataclass(frozen=True)
class TelemetryPrivacyConfig:
    """Decide whether telemetry content should be emitted.

    Precedence:
    1) Explicit overrides (emit_* fields)
    2) OpenInference TraceConfig hide flags (when available)
    3) Default to emit

    emit_inputs acts as a global input gate: if set to False, all input
    emission is suppressed regardless of other settings.
    """

    emit_input_messages: bool | None = None
    emit_output_snippets: bool | None = None
    emit_output_messages: bool | None = None
    emit_inputs: bool | None = None

    def __post_init__(self) -> None:
        overrides = {
            "emit_input_messages": self.emit_input_messages,
            "emit_output_snippets": self.emit_output_snippets,
            "emit_output_messages": self.emit_output_messages,
            "emit_inputs": self.emit_inputs,
        }
        overrides = {key: value for key, value in overrides.items() if value is not None}
        if overrides:
            logger.debug("telemetry_privacy_override", **overrides)

    def should_emit_inputs(self) -> bool:
        if self.emit_inputs is not None:
            return bool(self.emit_inputs)
        trace_config = _load_trace_config()
        if trace_config is None:
            return True
        return not _trace_config_hides(trace_config, ("hide_inputs",))

    def should_emit_input_messages(self) -> bool:
        if self.emit_inputs is False:
            return False
        if self.emit_input_messages is not None:
            return bool(self.emit_input_messages)
        if self.emit_inputs is True:
            return True
        trace_config = _load_trace_config()
        if trace_config is None:
            return True
        return not _trace_config_hides(
            trace_config,
            ("hide_inputs", "hide_input_messages", "hide_input_text"),
        )

    def should_emit_output_messages(self) -> bool:
        if self.emit_output_messages is not None:
            return bool(self.emit_output_messages)
        trace_config = _load_trace_config()
        if trace_config is None:
            return True
        return not _trace_config_hides(
            trace_config,
            ("hide_outputs", "hide_output_messages", "hide_output_text"),
        )

    def should_emit_output_snippets(self) -> bool:
        if self.emit_output_snippets is not None:
            return bool(self.emit_output_snippets)
        trace_config = _load_trace_config()
        if trace_config is None:
            return True
        return not _trace_config_hides(
            trace_config,
            ("hide_outputs", "hide_output_messages", "hide_output_text"),
        )


__all__ = ["TelemetryPrivacyConfig"]
