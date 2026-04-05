"""Helpers for event payload normalization."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from typing import Any, Mapping

from acty_core.core.types import Job

_MAX_MESSAGE_CHARS = 200

_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)\b(bearer)\s+[a-z0-9\-\._~\+/]+=*"), r"\1 [redacted]"),
    (re.compile(r"(?i)\b(api[_-]?key|token|secret)\s*[:=]\s*[^\s,;]+"), r"\1=[redacted]"),
    (re.compile(r"(?i)\bsk-[a-z0-9]{16,}\b"), "[redacted]"),
)


@dataclass(frozen=True)
class ErrorPayloadPolicy:
    include_raw_error: bool = False
    raw_error_max_chars: int = 0
    hash_raw_error: bool = True

    def __post_init__(self) -> None:
        if self.raw_error_max_chars < 0:
            raise ValueError("raw_error_max_chars must be >= 0")


def sanitize_for_event(value: Any, *, _seen: set[int] | None = None, _depth: int = 0) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if _seen is None:
        _seen = set()
    value_id = id(value)
    if value_id in _seen:
        return "<recursion>"
    if _depth >= 5:
        return str(value)
    _seen.add(value_id)
    if isinstance(value, Mapping):
        return {str(key): sanitize_for_event(val, _seen=_seen, _depth=_depth + 1) for key, val in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [sanitize_for_event(item, _seen=_seen, _depth=_depth + 1) for item in value]
    return str(value)


def _safe_str(value: Any) -> str | None:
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


def redact_secrets(text: str) -> str:
    redacted = text
    for pattern, replacement in _SECRET_PATTERNS:
        redacted = pattern.sub(replacement, redacted)
    return redacted


def build_error_info(
    error: Exception | str | None,
    *,
    message: str | None = None,
    error_type: str | None = None,
    category: str | None = None,
    code: str | None = None,
    http_status: int | None = None,
    request_id: str | None = None,
    session_id: str | None = None,
    provider: str | None = None,
    raw_error: str | None = None,
    policy: ErrorPayloadPolicy | None = None,
) -> dict[str, Any]:
    policy = policy or ErrorPayloadPolicy()
    raw_text = _safe_str(raw_error)
    if raw_text is None and error is not None:
        raw_text = _safe_str(error)
    msg = _safe_str(message) or raw_text or "unknown_error"
    msg = _truncate(msg, _MAX_MESSAGE_CHARS)
    inferred_type = error_type
    if inferred_type is None and isinstance(error, Exception):
        inferred_type = error.__class__.__name__
    if inferred_type is None and isinstance(error, str):
        lowered = error.lower()
        if lowered in {"cancelled", "canceled"}:
            inferred_type = "CancelledError"
    if inferred_type is None:
        inferred_type = "Error"

    info: dict[str, Any] = {
        "message": msg,
        "type": _safe_str(inferred_type) or "Error",
    }
    if category is not None:
        info["category"] = _safe_str(category)
    if code is not None:
        info["code"] = _safe_str(code)
    if isinstance(http_status, int):
        info["http_status"] = http_status
    if request_id:
        info["request_id"] = _safe_str(request_id)
    if session_id:
        info["session_id"] = _safe_str(session_id)
    if provider:
        info["provider"] = _safe_str(provider)

    if raw_text:
        if policy.hash_raw_error:
            info["raw_error_hash"] = hashlib.sha256(raw_text.encode("utf-8", errors="replace")).hexdigest()
        if policy.include_raw_error:
            info["raw_error_included"] = True
            raw_truncated = _truncate(raw_text, policy.raw_error_max_chars)
            if raw_truncated:
                redacted = redact_secrets(raw_truncated)
                if redacted != msg:
                    info["raw_error_truncated"] = redacted
    return info


def extract_job_context(
    payload: Mapping[str, Any] | None,
    *,
    group_context: Mapping[str, Any] | None = None,
) -> Mapping[str, Any] | None:
    if payload is not None and not isinstance(payload, Mapping):
        payload = None
    if group_context is not None and not isinstance(group_context, Mapping):
        group_context = None

    job_context: dict[str, Any] = {}

    invoke_kwargs = payload.get("invoke_kwargs") if payload else None
    if isinstance(invoke_kwargs, Mapping):
        config = invoke_kwargs.get("config")
        if isinstance(config, Mapping):
            run_name = config.get("run_name")
            if run_name is not None:
                job_context["run_name"] = sanitize_for_event(run_name)

    trace_id = None
    if payload:
        trace_id = payload.get("trace_id")
    if not trace_id and group_context:
        trace_id = group_context.get("trace_id")
    if trace_id is not None:
        job_context["trace_id"] = sanitize_for_event(trace_id)

    prefix_group = None
    if payload:
        prefix_group = payload.get("prefix_group")
    if prefix_group is None and group_context:
        prefix_group = group_context.get("prefix_group")
    if prefix_group is not None:
        job_context["prefix_group"] = sanitize_for_event(prefix_group)

    if payload and "structured_mode" in payload:
        structured_mode = payload.get("structured_mode")
        if structured_mode is not None:
            job_context["structured_mode"] = sanitize_for_event(structured_mode)

    if payload and "retry_attempts" in payload:
        retry_attempts = payload.get("retry_attempts")
        if retry_attempts is not None:
            job_context["retry_attempts"] = sanitize_for_event(retry_attempts)

    meta = payload.get("meta") if payload else None
    if isinstance(meta, Mapping):
        cache_hint = meta.get("cache_hint")
        if cache_hint is not None:
            job_context["cache_hint"] = sanitize_for_event(cache_hint)
        repair_attempt = meta.get("repair_attempt")
        if repair_attempt is not None:
            job_context["repair_attempt"] = sanitize_for_event(repair_attempt)

    if group_context is not None:
        lane = group_context.get("lane")
        if isinstance(lane, str):
            if lane:
                job_context["lane"] = sanitize_for_event(lane)
            else:
                job_context["lane"] = sanitize_for_event("default")
        elif lane is not None:
            job_context["lane"] = sanitize_for_event("default")

    return job_context or None


def job_context_from_job(job: Job) -> Mapping[str, Any] | None:
    payload = job.payload if isinstance(job.payload, Mapping) else None
    group_context = None
    if isinstance(job.context, Mapping):
        context_group = job.context.get("group_context")
        if isinstance(context_group, Mapping):
            group_context = context_group
    return extract_job_context(payload, group_context=group_context)
