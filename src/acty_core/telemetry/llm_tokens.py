"""Cached token usage helpers for LLM telemetry."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any


def extract_cached_tokens(output: Any) -> int | None:
    generations = _value_from(output, "generations")
    if isinstance(generations, Sequence) and generations:
        first = generations[0]
        if isinstance(first, Sequence) and first:
            cached = extract_cached_tokens(first[0])
            if cached is not None:
                return cached
    llm_output = _value_from(output, "llm_output")
    token_usage = _value_from(llm_output, "token_usage")
    cached = _extract_cached_from_token_usage(token_usage)
    if cached is not None:
        return cached
    usage_metadata = _value_from(llm_output, "usage_metadata")
    cached = _extract_cached_from_usage_metadata(usage_metadata)
    if cached is not None:
        return cached
    response_metadata = _value_from(output, "response_metadata")
    token_usage = _value_from(response_metadata, "token_usage")
    cached = _extract_cached_from_token_usage(token_usage)
    if cached is not None:
        return cached
    usage_metadata = _value_from(response_metadata, "usage_metadata")
    cached = _extract_cached_from_usage_metadata(usage_metadata)
    if cached is not None:
        return cached
    usage_metadata = _value_from(output, "usage_metadata")
    cached = _extract_cached_from_usage_metadata(usage_metadata)
    if cached is not None:
        return cached
    generation_info = _value_from(output, "generation_info")
    cached = _extract_cached_from_token_usage(generation_info)
    if cached is not None:
        return cached
    message = _value_from(output, "message")
    if message is not None:
        cached = extract_cached_tokens(message)
        if cached is not None:
            return cached
    return None


def cached_token_attributes(output: Any) -> dict[str, int]:
    cache_read = extract_cached_tokens(output)
    if cache_read is None:
        return {}
    return {
        "llm.token_count.prompt_details.cache_read": cache_read,
        "gen_ai.usage.details.precached_prompt_tokens": cache_read,
    }


def _extract_cached_from_token_usage(token_usage: Any) -> int | None:
    if token_usage is None:
        return None
    for key in (
        "precached_prompt_tokens",
        "cache_read_input_tokens",
        "cache_read",
        "cached_prompt_tokens",
    ):
        if (cached := _coerce_int(_value_from(token_usage, key))) is not None:
            return cached
    return None


def _extract_cached_from_usage_metadata(usage_metadata: Any) -> int | None:
    if usage_metadata is None:
        return None
    input_token_details = _value_from(usage_metadata, "input_token_details")
    if input_token_details is not None:
        if (cached := _coerce_int(_value_from(input_token_details, "cache_read"))) is not None:
            return cached
        if (cached := _coerce_int(_value_from(input_token_details, "cache_read_input_tokens"))) is not None:
            return cached
    if (cached := _coerce_int(_value_from(usage_metadata, "cache_read"))) is not None:
        return cached
    if (cached := _coerce_int(_value_from(usage_metadata, "cache_read_input_tokens"))) is not None:
        return cached
    return None


def _value_from(container: Any, key: str) -> Any:
    if container is None:
        return None
    if isinstance(container, Mapping):
        return container.get(key)
    if hasattr(container, key):
        try:
            return getattr(container, key)
        except Exception:
            return None
    if hasattr(container, "model_dump"):
        try:
            data = container.model_dump(exclude_none=True)
        except Exception:
            data = None
        if isinstance(data, Mapping):
            return data.get(key)
    data = getattr(container, "__dict__", None)
    if isinstance(data, Mapping):
        return data.get(key)
    return None


def _coerce_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


__all__ = ["extract_cached_tokens", "cached_token_attributes"]
