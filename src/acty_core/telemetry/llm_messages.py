"""Utilities for LLM input message telemetry."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

_ROLE_ALIASES = {
    "human": "user",
    "ai": "assistant",
    "assistant": "assistant",
    "user": "user",
    "system": "system",
    "tool": "tool",
    "function": "function",
}


def extract_input_messages(
    payload: Any,
    call_input: Any,
    *,
    emit_batched_messages: bool,
) -> tuple[Sequence[Any] | Sequence[Sequence[Any]] | None, int | None]:
    candidate = payload
    if isinstance(payload, Mapping):
        if "payload" in payload and not any(key in payload for key in ("messages", "input", "prompt")):
            inner = payload.get("payload")
            if isinstance(inner, Mapping):
                candidate = inner
        if "messages" in candidate:
            messages = candidate.get("messages")
            extracted, batch_selected = _extract_messages_from_value(
                messages,
                emit_batched_messages=emit_batched_messages,
            )
            if extracted is not None:
                return extracted, batch_selected
    extracted, batch_selected = _extract_messages_from_prompt_value(
        call_input,
        emit_batched_messages=emit_batched_messages,
    )
    if extracted is not None:
        return extracted, batch_selected
    extracted, batch_selected = _extract_messages_from_value(
        call_input,
        emit_batched_messages=emit_batched_messages,
    )
    return extracted, batch_selected


def flatten_messages(
    messages: Sequence[Any],
    *,
    max_messages: int,
    max_message_chars: int,
) -> dict[str, Any]:
    attributes: dict[str, Any] = {}
    total = len(messages)
    emitted = min(total, max_messages)
    truncated = total > max_messages
    for index, message in enumerate(messages[:emitted]):
        role, content, tool_call_id, name = _extract_message_fields(message)
        if role is not None:
            attributes[f"llm.input_messages.{index}.message.role"] = role
        if content is not None:
            content_str = stringify_content(content)
            if content_str is not None and len(content_str) > max_message_chars:
                content_str = content_str[:max_message_chars]
                truncated = True
            if content_str is not None:
                attributes[f"llm.input_messages.{index}.message.content"] = content_str
        if tool_call_id is not None:
            attributes[f"llm.input_messages.{index}.message.tool_call_id"] = tool_call_id
        if name is not None:
            attributes[f"llm.input_messages.{index}.message.name"] = name
    if truncated:
        attributes["acty.message_truncated"] = True
        attributes["acty.message_count_total"] = total
        attributes["acty.message_count_emitted"] = emitted
    return attributes


def flatten_batched_messages(
    batches: Sequence[Sequence[Any]],
    *,
    max_messages: int,
    max_message_chars: int,
) -> dict[str, Any]:
    attributes: dict[str, Any] = {}
    any_truncated = False
    total_messages = 0
    emitted_messages = 0

    for batch_index, batch in enumerate(batches):
        messages = list(batch)
        total = len(messages)
        emitted = min(total, max_messages)
        truncated = total > max_messages
        total_messages += total
        emitted_messages += emitted

        for index, message in enumerate(messages[:emitted]):
            role, content, tool_call_id, name = _extract_message_fields(message)
            if role is not None:
                attributes[f"llm.input_messages.{batch_index}.{index}.message.role"] = role
            if content is not None:
                content_str = stringify_content(content)
                if content_str is not None and len(content_str) > max_message_chars:
                    content_str = content_str[:max_message_chars]
                    truncated = True
                if content_str is not None:
                    attributes[f"llm.input_messages.{batch_index}.{index}.message.content"] = content_str
            if tool_call_id is not None:
                attributes[f"llm.input_messages.{batch_index}.{index}.message.tool_call_id"] = tool_call_id
            if name is not None:
                attributes[f"llm.input_messages.{batch_index}.{index}.message.name"] = name

        if truncated:
            any_truncated = True
            attributes[f"acty.message_batch.{batch_index}.message_truncated"] = True
            attributes[f"acty.message_batch.{batch_index}.message_count_total"] = total
            attributes[f"acty.message_batch.{batch_index}.message_count_emitted"] = emitted

    if any_truncated:
        attributes["acty.message_truncated"] = True
        attributes["acty.message_count_total"] = total_messages
        attributes["acty.message_count_emitted"] = emitted_messages
    return attributes


def normalize_role(role: Any) -> str | None:
    if role is None:
        return None
    try:
        role_str = str(role)
    except Exception:
        return None
    normalized = _ROLE_ALIASES.get(role_str.lower())
    return normalized or role_str


def stringify_content(content: Any) -> str | None:
    if content is None:
        return None
    if isinstance(content, str):
        return content
    try:
        # Keep telemetry attributes ASCII-escaped for stability across exporters/logs.
        return json.dumps(content, default=str, ensure_ascii=True)
    except Exception:
        try:
            return str(content)
        except Exception:
            return None


def _extract_messages_from_prompt_value(
    call_input: Any,
    *,
    emit_batched_messages: bool,
) -> tuple[Sequence[Any] | Sequence[Sequence[Any]] | None, int | None]:
    to_messages = getattr(call_input, "to_messages", None)
    if to_messages is None or not callable(to_messages):
        return None, None
    try:
        messages = to_messages()
    except Exception:
        return None, None
    return _extract_messages_from_value(messages, emit_batched_messages=emit_batched_messages)


def _extract_messages_from_value(
    value: Any,
    *,
    emit_batched_messages: bool,
) -> tuple[Sequence[Any] | Sequence[Sequence[Any]] | None, int | None]:
    if _looks_like_messages(value):
        return list(value), None
    if _looks_like_message_batch(value):
        if emit_batched_messages:
            batches: list[list[Any]] = []
            for batch in value:
                if _looks_like_messages(batch):
                    batches.append(list(batch))
            return batches, None
        return list(value[0]), 0
    return None, None


def _looks_like_messages(value: Any) -> bool:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes, bytearray)):
        return False
    if not value:
        return True
    first = value[0]
    if isinstance(first, Mapping):
        return True
    return any(hasattr(first, attr) for attr in ("content", "role", "type"))


def _looks_like_message_batch(value: Any) -> bool:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes, bytearray)):
        return False
    if not value:
        return False
    return all(_looks_like_messages(item) for item in value)


def _extract_message_fields(message: Any) -> tuple[str | None, Any | None, str | None, str | None]:
    role = None
    content = None
    tool_call_id = None
    name = None
    additional: Mapping[str, Any] | None = None

    if isinstance(message, Mapping):
        if "type" in message and "data" in message and isinstance(message.get("data"), Mapping):
            data = message.get("data") or {}
            role = message.get("role") or data.get("role") or message.get("type") or data.get("type")
            content = data.get("content")
            if content is None:
                content = message.get("content") or data.get("text") or message.get("text")
            tool_call_id = data.get("tool_call_id") or message.get("tool_call_id")
            name = data.get("name") or message.get("name")
            additional = data.get("additional_kwargs") or message.get("additional_kwargs")
        else:
            role = message.get("role") or message.get("type")
            content = message.get("content")
            if content is None:
                content = message.get("text")
            tool_call_id = message.get("tool_call_id")
            name = message.get("name")
            additional = message.get("additional_kwargs")
    else:
        role = getattr(message, "role", None) or getattr(message, "type", None)
        content = getattr(message, "content", None)
        if content is None:
            content = getattr(message, "text", None)
        tool_call_id = getattr(message, "tool_call_id", None)
        name = getattr(message, "name", None)
        additional = getattr(message, "additional_kwargs", None)

    if isinstance(additional, Mapping):
        if tool_call_id is None and "tool_call_id" in additional:
            tool_call_id = additional.get("tool_call_id")
        if name is None and "name" in additional:
            name = additional.get("name")

    normalized_role = normalize_role(role)
    tool_call_id_str = _coerce_str(tool_call_id)
    name_str = _coerce_str(name)
    return normalized_role, content, tool_call_id_str, name_str


def _coerce_str(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    try:
        return str(value)
    except Exception:
        return None


__all__ = [
    "extract_input_messages",
    "flatten_messages",
    "flatten_batched_messages",
    "normalize_role",
    "stringify_content",
]
