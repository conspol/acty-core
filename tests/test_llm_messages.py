import json

from acty_core.telemetry.llm_messages import extract_input_messages, flatten_messages, stringify_content


class DummyMessage:
    def __init__(self, *, type: str, content: str, tool_call_id: str | None = None, name: str | None = None):
        self.type = type
        self.content = content
        self.tool_call_id = tool_call_id
        self.name = name
        self.additional_kwargs = {"tool_call_id": tool_call_id, "name": name}


class DummyPromptValue:
    def __init__(self, messages):
        self._messages = messages

    def to_messages(self):
        return list(self._messages)


def test_flatten_messages_truncates_content_and_count() -> None:
    messages = [
        {"role": "user", "content": "abcdefghij"},
        {"role": "assistant", "content": "ok"},
    ]
    attrs = flatten_messages(messages, max_messages=1, max_message_chars=5)

    assert attrs["llm.input_messages.0.message.role"] == "user"
    assert attrs["llm.input_messages.0.message.content"] == "abcde"
    assert "llm.input_messages.1.message.role" not in attrs
    assert attrs["acty.message_truncated"] is True
    assert attrs["acty.message_count_total"] == 2
    assert attrs["acty.message_count_emitted"] == 1


def test_flatten_messages_handles_serialized_and_object_messages() -> None:
    messages = [
        {"type": "human", "data": {"content": "hi"}},
        DummyMessage(type="tool", content="payload", tool_call_id="tool-1", name="tool_name"),
    ]
    attrs = flatten_messages(messages, max_messages=5, max_message_chars=100)

    assert attrs["llm.input_messages.0.message.role"] == "user"
    assert attrs["llm.input_messages.0.message.content"] == "hi"
    assert attrs["llm.input_messages.1.message.role"] == "tool"
    assert attrs["llm.input_messages.1.message.content"] == "payload"
    assert attrs["llm.input_messages.1.message.tool_call_id"] == "tool-1"
    assert attrs["llm.input_messages.1.message.name"] == "tool_name"


def test_extract_input_messages_selects_first_batch_by_default() -> None:
    payload = {
        "messages": [
            [{"role": "user", "content": "first"}],
            [{"role": "user", "content": "second"}],
        ]
    }

    messages, batch_selected = extract_input_messages(
        payload,
        None,
        emit_batched_messages=False,
    )

    assert batch_selected == 0
    assert messages == [{"role": "user", "content": "first"}]


def test_extract_input_messages_emits_batched_messages_when_enabled() -> None:
    payload = {
        "messages": [
            [{"role": "user", "content": "first"}],
            [{"role": "assistant", "content": "second"}],
        ]
    }

    messages, batch_selected = extract_input_messages(
        payload,
        None,
        emit_batched_messages=True,
    )

    assert batch_selected is None
    assert messages == [
        [{"role": "user", "content": "first"}],
        [{"role": "assistant", "content": "second"}],
    ]


def test_extract_input_messages_from_prompt_value() -> None:
    prompt_value = DummyPromptValue([{"role": "user", "content": "hi"}])

    messages, batch_selected = extract_input_messages(
        {},
        prompt_value,
        emit_batched_messages=False,
    )

    assert batch_selected is None
    assert messages == [{"role": "user", "content": "hi"}]


def test_stringify_content_escapes_non_ascii() -> None:
    payload = {"text": "\u041f\u0440\u0438\u0432\u0435\u0442", "emoji": "\u2705"}

    assert stringify_content(payload) == json.dumps(payload, default=str, ensure_ascii=True)
