import acty_core.telemetry as telemetry_module
from acty_core.telemetry import TelemetryPrivacyConfig
from structlog.testing import capture_logs


class DummyTraceConfig:
    def __init__(
        self,
        *,
        hide_inputs: bool = False,
        hide_input_messages: bool = False,
        hide_input_text: bool = False,
        hide_outputs: bool = False,
        hide_output_messages: bool = False,
        hide_output_text: bool = False,
    ) -> None:
        self.hide_inputs = hide_inputs
        self.hide_input_messages = hide_input_messages
        self.hide_input_text = hide_input_text
        self.hide_outputs = hide_outputs
        self.hide_output_messages = hide_output_messages
        self.hide_output_text = hide_output_text


def test_override_beats_trace_config(monkeypatch) -> None:
    monkeypatch.setattr(
        telemetry_module,
        "_load_trace_config",
        lambda: DummyTraceConfig(
            hide_inputs=True,
            hide_input_messages=True,
            hide_input_text=True,
            hide_outputs=True,
            hide_output_messages=True,
            hide_output_text=True,
        ),
    )
    policy = TelemetryPrivacyConfig(emit_input_messages=True, emit_output_snippets=True)

    assert policy.should_emit_input_messages() is True
    assert policy.should_emit_output_snippets() is True


def test_emit_inputs_false_suppresses_messages(monkeypatch) -> None:
    monkeypatch.setattr(telemetry_module, "_load_trace_config", lambda: DummyTraceConfig())
    policy = TelemetryPrivacyConfig(emit_inputs=False, emit_input_messages=True)

    assert policy.should_emit_input_messages() is False


def test_trace_config_controls_defaults(monkeypatch) -> None:
    monkeypatch.setattr(
        telemetry_module,
        "_load_trace_config",
        lambda: DummyTraceConfig(hide_input_messages=True),
    )
    policy = TelemetryPrivacyConfig()

    assert policy.should_emit_input_messages() is False


def test_emit_inputs_true_overrides_trace_config(monkeypatch) -> None:
    monkeypatch.setattr(
        telemetry_module,
        "_load_trace_config",
        lambda: DummyTraceConfig(hide_inputs=True, hide_input_messages=True, hide_input_text=True),
    )
    policy = TelemetryPrivacyConfig(emit_inputs=True)

    assert policy.should_emit_input_messages() is True


def test_default_emits_when_trace_config_missing(monkeypatch) -> None:
    monkeypatch.setattr(telemetry_module, "_load_trace_config", lambda: None)
    policy = TelemetryPrivacyConfig()

    assert policy.should_emit_input_messages() is True
    assert policy.should_emit_output_snippets() is True


def test_override_logging_emitted_when_overrides_set() -> None:
    with capture_logs() as logs:
        TelemetryPrivacyConfig(emit_inputs=False, emit_output_snippets=True)
    override_logs = [entry for entry in logs if entry.get("event") == "telemetry_privacy_override"]
    assert len(override_logs) == 1
    assert override_logs[0].get("emit_inputs") is False
    assert override_logs[0].get("emit_output_snippets") is True


def test_override_logging_not_emitted_for_defaults() -> None:
    with capture_logs() as logs:
        TelemetryPrivacyConfig()
    assert not any(entry.get("event") == "telemetry_privacy_override" for entry in logs)
