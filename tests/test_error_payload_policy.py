from acty_core.events.payloads import ErrorPayloadPolicy, build_error_info


def test_error_payload_policy_default_hash_only() -> None:
    info = build_error_info(RuntimeError("boom"), message="boom", raw_error="traceback: secret")

    assert info.get("message") == "boom"
    assert info.get("type") == "RuntimeError"
    assert info.get("raw_error_hash") is not None
    assert info.get("raw_error_truncated") is None
    assert info.get("raw_error_included") is None


def test_error_payload_policy_opt_in_redacts_raw_error() -> None:
    policy = ErrorPayloadPolicy(include_raw_error=True, raw_error_max_chars=200)
    raw_error = "Traceback: Bearer sk-abcdef1234567890 token=secretvalue"

    info = build_error_info(RuntimeError("boom"), raw_error=raw_error, policy=policy)

    assert info.get("raw_error_hash") is not None
    assert info.get("raw_error_included") is True
    raw_truncated = info.get("raw_error_truncated")
    assert raw_truncated is not None
    assert "sk-abcdef1234567890" not in raw_truncated
    assert "secretvalue" not in raw_truncated
    assert "[redacted]" in raw_truncated


def test_error_payload_policy_can_disable_hash() -> None:
    policy = ErrorPayloadPolicy(include_raw_error=True, raw_error_max_chars=100, hash_raw_error=False)

    info = build_error_info(RuntimeError("boom"), message="boom", raw_error="traceback", policy=policy)

    assert info.get("raw_error_hash") is None
    assert info.get("raw_error_included") is True
    assert info.get("raw_error_truncated") == "traceback"
