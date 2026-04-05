import json
import logging
from contextlib import contextmanager
from typing import get_type_hints

import structlog

from acty_core.logging import configure_logging


@contextmanager
def _preserve_root_logging():
    root = logging.getLogger()
    handlers = list(root.handlers)
    level = root.level
    propagate = root.propagate
    try:
        yield
    finally:
        root.handlers = handlers
        root.setLevel(level)
        root.propagate = propagate


def _last_json_line(capsys):
    captured = capsys.readouterr()
    lines = [line for line in captured.err.splitlines() if line.strip()]
    assert lines, "no log output captured on stderr"
    return json.loads(lines[-1])


def test_structlog_json_is_serializable(capsys):
    with _preserve_root_logging():
        configure_logging(handler="json", level="INFO")
        logger = structlog.get_logger("acty_core.test")
        logger.info("hello", foo="bar")

    payload = _last_json_line(capsys)
    assert payload["event"] == "hello"
    assert payload["foo"] == "bar"
    assert payload["level"] == "info"
    assert payload["logger"] == "acty_core.test"


def test_stdlib_json_exception_is_serializable(capsys):
    with _preserve_root_logging():
        configure_logging(handler="json", level="INFO")
        logger = logging.getLogger("stdlib.test")
        try:
            1 / 0
        except ZeroDivisionError:
            logger.exception("boom")

    payload = _last_json_line(capsys)
    assert payload["event"] == "boom"
    assert "exception" in payload
    assert "ZeroDivisionError" in payload["exception"]


def test_configure_logging_preserves_root_handlers_by_default():
    with _preserve_root_logging():
        root = logging.getLogger()
        sentinel = logging.NullHandler()
        root.handlers = [sentinel]

        configure_logging(handler="json", level="INFO")

        assert sentinel in root.handlers


def test_configure_logging_return_type_annotation():
    hints = get_type_hints(configure_logging)
    assert hints["return"] is structlog.stdlib.BoundLogger
