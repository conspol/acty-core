"""Logging helpers for acty-core (structlog-based)."""

from __future__ import annotations

import logging
import sys
from typing import Iterable, Literal

import structlog

HandlerKind = Literal["rich", "json", "plain"]

_DEFAULT_LOGGER_NAME = "acty_core"

_LEVELS = {
    "CRITICAL": logging.CRITICAL,
    "FATAL": logging.FATAL,
    "ERROR": logging.ERROR,
    "WARN": logging.WARNING,
    "WARNING": logging.WARNING,
    "INFO": logging.INFO,
    "DEBUG": logging.DEBUG,
    "NOTSET": logging.NOTSET,
}

logger = structlog.get_logger(__name__)


def configure_logging(
    *,
    level: int | str = "INFO",
    handler: HandlerKind = "rich",
    logger_name: str = _DEFAULT_LOGGER_NAME,
    reset_root: bool = False,
    show_locals: bool = True,
    rich_tracebacks: bool = True,
    install_traceback: bool = True,
    traceback_suppress: Iterable[object] | None = None,
) -> structlog.stdlib.BoundLogger:
    """Configure structlog + stdlib logging with optional Rich tracebacks."""
    level_value = _normalize_level(level)
    renderer = _build_renderer(handler=handler, show_locals=show_locals, rich_tracebacks=rich_tracebacks)
    timestamper = structlog.processors.TimeStamper(fmt="iso", utc=True)

    structlog.configure(
        processors=_build_processors(handler=handler, timestamper=timestamper),
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            renderer,
        ],
        foreign_pre_chain=_build_foreign_pre_chain(timestamper=timestamper, handler=handler),
    )
    stream_handler = logging.StreamHandler(stream=sys.stderr)
    stream_handler.setFormatter(formatter)
    stream_handler._acty_core_handler = True  # type: ignore[attr-defined]

    root_logger = logging.getLogger()
    if reset_root:
        root_logger.handlers.clear()
    else:
        root_logger.handlers = [
            existing
            for existing in root_logger.handlers
            if not getattr(existing, "_acty_core_handler", False)
        ]
    root_logger.addHandler(stream_handler)
    root_logger.setLevel(level_value)

    if handler == "rich" and install_traceback:
        _install_rich_traceback(show_locals=show_locals, suppress=traceback_suppress)

    return structlog.get_logger(logger_name)


def _normalize_level(level: int | str) -> int:
    if isinstance(level, int):
        return level
    name = level.upper()
    if name not in _LEVELS:
        raise ValueError(f"Unknown log level: {level}")
    return _LEVELS[name]


def _build_processors(
    *,
    handler: HandlerKind,
    timestamper: structlog.processors.TimeStamper,
) -> list[structlog.typing.Processor]:
    kind = handler.lower()
    processors: list[structlog.typing.Processor] = [
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        timestamper,
        structlog.processors.StackInfoRenderer(),
    ]
    if kind == "json":
        processors.append(structlog.processors.format_exc_info)
    processors.append(structlog.stdlib.ProcessorFormatter.wrap_for_formatter)
    return processors


def _build_foreign_pre_chain(
    *,
    timestamper: structlog.processors.TimeStamper,
    handler: HandlerKind,
) -> list[structlog.typing.Processor]:
    processors: list[structlog.typing.Processor] = [
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        timestamper,
    ]
    if handler.lower() == "json":
        processors.append(structlog.processors.format_exc_info)
    return processors


def _build_renderer(
    *,
    handler: HandlerKind,
    show_locals: bool,
    rich_tracebacks: bool,
) -> structlog.typing.Processor:
    kind = handler.lower()
    if kind == "json":
        return structlog.processors.JSONRenderer(sort_keys=True)
    if kind == "plain":
        return structlog.dev.ConsoleRenderer(
            colors=False,
            exception_formatter=structlog.dev.plain_traceback,
        )
    if kind != "rich":
        raise ValueError(f"Unknown handler type: {handler}")
    return structlog.dev.ConsoleRenderer(
        colors=True,
        exception_formatter=_resolve_rich_exception_formatter(
            show_locals=show_locals,
            rich_tracebacks=rich_tracebacks,
        ),
    )


def _resolve_rich_exception_formatter(
    *,
    show_locals: bool,
    rich_tracebacks: bool,
) -> structlog.typing.ExceptionFormatter:
    if not rich_tracebacks:
        return structlog.dev.plain_traceback
    try:
        from structlog.dev import RichTracebackFormatter
    except ImportError:
        logger.debug(
            "RichTracebackFormatter not available; falling back.",
            show_locals=show_locals,
            rich_tracebacks=rich_tracebacks,
        )
        try:
            from structlog.dev import rich_traceback

            return rich_traceback
        except Exception:
            logger.debug(
                "Rich traceback fallback failed; using plain traceback.",
                show_locals=show_locals,
                exc_info=True,
            )
            return structlog.dev.plain_traceback
    return RichTracebackFormatter(show_locals=show_locals)


def _install_rich_traceback(
    *,
    show_locals: bool,
    suppress: Iterable[object] | None,
) -> None:
    try:
        from rich.traceback import install as rich_install
    except ImportError:
        logger.debug(
            "rich.traceback is not installed; skipping traceback install.",
            show_locals=show_locals,
        )
        return
    rich_install(show_locals=show_locals, suppress=tuple(suppress or ()))
