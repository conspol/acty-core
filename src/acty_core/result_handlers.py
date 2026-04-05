"""Job result handler types and actions (payload-agnostic)."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Literal, Mapping, Protocol

from acty_core.core.types import GroupId, Job, JobId, JobResult


class ResultHandlerErrorPolicy(Enum):
    FAIL = "fail"
    PASS_THROUGH = "pass_through"


@dataclass(frozen=True)
class ResultHandlerTelemetryConfig:
    enabled: bool = True
    max_snippet_chars: int = 1000
    emit_job_span: bool = True

    def __post_init__(self) -> None:
        if self.max_snippet_chars < 0:
            raise ValueError("max_snippet_chars must be >= 0")


class ResultHandlerRetryError(Exception):
    """Raised when a result handler retry policy is exhausted."""

    def __init__(self, attempts: int, cause: BaseException | None = None) -> None:
        self.attempts = attempts
        self.cause = cause
        message = f"result handler retry exhausted after {attempts} attempt"
        if attempts != 1:
            message = f"{message}s"
        if cause is not None:
            message = f"{message}: {cause}"
        super().__init__(message)


@dataclass(frozen=True)
class JobResultHandlerContext:
    run_id: str | None
    job_id: JobId
    group_id: GroupId | None
    kind: str
    original_job_id: JobId
    result_handler_attempt: int
    meta: Mapping[str, Any] | None
    job: Job


@dataclass(frozen=True)
class AcceptResult:
    pass


@dataclass(frozen=True)
class ReplaceResult:
    result: JobResult
    reason: str | None = None


@dataclass(frozen=True)
class ResubmitJob:
    payload: Mapping[str, Any]
    delay_s: float = 0.0
    reason: str | None = None
    context_policy: Literal[
        "inherit",
        "drop_cache",
        "drop_group",
        "drop_all",
        "override",
    ] | None = None
    context_override: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class FailResult:
    error: str
    reason: str | None = None


JobResultAction = AcceptResult | ReplaceResult | ResubmitJob | FailResult


class JobResultHandler(Protocol):
    async def __call__(
        self,
        result: JobResult,
        context: JobResultHandlerContext,
    ) -> JobResultAction | None: ...


__all__ = [
    "AcceptResult",
    "FailResult",
    "JobResultAction",
    "JobResultHandler",
    "JobResultHandlerContext",
    "ReplaceResult",
    "ResubmitJob",
    "ResultHandlerErrorPolicy",
    "ResultHandlerRetryError",
    "ResultHandlerTelemetryConfig",
]
