"""Failure policies and retry callbacks (payload-agnostic)."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Mapping, Protocol


class PrimerFailurePolicy(Enum):
    SKIP_FOLLOWERS = "skip_followers"
    RUN_FOLLOWERS_WITHOUT_PRIMER = "run_followers_without_primer"
    FAIL_GROUP = "fail_group"
    RETRY = "retry"


class FollowerFailurePolicy(Enum):
    SKIP_FOLLOWER = "skip_follower"
    FAIL_GROUP = "fail_group"
    RETRY = "retry"
    COUNT_AS_DONE_WITH_ERROR = "count_as_done_with_error"


@dataclass(frozen=True)
class PrimerRetryDecision:
    payload: Mapping[str, Any]
    delay_s: float


@dataclass(frozen=True)
class FollowerRetryDecision:
    payload: Mapping[str, Any]
    delay_s: float


class PrimerRetryCallback(Protocol):
    async def __call__(
        self,
        group_id: str,
        attempt: int,
        error: Exception,
        payload: Mapping[str, Any] | None,
        meta: Mapping[str, Any] | None,
    ) -> PrimerRetryDecision | None: ...


class FollowerRetryCallback(Protocol):
    async def __call__(
        self,
        group_id: str,
        attempt: int,
        error: Exception,
        payload: Mapping[str, Any] | None,
        meta: Mapping[str, Any] | None,
        follower_id: str | None = None,
    ) -> FollowerRetryDecision | None: ...
