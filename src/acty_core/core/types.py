"""Core job and result types (payload-agnostic)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, NewType

from acty_core.cache.handle import CacheHandle

JobId = NewType("JobId", str)
GroupId = NewType("GroupId", str)
FollowerId = NewType("FollowerId", str)
PoolName = NewType("PoolName", str)


@dataclass(frozen=True)
class Job:
    """Unit of work for the scheduler.

    Notes:
        - `kind` is free-form and used only for scheduling/pool preference and UI labeling.
        - `payload` is opaque to acty-core; executors interpret it.
        - `cache_handle` (when present) carries cache/session metadata for the group.
        - `context` is an optional, read-only job context (group + cache metadata).
        - `exec_context` carries optional execution context for propagation.
    """

    id: JobId
    kind: str
    payload: Mapping[str, Any] = field(default_factory=dict)
    group_id: GroupId | None = None
    follower_id: FollowerId | None = None
    attempt: int | None = None
    original_job_id: JobId | None = None
    priority: int = 0
    cache_handle: CacheHandle | None = None
    context: Mapping[str, Any] | None = None
    exec_context: Any | None = None
    result_handler_attempt: int | None = None


@dataclass(frozen=True)
class JobResult:
    """Execution result for a Job (payload-agnostic)."""

    job_id: JobId
    kind: str
    ok: bool
    output: Mapping[str, Any] | None = None
    error: str | None = None
    group_id: GroupId | None = None
    follower_id: FollowerId | None = None
    meta: Mapping[str, Any] | None = None
