"""Group lifecycle models (primer/follower)."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Deque, Mapping, Sequence

from acty_core.cache.handle import CacheHandle
from acty_core.core.types import FollowerId, JobId


class GroupState(Enum):
    PRIMER_READY = "primer_ready"
    PRIMER_INFLIGHT = "primer_inflight"
    WARM_DELAY = "warm_delay"
    FOLLOWERS_READY = "followers_ready"
    DONE = "done"


class GroupTaskKind(Enum):
    PRIMER = "primer"
    FOLLOWER = "follower"


class GroupDependencyPolicy(Enum):
    ON_DONE = "on_done"
    REQUIRE_SUCCESS = "require_success"


class FollowersStartMode(Enum):
    AFTER_WARMUP = "after_warmup"
    AFTER_PRIMER = "after_primer"


@dataclass(frozen=True)
class GroupDependency:
    group_id: str
    policy: GroupDependencyPolicy = GroupDependencyPolicy.ON_DONE
    timeout_s: float | None = None

    def __post_init__(self) -> None:
        if self.timeout_s is not None and self.timeout_s < 0:
            raise ValueError("timeout_s must be >= 0")


NormalizedDependency = tuple[str, GroupDependencyPolicy, float | None]


def normalize_dependencies(
    depends_on: Sequence[GroupDependency] | None,
    *,
    timeout_s: float | None = None,
) -> tuple[NormalizedDependency, ...]:
    if not depends_on:
        return ()
    seen: dict[str, tuple[GroupDependencyPolicy, float | None]] = {}
    for dep in depends_on:
        if not isinstance(dep, GroupDependency):
            raise ValueError("depends_on must contain GroupDependency entries")
        policy = dep.policy
        dep_timeout = dep.timeout_s if dep.timeout_s is not None else timeout_s
        if dep_timeout is not None and dep_timeout < 0:
            raise ValueError("timeout_s must be >= 0")
        if dep.group_id in seen:
            prior_policy, prior_timeout = seen[dep.group_id]
            if prior_policy is not policy:
                raise ValueError(f"conflicting dependency policies for {dep.group_id}")
            if prior_timeout != dep_timeout:
                raise ValueError(f"conflicting dependency timeouts for {dep.group_id}")
            continue
        seen[dep.group_id] = (policy, dep_timeout)
    normalized = [
        (group_id, policy, dep_timeout) for group_id, (policy, dep_timeout) in seen.items()
    ]
    normalized.sort(key=lambda item: item[0])
    return tuple(normalized)


@dataclass(frozen=True)
class GroupSpec:
    group_id: str
    followers_total: int | None
    warm_delay_s: float = 0.0
    max_followers_inflight: int | None = None
    followers_start_mode: FollowersStartMode = FollowersStartMode.AFTER_WARMUP
    payload: Mapping[str, Any] = field(default_factory=dict)
    group_context: Mapping[str, Any] | None = None
    exec_context: Any | None = None
    cache_group_id: str | None = None
    primer_content: Any | Callable[[], Any] | None = None
    cache_context: Mapping[str, Any] | None = None
    defer_primer: bool = False
    run_primer_on_cache_hit: bool = True
    depends_on: Sequence[GroupDependency] | None = None

    def __post_init__(self) -> None:
        if self.followers_total is not None and self.followers_total < 0:
            raise ValueError("followers_total must be >= 0 or None")
        if self.warm_delay_s < 0:
            raise ValueError("warm_delay_s must be >= 0")
        if self.max_followers_inflight is not None and self.max_followers_inflight <= 0:
            raise ValueError("max_followers_inflight must be > 0 or None")
        if not isinstance(self.followers_start_mode, FollowersStartMode):
            raise ValueError("followers_start_mode must be a FollowersStartMode value")
        if self.defer_primer and self.followers_total is not None:
            raise ValueError("defer_primer is only supported for open groups")


@dataclass(frozen=True)
class PendingFollower:
    job_id: JobId
    payload: Mapping[str, Any]
    follower_id: FollowerId | None = None
    attempt: int | None = None
    original_job_id: JobId | None = None
    exec_context: Any | None = None


@dataclass
class GroupLifecycleState:
    spec: GroupSpec
    state: GroupState = GroupState.PRIMER_READY
    followers_done: int = 0
    followers_enqueued: int = 0
    followers_failed: int = 0
    followers_succeeded: int = 0
    pending_followers: Deque[PendingFollower] = field(default_factory=deque)
    closed: bool = False
    cache_handle: CacheHandle | None = None
    cache_hit: bool | None = None
    cache_created: bool | None = None
    job_ids: set[JobId] = field(default_factory=set)
    primer_enqueued: bool = False
    primer_ok: bool | None = None
    primer_done: bool = False
    warm_delay_started: bool = False
    warm_delay_done: bool = False
