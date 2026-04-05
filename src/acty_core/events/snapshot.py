"""Snapshot model for UI or monitoring backends (group-only)."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class PoolStats:
    """Statistics for a single worker pool."""

    name: str
    total_workers: int = 0
    idle_workers: int = 0
    working_workers: int = 0
    stealing_workers: int = 0
    preferred_kinds: list[str] = field(default_factory=list)


@dataclass
class Snapshot:
    queued: int
    started: int
    finished: int
    failed: int
    rejected: int
    requeued: int
    inflight: int
    resubmitted: int = 0
    cancelled: int = 0
    ignored: int = 0
    runnable_by_kind: dict[str, int] = field(default_factory=dict)
    queue_depth: int = 0
    inflight_workers: int = 0
    inflight_by_kind: dict[str, int] = field(default_factory=dict)
    pending_by_lane: dict[str, int] = field(default_factory=dict)
    inflight_by_lane: dict[str, int] = field(default_factory=dict)
    lane_targets: dict[str, int] | None = None
    calls_rate: float = 0.0
    avg_precached: float = 0.0
    dropped_events: int = 0
    pool_stats: dict[str, PoolStats] = field(default_factory=dict)

    # Group lifecycle state counts (group-only)
    groups_primer_ready: int = 0
    groups_primer_inflight: int = 0
    groups_warm_delay: int = 0
    groups_followers_ready: int = 0
    groups_pending: int = 0
    groups_done: int = 0
    groups_failed: int = 0
    groups_blocked: int = 0
    blocked_by_dependency: dict[str, int] = field(default_factory=dict)

    # Per-group follower tracking: group_id -> {enqueued, inflight, done}
    followers_by_group: dict[str, dict[str, int]] = field(default_factory=dict)
