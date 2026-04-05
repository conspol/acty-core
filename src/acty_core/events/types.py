"""Event envelope types (group-only)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping


@dataclass(frozen=True)
class Event:
    """Stable event envelope (group-only)."""

    schema_version: int
    run_id: str
    seq: int
    ts: float
    type: str
    payload: Mapping[str, Any] | None = None
    job_id: str | None = None
    group_id: str | None = None
    follower_id: str | None = None
    pool: str | None = None
    kind: str | None = None


def event_dict(event: Event) -> dict[str, Any]:
    """Convert Event into a JSON-serializable dict."""
    return {
        "schema_version": event.schema_version,
        "run_id": event.run_id,
        "seq": event.seq,
        "ts": event.ts,
        "type": event.type,
        "payload": event.payload,
        "job_id": event.job_id,
        "group_id": event.group_id,
        "follower_id": event.follower_id,
        "pool": event.pool,
        "kind": event.kind,
    }
