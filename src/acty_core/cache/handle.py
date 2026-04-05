"""Cache handle model (provider lifecycle only)."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Mapping


class CacheMode(Enum):
    """How the provider exposes cache state."""

    IMPLICIT_PREFIX = "implicit_prefix"
    EXPLICIT = "explicit"


@dataclass(frozen=True)
class CacheHandle:
    """Stable cache identity.

    `handle_ttl_s` is a local TTL for this handle, not a provider guarantee.
    """

    group_id: str
    provider: str
    mode: CacheMode
    fingerprint: str
    provider_ref: str | None
    created_at: float
    handle_ttl_s: float | None = None
    meta: Mapping[str, Any] | None = None
