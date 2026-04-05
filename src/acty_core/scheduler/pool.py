"""Worker pool configuration."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence


@dataclass(frozen=True)
class PoolConfig:
    name: str
    preferred_kinds: Sequence[str]
    workers: int
