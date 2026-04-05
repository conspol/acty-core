"""Follower dispatch policy."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class FollowerDispatchPolicy:
    mode: Literal["serial", "target", "eager"] = "serial"
    target_total: int | None = None
    max_per_group: int | None = None
    min_per_group: int = 0

    def __post_init__(self) -> None:
        if self.mode not in ("serial", "target", "eager"):
            raise ValueError("mode must be 'serial', 'target', or 'eager'")
        if self.max_per_group is not None and self.max_per_group <= 0:
            raise ValueError("max_per_group must be > 0 or None")
        if self.min_per_group < 0:
            raise ValueError("min_per_group must be >= 0")

        if self.mode == "serial":
            if self.target_total is not None:
                raise ValueError("serial mode requires target_total=None")
            if self.min_per_group != 0:
                raise ValueError("serial mode requires min_per_group=0")
            if self.max_per_group is not None:
                raise ValueError("serial mode requires max_per_group=None")
            return

        if self.mode == "eager":
            if self.target_total is not None:
                raise ValueError("eager mode requires target_total=None")
            if self.min_per_group != 0:
                raise ValueError("eager mode requires min_per_group=0")
            if self.max_per_group is not None:
                raise ValueError("eager mode requires max_per_group=None")
            return

        if self.target_total is not None and self.target_total <= 0:
            raise ValueError("target_total must be > 0")
        if self.target_total is None and self.min_per_group <= 0:
            raise ValueError("target mode requires target_total or min_per_group > 0")

    @classmethod
    def serial(cls) -> "FollowerDispatchPolicy":
        return cls(mode="serial")

    @classmethod
    def target(
        cls,
        target_total: int,
        *,
        min_per_group: int = 0,
        max_per_group: int | None = None,
    ) -> "FollowerDispatchPolicy":
        return cls(
            mode="target",
            target_total=target_total,
            min_per_group=min_per_group,
            max_per_group=max_per_group,
        )

    @classmethod
    def target_min(
        cls,
        min_per_group: int,
        *,
        max_per_group: int | None = None,
    ) -> "FollowerDispatchPolicy":
        return cls(
            mode="target",
            min_per_group=min_per_group,
            max_per_group=max_per_group,
        )

    @classmethod
    def eager(cls) -> "FollowerDispatchPolicy":
        return cls(mode="eager")
