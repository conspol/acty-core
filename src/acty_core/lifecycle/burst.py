"""Burst controller for dynamic follower target adjustment."""

from __future__ import annotations

from dataclasses import dataclass

from acty_core.events.bus import EventBus


@dataclass(frozen=True)
class BurstStatus:
    runnable: int
    low_watermark: int
    base_cap: int
    burst_allowance: int
    cap: int
    burst_mode: bool


class BurstController:
    """Compute dynamic target based on runnable backlog."""

    def __init__(
        self,
        *,
        streams: int,
        low_watermark_factor: int,
        burst_allowance: int,
        event_bus: EventBus | None = None,
    ) -> None:
        if streams <= 0:
            raise ValueError("streams must be > 0")
        if low_watermark_factor <= 0:
            raise ValueError("low_watermark_factor must be > 0")
        if burst_allowance < 0:
            raise ValueError("burst_allowance must be >= 0")
        self._streams = streams
        self._low_watermark_factor = low_watermark_factor
        self._burst_allowance = burst_allowance
        self._event_bus = event_bus
        self._burst_mode = False
        self._current_cap: int | None = None

    @property
    def streams(self) -> int:
        return self._streams

    @property
    def low_watermark_factor(self) -> int:
        return self._low_watermark_factor

    @property
    def burst_allowance(self) -> int:
        return self._burst_allowance

    @property
    def burst_mode(self) -> bool:
        return self._burst_mode

    @property
    def current_cap(self) -> int | None:
        return self._current_cap

    def low_watermark(self) -> int:
        return self._streams * self._low_watermark_factor

    async def update(self, *, runnable: int, base_cap: int) -> BurstStatus:
        if base_cap <= 0:
            raise ValueError("base_cap must be > 0")
        if runnable < 0:
            raise ValueError("runnable must be >= 0")

        low = self.low_watermark()
        want_burst = runnable < low
        cap = base_cap + (self._burst_allowance if want_burst else 0)

        if want_burst and not self._burst_mode:
            await self._emit(
                "burst_on",
                {
                    "runnable": runnable,
                    "low_watermark": low,
                    "base_cap": base_cap,
                    "burst_allowance": self._burst_allowance,
                    "cap": cap,
                },
            )
        if not want_burst and self._burst_mode:
            await self._emit(
                "burst_off",
                {
                    "runnable": runnable,
                    "low_watermark": low,
                    "base_cap": base_cap,
                    "burst_allowance": self._burst_allowance,
                    "cap": cap,
                },
            )

        if self._current_cap is None or cap != self._current_cap:
            await self._emit(
                "cap_changed",
                {
                    "runnable": runnable,
                    "low_watermark": low,
                    "base_cap": base_cap,
                    "burst_allowance": self._burst_allowance,
                    "cap": cap,
                },
            )

        self._burst_mode = want_burst
        self._current_cap = cap
        return BurstStatus(
            runnable=runnable,
            low_watermark=low,
            base_cap=base_cap,
            burst_allowance=self._burst_allowance,
            cap=cap,
            burst_mode=want_burst,
        )

    async def _emit(self, event_type: str, payload: dict) -> None:
        if self._event_bus is None:
            return
        await self._event_bus.emit(
            type=event_type,
            payload=payload,
        )
