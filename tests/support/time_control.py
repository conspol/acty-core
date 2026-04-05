from __future__ import annotations

import time

import pytest


class FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self._now = float(start)

    def time(self) -> float:
        return self._now

    def monotonic(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += float(seconds)


@pytest.fixture
def fake_clock(monkeypatch) -> FakeClock:
    clock = FakeClock()
    monkeypatch.setattr(time, "time", clock.time)
    monkeypatch.setattr(time, "monotonic", clock.monotonic)
    return clock


@pytest.fixture
def fake_clock_factory(monkeypatch):
    def _factory(*, start: float = 0.0) -> FakeClock:
        clock = FakeClock(start=start)
        monkeypatch.setattr(time, "time", clock.time)
        monkeypatch.setattr(time, "monotonic", clock.monotonic)
        return clock

    return _factory
