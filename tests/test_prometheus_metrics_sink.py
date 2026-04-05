import os

import pytest

from acty_core.events.sinks.prometheus import PrometheusMetricsSink
from acty_core.events.types import Event

# Optional dependency: set ACTY_ENABLE_PROMETHEUS_TESTS=1 and install
# prometheus_client to run these metrics assertions locally/CI.

def _make_event(seq: int, type: str, ts: float, **kwargs) -> Event:
    return Event(
        schema_version=1,
        run_id="run",
        seq=seq,
        ts=ts,
        type=type,
        **kwargs,
    )


def _sample_value(gauge, labels: dict[str, str]) -> float | None:
    for metric in gauge.collect():
        for sample in metric.samples:
            if sample.labels == labels:
                return sample.value
    return None


@pytest.mark.asyncio
async def test_prometheus_lane_gauges_emit() -> None:
    if not os.getenv("ACTY_ENABLE_PROMETHEUS_TESTS"):
        pytest.skip("set ACTY_ENABLE_PROMETHEUS_TESTS=1 to run prometheus metrics tests")
    prom = pytest.importorskip("prometheus_client")
    registry = prom.CollectorRegistry()
    sink = PrometheusMetricsSink(registry=registry)
    if not sink._enabled:
        pytest.skip("prometheus_client not available")

    await sink.handle(
        _make_event(
            1,
            "run_started",
            0.0,
            payload={
                "pool_configs": [{"name": "p", "workers": 4}],
                "lane_configs": [
                    {"lane": "alpha", "weight": 1, "max_inflight": None},
                    {"lane": "beta", "weight": 1, "max_inflight": None},
                ],
                "lane_default": {"weight": 1, "max_inflight": None},
            },
        )
    )

    await sink.handle(
        _make_event(
            2,
            "runtime_stats",
            1.0,
            payload={
                "pending_by_lane": {"alpha": 2, "beta": 1},
                "inflight_by_lane": {"alpha": 1, "beta": 0},
            },
        )
    )

    assert _sample_value(sink._lane_pending, {"lane": "alpha"}) == 2
    assert _sample_value(sink._lane_inflight, {"lane": "alpha"}) == 1
    assert _sample_value(sink._lane_target, {"lane": "alpha"}) == 2

    await sink.handle(
        _make_event(
            2,
            "lane_configs_updated",
            1.5,
            payload={
                "lane_configs": [
                    {"lane": "alpha", "weight": 3, "max_inflight": None},
                    {"lane": "beta", "weight": 1, "max_inflight": None},
                ],
                "default_config": {"weight": 1, "max_inflight": None},
            },
        )
    )

    await sink.handle(
        _make_event(
            3,
            "runtime_stats",
            1.6,
            payload={
                "pending_by_lane": {"alpha": 2, "beta": 1},
                "inflight_by_lane": {"alpha": 1, "beta": 0},
            },
        )
    )

    assert _sample_value(sink._lane_target, {"lane": "alpha"}) == 3

    await sink.handle(
        _make_event(
            4,
            "runtime_stats",
            2.0,
            payload={
                "pending_by_lane": {"alpha": 0, "beta": 0},
                "inflight_by_lane": {"alpha": 0, "beta": 0},
            },
        )
    )

    assert _sample_value(sink._lane_pending, {"lane": "alpha"}) == 0
    assert _sample_value(sink._lane_inflight, {"lane": "alpha"}) == 0
    assert _sample_value(sink._lane_target, {"lane": "alpha"}) == 0
