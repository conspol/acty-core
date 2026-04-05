"""Prometheus metrics sink for runtime stats."""

from __future__ import annotations

import math
from typing import Any, Mapping

from acty_core.events.sinks.base import EventSink
from acty_core.events.types import Event

try:  # Optional dependency.
    from prometheus_client import Gauge
except Exception:  # pragma: no cover - optional dependency
    Gauge = None


class PrometheusMetricsSink(EventSink):
    """Emit runtime stats as Prometheus gauges (optional dependency)."""

    def __init__(
        self,
        *,
        enabled: bool = True,
        registry: Any | None = None,
        namespace: str = "acty",
    ) -> None:
        self._enabled = bool(enabled) and Gauge is not None
        self._registry = registry
        self._namespace = namespace
        self._lane_pending = None
        self._lane_inflight = None
        self._lane_target = None
        self._lane_configs: dict[str, dict[str, Any]] = {}
        self._lane_default: dict[str, Any] | None = None
        self._pool_workers_total = 0
        self._known_lanes: set[str] = set()

        if not self._enabled:
            return

        self._lane_pending = Gauge(
            f"{namespace}_lane_pending",
            "Pending jobs per lane",
            ["lane"],
            registry=registry,
        )
        self._lane_inflight = Gauge(
            f"{namespace}_lane_inflight",
            "Inflight jobs per lane",
            ["lane"],
            registry=registry,
        )
        self._lane_target = Gauge(
            f"{namespace}_lane_target",
            "Soft target inflight per lane",
            ["lane"],
            registry=registry,
        )

    async def handle(self, event: Event) -> None:
        if not self._enabled:
            return

        if event.type == "run_started" and event.payload:
            self._capture_run_started(event.payload)
            return
        if event.type == "lane_configs_updated" and event.payload:
            self._capture_lane_configs(event.payload)
            return

        if event.type != "runtime_stats" or not event.payload:
            return

        pending_by_lane = _lane_counts(event.payload.get("pending_by_lane"))
        inflight_by_lane = _lane_counts(event.payload.get("inflight_by_lane"))
        current_lanes = set(pending_by_lane) | set(inflight_by_lane)
        if not current_lanes:
            if self._known_lanes:
                for lane in self._known_lanes:
                    self._lane_pending.labels(lane=lane).set(0)
                    self._lane_inflight.labels(lane=lane).set(0)
                    self._lane_target.labels(lane=lane).set(0)
                self._known_lanes = set()
            return

        targets = self._compute_lane_targets(pending_by_lane, inflight_by_lane)

        for lane, value in pending_by_lane.items():
            self._lane_pending.labels(lane=lane).set(value)
        for lane, value in inflight_by_lane.items():
            self._lane_inflight.labels(lane=lane).set(value)
        if targets is not None:
            for lane, value in targets.items():
                self._lane_target.labels(lane=lane).set(value)
            for lane in current_lanes - targets.keys():
                self._lane_target.labels(lane=lane).set(0)

        for lane in self._known_lanes - current_lanes:
            self._lane_pending.labels(lane=lane).set(0)
            self._lane_inflight.labels(lane=lane).set(0)
            self._lane_target.labels(lane=lane).set(0)

        self._known_lanes = current_lanes

    def _capture_run_started(self, payload: Mapping[str, Any]) -> None:
        pool_configs = payload.get("pool_configs")
        total_workers = 0
        if isinstance(pool_configs, list):
            for pool in pool_configs:
                if not isinstance(pool, Mapping):
                    continue
                workers = pool.get("workers")
                if isinstance(workers, int):
                    total_workers += workers
        self._pool_workers_total = total_workers

        self._capture_lane_configs(payload)

    def _capture_lane_configs(self, payload: Mapping[str, Any]) -> None:
        self._lane_configs = {}
        self._lane_default = None
        lane_configs = payload.get("lane_configs")
        if isinstance(lane_configs, list):
            for lane_config in lane_configs:
                if not isinstance(lane_config, Mapping):
                    continue
                lane_id = lane_config.get("lane")
                if not isinstance(lane_id, str) or not lane_id:
                    continue
                self._lane_configs[lane_id] = {
                    "weight": lane_config.get("weight", 1),
                    "max_inflight": lane_config.get("max_inflight"),
                }
        lane_default = payload.get("default_config")
        if lane_default is None:
            lane_default = payload.get("lane_default")
        if isinstance(lane_default, Mapping):
            self._lane_default = {
                "weight": lane_default.get("weight", 1),
                "max_inflight": lane_default.get("max_inflight"),
            }

    def _lane_config_for(self, lane: str) -> tuple[float, int | None]:
        config = self._lane_configs.get(lane)
        if config is None:
            config = self._lane_default or {"weight": 1, "max_inflight": None}
        weight = config.get("weight", 1)
        max_inflight = config.get("max_inflight")
        if (
            not isinstance(weight, (int, float))
            or isinstance(weight, bool)
            or not math.isfinite(weight)
            or weight <= 0
        ):
            weight = 1.0
        else:
            weight = float(weight)
        if isinstance(max_inflight, int) and max_inflight <= 0:
            max_inflight = None
        return weight, max_inflight

    def _compute_lane_targets(
        self,
        pending_by_lane: Mapping[str, int],
        inflight_by_lane: Mapping[str, int],
    ) -> dict[str, int] | None:
        active_lanes = {
            lane
            for lane, pending in pending_by_lane.items()
            if pending > 0 or inflight_by_lane.get(lane, 0) > 0
        }
        if not active_lanes:
            return {}
        if self._pool_workers_total <= 0:
            return None
        weight_sum = sum(self._lane_config_for(lane)[0] for lane in active_lanes)
        if weight_sum <= 0:
            return None
        base_targets: dict[str, int] = {}
        remainders: list[tuple[float, str]] = []
        total_base = 0
        for lane in active_lanes:
            weight, _ = self._lane_config_for(lane)
            share = weight / weight_sum * self._pool_workers_total
            base = math.floor(share)
            remainder = share - base
            base_targets[lane] = int(base)
            remainders.append((remainder, lane))
            total_base += base
        remaining = max(0, self._pool_workers_total - total_base)
        remainders.sort(key=lambda item: (-item[0], item[1]))
        extras: dict[str, int] = {lane: 0 for lane in active_lanes}
        for remainder, lane in remainders[:remaining]:
            extras[lane] += 1
        targets: dict[str, int] = {}
        for lane in active_lanes:
            pending = pending_by_lane.get(lane, 0)
            _, max_inflight = self._lane_config_for(lane)
            target = base_targets[lane] + extras.get(lane, 0)
            if pending > 0:
                target = max(1, target)
            else:
                target = 0
            if isinstance(max_inflight, int):
                target = min(target, max_inflight)
            targets[lane] = target
        return targets


def _lane_counts(value: Any) -> dict[str, int]:
    if not isinstance(value, Mapping):
        return {}
    out: dict[str, int] = {}
    for lane, count in value.items():
        if lane is None:
            continue
        if not isinstance(count, int):
            continue
        out[str(lane)] = count
    return out
