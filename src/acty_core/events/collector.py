"""Runtime stats collection for rates, counts, and queue depths (group-only)."""

from __future__ import annotations

import math
import time
from collections import OrderedDict, deque
from dataclasses import dataclass
from typing import Any, Callable, Deque, Mapping

from acty_core.events.sinks.base import EventSink
from acty_core.events.snapshot import PoolStats, Snapshot
from acty_core.events.types import Event


@dataclass(frozen=True)
class RuntimeStatsConfig:
    window_s: float = 60.0
    call_event_types: set[str] = frozenset({"job_succeeded", "job_failed"})
    call_kinds: set[str] | None = None
    precached_key: str = "precached_prompt_tokens"
    precached_event_types: set[str] = frozenset({"job_succeeded"})
    follower_kinds: set[str] = frozenset({"follower"})
    dependency_stats: bool = False


class RollingCounter:
    def __init__(self, window_s: float) -> None:
        if window_s <= 0:
            raise ValueError("window_s must be > 0")
        self._window_s = window_s
        self._times: Deque[float] = deque()

    def tick(self, ts: float) -> None:
        self._times.append(ts)
        self._trim(ts)

    def rate(self, now: float) -> float:
        self._trim(now)
        return len(self._times) / self._window_s

    def _trim(self, now: float) -> None:
        cutoff = now - self._window_s
        while self._times and self._times[0] < cutoff:
            self._times.popleft()


class RollingAverage:
    def __init__(self, window_s: float) -> None:
        if window_s <= 0:
            raise ValueError("window_s must be > 0")
        self._window_s = window_s
        self._values: Deque[tuple[float, float]] = deque()
        self._sum = 0.0

    def add(self, ts: float, value: float) -> None:
        self._values.append((ts, value))
        self._sum += value
        self._trim(ts)

    def average(self, now: float) -> float:
        self._trim(now)
        if not self._values:
            return 0.0
        return self._sum / len(self._values)

    def _trim(self, now: float) -> None:
        cutoff = now - self._window_s
        while self._values and self._values[0][0] < cutoff:
            _, value = self._values.popleft()
            self._sum -= value


class RuntimeStatsCollector(EventSink):
    """Collect rolling runtime stats from scheduler events (group-only)."""

    def __init__(
        self,
        *,
        config: RuntimeStatsConfig | None = None,
        time_provider: Callable[[], float] = time.time,
        dropped_events_provider: Callable[[], int] | None = None,
    ) -> None:
        self._config = config or RuntimeStatsConfig()
        self._time_provider = time_provider
        self._calls = RollingCounter(self._config.window_s)
        self._precached = RollingAverage(self._config.window_s)
        self._dropped_events_provider = dropped_events_provider

        self._runnable_by_kind: dict[str, int] = {}
        self._queued = 0
        self._started = 0
        self._finished = 0
        self._failed = 0
        self._cancelled = 0
        self._ignored = 0
        self._rejected = 0
        self._requeued = 0
        self._resubmitted = 0
        self._inflight_by_kind: dict[str, int] = {}
        self._pending_by_lane: dict[str, int] = {}
        self._inflight_by_lane: dict[str, int] = {}
        self._job_lanes: dict[str, str] = {}
        self._lane_configs: dict[str, dict[str, Any]] = {}
        self._lane_default: dict[str, Any] | None = None

        # Pool tracking: pool_name -> {worker_id: (kind, stolen)}
        self._pool_configs: dict[str, list[str]] = {}
        self._active_workers: dict[str, dict[str, tuple[str, bool]]] = {}
        self._pool_worker_counts: dict[str, int] = {}
        self._job_to_worker: dict[str, tuple[str, str]] = {}

        # Group lifecycle states: (group_id) -> state
        self._group_states: dict[str, str] = {}
        self._groups_done = 0
        self._groups_failed = 0
        self._groups_pending = 0

        # Per-group follower tracking
        self._followers_by_group: dict[str, dict[str, int]] = {}
        self._follower_job_to_group: dict[str, str] = {}

        self._dependency_stats_enabled = bool(self._config.dependency_stats)
        self._blocked_groups: dict[str, set[str]] = {}
        self._blocked_by_dependency: dict[str, int] = {}
        self._groups_blocked = 0

        # Track resubmitted job ids to avoid double-counting.
        self._resubmitted_jobs: OrderedDict[str, None] = OrderedDict()
        self._resubmitted_jobs_max = 10000

    def _mark_resubmitted(self, job_id: str | None) -> bool:
        if not job_id:
            return False
        if job_id in self._resubmitted_jobs:
            self._resubmitted_jobs.move_to_end(job_id)
            return False
        self._resubmitted_jobs[job_id] = None
        if len(self._resubmitted_jobs) > self._resubmitted_jobs_max:
            self._resubmitted_jobs.popitem(last=False)
        return True

    @staticmethod
    def _is_resubmit_failure(event: Event) -> bool:
        if event.type != "job_failed":
            return False
        payload = event.payload or {}
        return payload.get("error") == "result_handler_resubmit"

    def _add_blocked_dependency(self, group_id: str, dependency_id: str) -> None:
        deps = self._blocked_groups.get(group_id)
        if deps is None:
            deps = set()
            self._blocked_groups[group_id] = deps
        if dependency_id in deps:
            return
        deps.add(dependency_id)
        self._blocked_by_dependency[dependency_id] = self._blocked_by_dependency.get(dependency_id, 0) + 1
        if len(deps) == 1:
            self._groups_blocked += 1

    def _remove_blocked_dependency(self, group_id: str, dependency_id: str) -> None:
        deps = self._blocked_groups.get(group_id)
        if not deps or dependency_id not in deps:
            return
        deps.discard(dependency_id)
        current = self._blocked_by_dependency.get(dependency_id, 0)
        if current <= 1:
            self._blocked_by_dependency.pop(dependency_id, None)
        else:
            self._blocked_by_dependency[dependency_id] = current - 1
        if not deps:
            self._blocked_groups.pop(group_id, None)
            self._groups_blocked = max(0, self._groups_blocked - 1)

    def _clear_blocked_group(self, group_id: str) -> None:
        deps = self._blocked_groups.pop(group_id, None)
        if not deps:
            return
        self._groups_blocked = max(0, self._groups_blocked - 1)
        for dependency_id in deps:
            current = self._blocked_by_dependency.get(dependency_id, 0)
            if current <= 1:
                self._blocked_by_dependency.pop(dependency_id, None)
            else:
                self._blocked_by_dependency[dependency_id] = current - 1

    @staticmethod
    def _coerce_lane(value: Any) -> str | None:
        if value is None:
            return None
        if isinstance(value, str):
            return value or None
        return str(value)

    def _lane_from_payload(self, payload: Mapping[str, Any] | None) -> str | None:
        if not isinstance(payload, Mapping):
            return None
        lane = self._coerce_lane(payload.get("lane"))
        if lane:
            return lane
        job_context = payload.get("job_context")
        if isinstance(job_context, Mapping):
            lane = self._coerce_lane(job_context.get("lane"))
            if lane:
                return lane
            group_context = job_context.get("group_context")
            if isinstance(group_context, Mapping):
                lane = self._coerce_lane(group_context.get("lane"))
                if lane:
                    return lane
        return None

    def _resolve_lane(self, event: Event) -> str:
        lane = self._lane_from_payload(event.payload if isinstance(event.payload, Mapping) else None)
        if lane is None and event.job_id:
            lane = self._job_lanes.get(event.job_id)
        if lane is None:
            lane = "default"
        if event.job_id:
            self._job_lanes[event.job_id] = lane
        return lane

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

    def _compute_lane_targets(self) -> dict[str, int] | None:
        active_lanes = {
            lane
            for lane, pending in self._pending_by_lane.items()
            if pending > 0 or self._inflight_by_lane.get(lane, 0) > 0
        }
        if not active_lanes:
            return {}
        total_workers = sum(self._pool_worker_counts.values())
        if total_workers <= 0:
            return None
        weight_sum = sum(self._lane_config_for(lane)[0] for lane in active_lanes)
        if weight_sum <= 0:
            return None
        base_targets: dict[str, int] = {}
        remainders: list[tuple[float, str]] = []
        total_base = 0
        for lane in active_lanes:
            weight, _ = self._lane_config_for(lane)
            share = weight / weight_sum * total_workers
            base = math.floor(share)
            remainder = share - base
            base_targets[lane] = int(base)
            remainders.append((remainder, lane))
            total_base += base
        remaining = max(0, total_workers - total_base)
        remainders.sort(key=lambda item: (-item[0], item[1]))
        extras: dict[str, int] = {lane: 0 for lane in active_lanes}
        for remainder, lane in remainders[:remaining]:
            extras[lane] += 1
        targets: dict[str, int] = {}
        for lane in active_lanes:
            pending = self._pending_by_lane.get(lane, 0)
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

    async def handle(self, event: Event) -> None:
        # Pool configs from run_started
        if event.type == "run_started" and event.payload:
            pool_configs_data = event.payload.get("pool_configs")
            if pool_configs_data:
                for pc_data in pool_configs_data:
                    pool_name = pc_data.get("name")
                    workers = pc_data.get("workers")
                    preferred_kinds = pc_data.get("preferred_kinds", [])
                    if pool_name:
                        self._pool_configs[pool_name] = preferred_kinds
                        if workers is not None:
                            self._pool_worker_counts[pool_name] = workers

            self._lane_configs = {}
            self._lane_default = None
            lane_configs_data = event.payload.get("lane_configs")
            if isinstance(lane_configs_data, list):
                for lane_data in lane_configs_data:
                    if not isinstance(lane_data, Mapping):
                        continue
                    lane_id = lane_data.get("lane")
                    if not isinstance(lane_id, str) or not lane_id:
                        continue
                    weight = lane_data.get("weight", 1)
                    max_inflight = lane_data.get("max_inflight")
                    self._lane_configs[lane_id] = {
                        "weight": weight,
                        "max_inflight": max_inflight,
                    }
            lane_default_data = event.payload.get("lane_default")
            if isinstance(lane_default_data, Mapping):
                self._lane_default = {
                    "weight": lane_default_data.get("weight", 1),
                    "max_inflight": lane_default_data.get("max_inflight"),
                }

        if event.type == "lane_configs_updated" and event.payload:
            self._lane_configs = {}
            self._lane_default = None
            lane_configs_data = event.payload.get("lane_configs")
            if isinstance(lane_configs_data, list):
                for lane_data in lane_configs_data:
                    if not isinstance(lane_data, Mapping):
                        continue
                    lane_id = lane_data.get("lane")
                    if not isinstance(lane_id, str) or not lane_id:
                        continue
                    weight = lane_data.get("weight", 1)
                    max_inflight = lane_data.get("max_inflight")
                    self._lane_configs[lane_id] = {
                        "weight": weight,
                        "max_inflight": max_inflight,
                    }
            lane_default_data = event.payload.get("default_config")
            if lane_default_data is None:
                lane_default_data = event.payload.get("lane_default")
            if isinstance(lane_default_data, Mapping):
                self._lane_default = {
                    "weight": lane_default_data.get("weight", 1),
                    "max_inflight": lane_default_data.get("max_inflight"),
                }

        kind = event.kind

        if event.type == "job_queued":
            self._queued += 1
            if kind:
                self._runnable_by_kind[kind] = self._runnable_by_kind.get(kind, 0) + 1
            lane = self._resolve_lane(event)
            self._pending_by_lane[lane] = self._pending_by_lane.get(lane, 0) + 1
        elif event.type == "job_started":
            self._started += 1
            if kind:
                self._runnable_by_kind[kind] = max(0, self._runnable_by_kind.get(kind, 1) - 1)
                self._inflight_by_kind[kind] = self._inflight_by_kind.get(kind, 0) + 1
            lane = self._resolve_lane(event)
            self._pending_by_lane[lane] = max(0, self._pending_by_lane.get(lane, 1) - 1)
            self._inflight_by_lane[lane] = self._inflight_by_lane.get(lane, 0) + 1
            if event.pool and event.payload and event.job_id:
                worker = event.payload.get("worker")
                stolen = bool(event.payload.get("stolen", False))
                if worker:
                    if event.pool not in self._active_workers:
                        self._active_workers[event.pool] = {}
                    self._active_workers[event.pool][worker] = (kind or "", stolen)
                    self._job_to_worker[event.job_id] = (event.pool, worker)
        elif event.type == "job_succeeded":
            self._finished += 1
            if kind:
                self._inflight_by_kind[kind] = max(0, self._inflight_by_kind.get(kind, 1) - 1)
            lane = self._resolve_lane(event)
            self._inflight_by_lane[lane] = max(0, self._inflight_by_lane.get(lane, 1) - 1)
            if event.job_id and event.job_id in self._job_to_worker:
                pool, worker = self._job_to_worker.pop(event.job_id)
                if pool in self._active_workers:
                    self._active_workers[pool].pop(worker, None)
            if event.job_id:
                self._job_lanes.pop(event.job_id, None)
        elif event.type == "job_failed":
            if self._is_resubmit_failure(event):
                if self._mark_resubmitted(event.job_id):
                    self._resubmitted += 1
            else:
                self._failed += 1
            if kind:
                self._inflight_by_kind[kind] = max(0, self._inflight_by_kind.get(kind, 1) - 1)
            lane = self._resolve_lane(event)
            self._inflight_by_lane[lane] = max(0, self._inflight_by_lane.get(lane, 1) - 1)
            if event.job_id and event.job_id in self._job_to_worker:
                pool, worker = self._job_to_worker.pop(event.job_id)
                if pool in self._active_workers:
                    self._active_workers[pool].pop(worker, None)
            if event.job_id:
                self._job_lanes.pop(event.job_id, None)
        elif event.type == "job_cancelled":
            self._cancelled += 1
            phase = None
            if event.payload:
                phase = event.payload.get("phase")
            lane = self._resolve_lane(event)
            if phase == "queued":
                if kind:
                    self._runnable_by_kind[kind] = max(0, self._runnable_by_kind.get(kind, 1) - 1)
                self._pending_by_lane[lane] = max(0, self._pending_by_lane.get(lane, 1) - 1)
            else:
                if kind:
                    self._inflight_by_kind[kind] = max(0, self._inflight_by_kind.get(kind, 1) - 1)
                self._inflight_by_lane[lane] = max(0, self._inflight_by_lane.get(lane, 1) - 1)
            if event.job_id and event.job_id in self._job_to_worker:
                pool, worker = self._job_to_worker.pop(event.job_id)
                if pool in self._active_workers:
                    self._active_workers[pool].pop(worker, None)
            if event.job_id:
                self._job_lanes.pop(event.job_id, None)
        elif event.type == "job_ignored":
            self._ignored += 1
            if kind:
                self._inflight_by_kind[kind] = max(0, self._inflight_by_kind.get(kind, 1) - 1)
            lane = self._resolve_lane(event)
            self._inflight_by_lane[lane] = max(0, self._inflight_by_lane.get(lane, 1) - 1)
            if event.job_id and event.job_id in self._job_to_worker:
                pool, worker = self._job_to_worker.pop(event.job_id)
                if pool in self._active_workers:
                    self._active_workers[pool].pop(worker, None)
            if event.job_id:
                self._job_lanes.pop(event.job_id, None)
        elif event.type == "job_resubmitted":
            if self._mark_resubmitted(event.job_id):
                self._resubmitted += 1
        elif event.type == "job_rejected":
            self._rejected += 1
        elif event.type == "job_requeued":
            self._requeued += 1

        # Group lifecycle state transitions (group-only)
        if event.type == "group_activated" and event.group_id:
            self._group_states[event.group_id] = "primer_ready"
        elif event.type == "warm_delay_start" and event.group_id:
            self._group_states[event.group_id] = "warm_delay"
        elif event.type in {"warm_delay_end", "followers_ready"} and event.group_id:
            self._group_states[event.group_id] = "followers_ready"
        elif event.type == "group_done" and event.group_id:
            self._group_states.pop(event.group_id, None)
            self._groups_done += 1
            self._followers_by_group.pop(event.group_id, None)
        elif event.type == "group_failed" and event.group_id:
            self._group_states.pop(event.group_id, None)
            self._groups_failed += 1
            self._followers_by_group.pop(event.group_id, None)
        elif event.type == "groups_pending" and event.payload:
            pending = event.payload.get("pending")
            if isinstance(pending, int):
                self._groups_pending = pending

        if self._dependency_stats_enabled and event.group_id:
            dependency_id = None
            if isinstance(event.payload, Mapping):
                dependency_id = event.payload.get("dependency_id")
            if event.type == "group_blocked" and dependency_id:
                self._add_blocked_dependency(str(event.group_id), str(dependency_id))
            elif event.type in {"group_unblocked", "group_dependency_failed"} and dependency_id:
                self._remove_blocked_dependency(str(event.group_id), str(dependency_id))
            elif event.type in {"group_done", "group_failed"}:
                self._clear_blocked_group(str(event.group_id))

        # Update primer inflight on job_started/job_succeeded/job_failed
        if event.group_id and kind == "primer":
            if event.type == "job_started":
                self._group_states[event.group_id] = "primer_inflight"
            elif event.type in {"job_succeeded", "job_failed"}:
                # do not set done here; group lifecycle should emit group_done
                pass

        # Per-group follower tracking from job events
        if kind and kind in self._config.follower_kinds and event.group_id:
            group_id = event.group_id
            if group_id not in self._followers_by_group:
                self._followers_by_group[group_id] = {"enqueued": 0, "inflight": 0, "done": 0}
            stats = self._followers_by_group[group_id]

            if event.type == "job_queued" and event.job_id:
                stats["enqueued"] += 1
                self._follower_job_to_group[event.job_id] = group_id
            elif event.type == "job_started" and event.job_id:
                stats["enqueued"] = max(0, stats["enqueued"] - 1)
                stats["inflight"] += 1
                self._follower_job_to_group[event.job_id] = group_id
            elif event.type == "job_succeeded" and event.job_id:
                stored_group_id = self._follower_job_to_group.pop(event.job_id, group_id)
                if stored_group_id in self._followers_by_group:
                    self._followers_by_group[stored_group_id]["inflight"] = max(
                        0, self._followers_by_group[stored_group_id]["inflight"] - 1
                    )
                    self._followers_by_group[stored_group_id]["done"] += 1
            elif event.type == "job_failed" and event.job_id:
                resubmitted = self._is_resubmit_failure(event)
                stored_group_id = self._follower_job_to_group.pop(event.job_id, group_id)
                if stored_group_id in self._followers_by_group:
                    self._followers_by_group[stored_group_id]["inflight"] = max(
                        0, self._followers_by_group[stored_group_id]["inflight"] - 1
                    )
                    if not resubmitted:
                        self._followers_by_group[stored_group_id]["done"] += 1
            elif event.type == "job_cancelled" and event.job_id:
                stored_group_id = self._follower_job_to_group.pop(event.job_id, group_id)
                if stored_group_id in self._followers_by_group:
                    phase = None
                    if event.payload:
                        phase = event.payload.get("phase")
                    if phase == "queued":
                        self._followers_by_group[stored_group_id]["enqueued"] = max(
                            0, self._followers_by_group[stored_group_id]["enqueued"] - 1
                        )
                    else:
                        self._followers_by_group[stored_group_id]["inflight"] = max(
                            0, self._followers_by_group[stored_group_id]["inflight"] - 1
                        )
            elif event.type == "job_ignored" and event.job_id:
                stored_group_id = self._follower_job_to_group.pop(event.job_id, group_id)
                if stored_group_id in self._followers_by_group:
                    self._followers_by_group[stored_group_id]["inflight"] = max(
                        0, self._followers_by_group[stored_group_id]["inflight"] - 1
                    )

        # Call rate
        if event.type in self._config.call_event_types:
            if self._config.call_kinds is None or (kind and kind in self._config.call_kinds):
                self._calls.tick(event.ts)

        # Precached average
        if event.type in self._config.precached_event_types:
            if event.payload:
                value = event.payload.get(self._config.precached_key)
                if isinstance(value, (int, float)):
                    self._precached.add(event.ts, float(value))

    def snapshot(self) -> Snapshot:
        now = self._time_provider()
        inflight = sum(self._inflight_by_kind.values())
        queue_depth = sum(self._runnable_by_kind.values())
        dropped = self._dropped_events_provider() if self._dropped_events_provider else 0
        lane_targets = self._compute_lane_targets()

        # Pool stats
        pool_stats_dict: dict[str, PoolStats] = {}
        for pool_name, preferred_kinds in self._pool_configs.items():
            total_workers = self._pool_worker_counts.get(pool_name, 0)
            active_workers_map = self._active_workers.get(pool_name, {})
            working_count = 0
            stealing_count = 0

            for _, (_, stolen) in active_workers_map.items():
                if stolen:
                    stealing_count += 1
                else:
                    working_count += 1

            idle_workers = total_workers - len(active_workers_map)

            pool_stats_dict[pool_name] = PoolStats(
                name=pool_name,
                total_workers=total_workers,
                idle_workers=idle_workers,
                working_workers=working_count,
                stealing_workers=stealing_count,
                preferred_kinds=list(preferred_kinds),
            )

        groups_primer_ready = sum(1 for s in self._group_states.values() if s == "primer_ready")
        groups_primer_inflight = sum(1 for s in self._group_states.values() if s == "primer_inflight")
        groups_warm_delay = sum(1 for s in self._group_states.values() if s == "warm_delay")
        groups_followers_ready = sum(1 for s in self._group_states.values() if s == "followers_ready")

        followers_by_group_copy = {gid: dict(stats) for gid, stats in self._followers_by_group.items()}
        blocked_by_dependency_copy: dict[str, int] = {}
        groups_blocked = 0
        if self._dependency_stats_enabled:
            blocked_by_dependency_copy = dict(self._blocked_by_dependency)
            groups_blocked = self._groups_blocked

        return Snapshot(
            queued=self._queued,
            started=self._started,
            finished=self._finished,
            failed=self._failed,
            rejected=self._rejected,
            requeued=self._requeued,
            inflight=inflight,
            resubmitted=self._resubmitted,
            cancelled=self._cancelled,
            ignored=self._ignored,
            runnable_by_kind=dict(self._runnable_by_kind),
            queue_depth=queue_depth,
            inflight_workers=inflight,
            inflight_by_kind=dict(self._inflight_by_kind),
            pending_by_lane=dict(self._pending_by_lane),
            inflight_by_lane=dict(self._inflight_by_lane),
            lane_targets=lane_targets,
            calls_rate=self._calls.rate(now),
            avg_precached=self._precached.average(now),
            dropped_events=dropped,
            pool_stats=pool_stats_dict,
            groups_primer_ready=groups_primer_ready,
            groups_primer_inflight=groups_primer_inflight,
            groups_warm_delay=groups_warm_delay,
            groups_followers_ready=groups_followers_ready,
            groups_pending=self._groups_pending,
            groups_done=self._groups_done,
            groups_failed=self._groups_failed,
            groups_blocked=groups_blocked,
            blocked_by_dependency=blocked_by_dependency_copy,
            followers_by_group=followers_by_group_copy,
        )
