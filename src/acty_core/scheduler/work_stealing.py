"""Work-stealing scheduler with a single tagged queue and pool preferences."""

from __future__ import annotations

import asyncio
import math
import traceback
import time
import threading
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, AsyncIterator, Callable, Iterable, Mapping, Protocol, Sequence

import structlog

from acty_core.core.types import Job, JobId, JobResult
from acty_core.events.bus import EventBus
from acty_core.events.payloads import (
    ErrorPayloadPolicy,
    build_error_info,
    job_context_from_job,
    sanitize_for_event,
)
from acty_core.results.base import ResultSink
from acty_core.scheduler.pool import PoolConfig
from acty_core.scheduler.policies import KindQueuePolicy, SchedulingPolicy

logger = structlog.get_logger(__name__)


_INVOKE_KWARGS_ALLOWLIST = {
    "temperature",
    "top_p",
    "max_tokens",
    "timeout",
    "request_timeout",
    "seed",
    "n",
    "presence_penalty",
    "frequency_penalty",
    "model",
}
_INVOKE_CONFIG_ALLOWLIST = {"run_name", "tags"}


def _filter_invoke_kwargs(invoke_kwargs: Mapping[str, Any]) -> Mapping[str, Any] | None:
    filtered: dict[str, Any] = {}
    config = invoke_kwargs.get("config")
    if isinstance(config, Mapping):
        config_filtered: dict[str, Any] = {}
        for key in _INVOKE_CONFIG_ALLOWLIST:
            if key in config:
                value = config.get(key)
                if value is not None:
                    config_filtered[key] = sanitize_for_event(value)
        if config_filtered:
            filtered["config"] = config_filtered
    for key in _INVOKE_KWARGS_ALLOWLIST:
        if key in invoke_kwargs:
            value = invoke_kwargs.get(key)
            if value is not None:
                filtered[key] = sanitize_for_event(value)
    return filtered or None


def _extract_invoke_kwargs(job: Job) -> Any | None:
    payload = job.payload
    if not isinstance(payload, Mapping):
        return None
    invoke_kwargs = payload.get("invoke_kwargs")
    if not isinstance(invoke_kwargs, Mapping):
        return None
    return _filter_invoke_kwargs(invoke_kwargs)


def _merge_job_context(payload: Mapping[str, Any] | None, job: Job) -> Mapping[str, Any] | None:
    job_context = job_context_from_job(job)
    if job_context is None:
        return payload
    merged = dict(payload) if payload else {}
    merged["job_context"] = job_context
    return merged


def _payload_with_job_context(payload: Mapping[str, Any] | None, job: Job) -> dict[str, Any]:
    merged = dict(payload) if payload else {}
    job_context = job_context_from_job(job)
    if job_context is not None:
        merged["job_context"] = job_context
    return merged


def _payload_with_lane(
    payload: Mapping[str, Any] | None, job: Job, lane: str | None
) -> dict[str, Any]:
    merged = dict(payload) if payload else {}
    if lane is not None:
        merged["lane"] = lane
    job_context = job_context_from_job(job)
    if job_context is not None:
        merged["job_context"] = job_context
    return merged


def _job_context_with_meta(job: Job, meta: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
    job_context = job_context_from_job(job)
    if job_context is None:
        job_context = {}
    else:
        job_context = dict(job_context)
    if isinstance(meta, Mapping):
        cache_hint = meta.get("cache_hint")
        if cache_hint is not None and "cache_hint" not in job_context:
            job_context["cache_hint"] = sanitize_for_event(cache_hint)
        repair_attempt = meta.get("repair_attempt")
        if repair_attempt is not None and "repair_attempt" not in job_context:
            job_context["repair_attempt"] = sanitize_for_event(repair_attempt)
    return job_context or None


def _extract_trace_context(meta: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
    if not isinstance(meta, Mapping):
        return None
    trace_context = meta.get("trace_context")
    if isinstance(trace_context, Mapping):
        return trace_context
    return None


class JobTimingTracker:
    def __init__(self, *, time_provider: Callable[[], float] = time.monotonic) -> None:
        self._time_provider = time_provider
        self._queued: dict[JobId, float] = {}
        self._started: dict[JobId, float] = {}

    def mark_queued(self, job_id: JobId) -> None:
        if job_id not in self._queued:
            self._queued[job_id] = self._time_provider()

    def mark_started(self, job_id: JobId) -> float | None:
        now = self._time_provider()
        self._started[job_id] = now
        queued_ts = self._queued.get(job_id)
        if queued_ts is None:
            return None
        return max(0.0, now - queued_ts)

    def finish(self, job_id: JobId) -> tuple[float | None, float | None]:
        now = self._time_provider()
        started_ts = self._started.pop(job_id, None)
        queued_ts = self._queued.pop(job_id, None)
        exec_duration = None
        if started_ts is not None:
            exec_duration = max(0.0, now - started_ts)
        queue_wait = None
        if queued_ts is not None and started_ts is not None:
            queue_wait = max(0.0, started_ts - queued_ts)
        return exec_duration, queue_wait

    def clear(self, job_id: JobId) -> None:
        self._queued.pop(job_id, None)
        self._started.pop(job_id, None)

class WorkSource(Protocol):
    async def stream_jobs(self) -> AsyncIterator[Job]:
        """Yield jobs until the source is exhausted or closed."""


class TaggedExecutor(Protocol):
    async def execute(self, job: Job, *, pool: str) -> JobResult: ...


LaneResolver = Callable[[Job], str]


@dataclass(frozen=True)
class LaneConfig:
    weight: float = 1.0
    max_inflight: int | None = None


@dataclass(frozen=True)
class _LaneConfigSnapshot:
    lane_configs: Mapping[str, LaneConfig]
    default_config: LaneConfig


def _default_lane_resolver(job: Job) -> str:
    context = job.context
    if not isinstance(context, Mapping):
        return "default"
    group_context = context.get("group_context")
    if not isinstance(group_context, Mapping):
        return "default"
    lane = group_context.get("lane")
    if isinstance(lane, str) and lane:
        return lane
    return "default"


@dataclass(frozen=True)
class WorkStealingReport:
    queued: int
    started: int
    finished: int
    failed: int
    rejected: int
    requeued: int
    cancelled: int
    resubmitted: int
    duration_s: float


@dataclass(frozen=True)
class SchedulerStats:
    queue_depth: int
    pending_by_kind: dict[str, int]
    inflight_by_kind: dict[str, int]
    pending_by_lane: dict[str, int]
    inflight_by_lane: dict[str, int]
    inflight_workers: int
    counts: dict[str, int]


@dataclass(frozen=True)
class _QueueItem:
    job: Job
    kind: str
    lane: str
    deferrals: int = 0


@dataclass(frozen=True)
class JobSelectionDecision:
    job: Job | None
    kind: str
    lane: str
    stolen: bool
    preferred_pending: int
    deferrals: int


class WorkStealingScheduler:
    """Single queue, pool-preferred workers, safe requeue/steal semantics."""

    def __init__(
        self,
        pools: Iterable[PoolConfig],
        *,
        policy: SchedulingPolicy | None = None,
        event_bus: EventBus | None = None,
        result_sink: ResultSink | None = None,
        queue_maxsize: int = 0,
        producer_first: bool = False,
        max_deferrals: int = 1,
        cancelled_job_ids_max: int = 10_000,
        error_payload_policy: ErrorPayloadPolicy | None = None,
        lane_configs: Mapping[str, LaneConfig] | None = None,
        lane_default: LaneConfig | None = None,
        lane_resolver: LaneResolver | None = None,
    ) -> None:
        self._pools = [self._normalize_pool(p) for p in pools]
        if not self._pools:
            raise ValueError("At least one pool is required")
        self._policy = policy or KindQueuePolicy()
        self._event_bus = event_bus
        self._result_sink = result_sink
        self._queue: asyncio.Queue[_QueueItem | None] = asyncio.Queue(maxsize=queue_maxsize)
        self._producer_first = producer_first
        if max_deferrals < 0:
            raise ValueError("max_deferrals must be >= 0")
        self._max_deferrals = max_deferrals
        if cancelled_job_ids_max <= 0:
            raise ValueError("cancelled_job_ids_max must be > 0")
        self._cancelled_job_ids_max = cancelled_job_ids_max
        self._error_payload_policy = error_payload_policy or ErrorPayloadPolicy()
        self._pending_by_kind: dict[str, int] = {}
        self._pending_by_lane: dict[str, int] = {}
        self._counts = {
            "queued": 0,
            "started": 0,
            "finished": 0,
            "failed": 0,
            "rejected": 0,
            "requeued": 0,
            "cancelled": 0,
            "resubmitted": 0,
        }
        self._inflight_by_kind: dict[str, int] = {}
        self._inflight_by_lane: dict[str, int] = {}
        self._result_sink_errors = 0
        # Cancellation tracking policy:
        # - Keep a bounded LRU of recently cancelled IDs (cancelled_job_ids_max) for quick updates.
        # - Keep a run-scoped tombstone set of all cancelled IDs so a cancellation is never
        #   forgotten within a run/session, even if the LRU evicts older entries.
        #   Tombstones are cleared when the run/session completes.
        self._cancelled_job_ids: OrderedDict[JobId, None] = OrderedDict()
        self._cancelled_job_tombstones: set[JobId] = set()
        self._cancelled_job_reasons: dict[JobId, str] = {}
        self._inflight: dict[JobId, asyncio.Task[JobResult]] = {}
        self._source: WorkSource | None = None
        self._timings = JobTimingTracker()
        self._lane_configs = dict(lane_configs) if lane_configs else {}
        self._lane_default = lane_default if lane_default is not None else LaneConfig()
        self._lane_snapshot = _LaneConfigSnapshot(self._lane_configs, self._lane_default)
        self._lane_target_cache: dict[str, int] | None = None
        self._lane_config_lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._lane_resolver = lane_resolver or _default_lane_resolver

    @property
    def pending_by_kind(self) -> dict[str, int]:
        return dict(self._pending_by_kind)

    def runnable_depth(self) -> int:
        return sum(self._pending_by_kind.values())

    @property
    def max_deferrals(self) -> int:
        return self._max_deferrals

    @property
    def result_sink_errors(self) -> int:
        return self._result_sink_errors

    def stats(self) -> SchedulerStats:
        return SchedulerStats(
            queue_depth=self.runnable_depth(),
            pending_by_kind=dict(self._pending_by_kind),
            inflight_by_kind=dict(self._inflight_by_kind),
            pending_by_lane=dict(self._pending_by_lane),
            inflight_by_lane=dict(self._inflight_by_lane),
            inflight_workers=len(self._inflight),
            counts=self._counts.copy(),
        )

    def update_lane_configs(
        self,
        *,
        lane_configs: Mapping[str, LaneConfig] | None,
        default_config: LaneConfig | None = None,
    ) -> None:
        """Replace lane configs used for future scheduling decisions."""
        self._validate_lane_configs(lane_configs, default_config)
        updated_configs = dict(lane_configs) if lane_configs else {}
        with self._lane_config_lock:
            self._lane_configs = updated_configs
            if default_config is not None:
                self._lane_default = default_config
            lane_snapshot = _LaneConfigSnapshot(self._lane_configs, self._lane_default)
            self._lane_snapshot = lane_snapshot
            self._lane_target_cache = None
            lane_configs_data = [
                {
                    "lane": lane_id,
                    "weight": config.weight,
                    "max_inflight": config.max_inflight,
                }
                for lane_id, config in lane_snapshot.lane_configs.items()
            ]
            default_config_data = {
                "weight": lane_snapshot.default_config.weight,
                "max_inflight": lane_snapshot.default_config.max_inflight,
            }
        logger.debug(
            "Scheduler lane configs updated",
            lane_configs=lane_configs_data,
            default_config=default_config_data,
        )

        if self._event_bus is None:
            return
        payload = {
            "lane_configs": lane_configs_data,
            "default_config": default_config_data,
        }
        loop = self._loop
        if loop is None:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                logger.debug("Lane config update event skipped; no running loop")
                return
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None
        if running_loop is loop:
            loop.create_task(self._emit(type="lane_configs_updated", payload=payload))
        else:
            asyncio.run_coroutine_threadsafe(
                self._emit(type="lane_configs_updated", payload=payload),
                loop,
            )

    def reset_lane_configs(self) -> None:
        """Clear lane configs and reset the default to LaneConfig()."""
        self.update_lane_configs(lane_configs=None, default_config=LaneConfig())

    @staticmethod
    def _validate_lane_configs(
        lane_configs: Mapping[str, LaneConfig] | None,
        default_config: LaneConfig | None,
    ) -> None:
        if lane_configs is not None and not isinstance(lane_configs, Mapping):
            raise ValueError("lane_configs must be a mapping or None")
        if lane_configs is not None:
            for lane_id, config in lane_configs.items():
                if not isinstance(lane_id, str) or not lane_id:
                    raise ValueError("lane id must be a non-empty string")
                WorkStealingScheduler._validate_lane_config(config, lane_id=lane_id)
        if default_config is not None:
            WorkStealingScheduler._validate_lane_config(default_config, lane_id="default")

    @staticmethod
    def _validate_lane_config(config: LaneConfig, *, lane_id: str) -> None:
        if not isinstance(config, LaneConfig):
            raise ValueError(f"lane config for {lane_id} must be a LaneConfig")
        weight = config.weight
        if (
            not isinstance(weight, (int, float))
            or isinstance(weight, bool)
            or not math.isfinite(weight)
            or weight <= 0
        ):
            raise ValueError(f"lane {lane_id} weight must be a positive, finite number")
        max_inflight = config.max_inflight
        if max_inflight is not None and (
            not isinstance(max_inflight, int)
            or isinstance(max_inflight, bool)
            or max_inflight <= 0
        ):
            raise ValueError(f"lane {lane_id} max_inflight must be a positive integer or None")

    async def _emit(self, type: str, **kwargs) -> None:
        if self._event_bus is None:
            return
        await self._event_bus.emit(type=type, **kwargs)

    async def _emit_job_cancelled(
        self,
        job: Job,
        *,
        reason: str,
        phase: str,
        lane: str | None = None,
        pool: str | None = None,
        kind: str | None = None,
    ) -> None:
        payload = _payload_with_lane({"reason": reason, "phase": phase}, job, lane)
        await self._emit(
            type="job_cancelled",
            job_id=str(job.id),
            group_id=str(job.group_id) if job.group_id is not None else None,
            follower_id=str(job.follower_id) if job.follower_id is not None else None,
            pool=pool,
            kind=kind,
            payload=payload,
        )

    async def _emit_job_ignored(
        self,
        job: Job,
        *,
        reason: str,
        group_state: str,
        lane: str | None = None,
        pool: str | None = None,
        kind: str | None = None,
        original_job_id: str | None = None,
    ) -> None:
        payload = {
            "reason": reason,
            "group_state": group_state,
            "original_job_id": original_job_id or str(job.original_job_id or job.id),
        }
        payload = _payload_with_lane(payload, job, lane)
        await self._emit(
            type="job_ignored",
            job_id=str(job.id),
            group_id=str(job.group_id) if job.group_id is not None else None,
            follower_id=str(job.follower_id) if job.follower_id is not None else None,
            pool=pool,
            kind=kind,
            payload=payload,
        )

    async def _emit_result_handler_events(
        self,
        result: JobResult,
        *,
        job: Job,
        lane: str | None,
        pool: str,
        kind: str,
    ) -> None:
        meta = result.meta or {}
        if not meta:
            return
        trace_context = _extract_trace_context(meta)
        error_type = meta.get("result_handler_error_type")
        error = meta.get("result_handler_error")
        job_context = _job_context_with_meta(job, meta if isinstance(meta, Mapping) else None)
        session_id = meta.get("session_id") if isinstance(meta, Mapping) else None
        if error_type is not None or error is not None:
            error_info = build_error_info(
                error or error_type,
                message=error if error is not None else (str(error_type) if error_type is not None else None),
                error_type=str(error_type) if error_type is not None else None,
                category="job_result_handler_failed",
                session_id=str(session_id) if session_id else None,
                policy=self._error_payload_policy,
            )
            payload = {
                "handler": meta.get("result_handler_name"),
                "error_type": error_type,
                "error": error,
                "policy": meta.get("result_handler_error_policy"),
                "error_info": error_info,
            }
            attempts = meta.get("result_handler_error_attempts")
            if attempts is not None:
                payload["result_handler_error_attempts"] = attempts
            if lane is not None:
                payload["lane"] = lane
            if trace_context is not None:
                payload["trace_context"] = trace_context
            if job_context is not None:
                payload["job_context"] = job_context
            await self._emit(
                type="job_result_handler_failed",
                job_id=str(job.id),
                group_id=str(job.group_id) if job.group_id is not None else None,
                follower_id=str(job.follower_id) if job.follower_id is not None else None,
                pool=pool,
                kind=kind,
                payload=payload,
            )
            return
        action = meta.get("result_handler_action")
        if action not in {"replace", "resubmit", "resubmit_skipped", "fail"}:
            return
        original_job_id = meta.get("original_job_id") or result.job_id
        payload = {
            "handler": meta.get("result_handler_name"),
            "action": action,
            "result_handler_attempt": meta.get("result_handler_attempt"),
            "original_job_id": str(original_job_id),
        }
        reason = meta.get("result_handler_reason")
        if reason is not None:
            payload["reason"] = reason
        context_policy = meta.get("context_policy")
        if context_policy is not None:
            payload["context_policy"] = context_policy
        session_policy = meta.get("session_policy")
        if session_policy is not None:
            payload["session_policy"] = session_policy
        if lane is not None:
            payload["lane"] = lane
        if trace_context is not None:
            payload["trace_context"] = trace_context
        if job_context is not None:
            payload["job_context"] = job_context
        await self._emit(
            type="job_result_handled",
            job_id=str(job.id),
            group_id=str(job.group_id) if job.group_id is not None else None,
            follower_id=str(job.follower_id) if job.follower_id is not None else None,
            pool=pool,
            kind=kind,
            payload=payload,
        )
        if action == "resubmit":
            resubmit_payload = {
                "handler": meta.get("result_handler_name"),
                "original_job_id": str(original_job_id),
                "result_handler_attempt": meta.get("result_handler_attempt"),
                "reason": meta.get("result_handler_reason"),
            }
            repair_attempt = meta.get("repair_attempt")
            if repair_attempt is not None:
                resubmit_payload["repair_attempt"] = repair_attempt
            if lane is not None:
                resubmit_payload["lane"] = lane
            if trace_context is not None:
                resubmit_payload["trace_context"] = trace_context
            if job_context is not None:
                resubmit_payload["job_context"] = job_context
            await self._emit(
                type="job_resubmitted",
                job_id=str(job.id),
                group_id=str(job.group_id) if job.group_id is not None else None,
                follower_id=str(job.follower_id) if job.follower_id is not None else None,
                pool=pool,
                kind=kind,
                payload=resubmit_payload,
            )

    async def _release_result_handler_resubmits(self, result: JobResult) -> None:
        meta = result.meta or {}
        if meta.get("result_handler_action") != "resubmit":
            return
        if not meta.get("result_handler_retry_scheduled"):
            return
        source = self._source
        if source is None:
            return
        release = getattr(source, "release_result_handler_resubmits", None)
        if release is None:
            return
        original_job_id = meta.get("original_job_id") or result.job_id
        await release(JobId(str(original_job_id)))

    def cancel_jobs(self, job_ids: Iterable[JobId], *, reason: str | None = None) -> None:
        for job_id in job_ids:
            self._cancelled_job_tombstones.add(job_id)
            if job_id in self._cancelled_job_ids:
                self._cancelled_job_ids.pop(job_id, None)
            self._cancelled_job_ids[job_id] = None
            if reason:
                self._cancelled_job_reasons[job_id] = reason
            while len(self._cancelled_job_ids) > self._cancelled_job_ids_max:
                self._cancelled_job_ids.popitem(last=False)
            task = self._inflight.get(job_id)
            if task is not None and not task.done():
                task.cancel()

    def session(self, executor: TaggedExecutor) -> SchedulerSession:
        return SchedulerSession(self, executor)

    async def run(self, source: WorkSource, executor: TaggedExecutor) -> WorkStealingReport:
        """Run producer/worker loop to completion and return aggregate counts."""
        start_ts = time.monotonic()
        self._loop = asyncio.get_running_loop()
        self._source = source

        pool_configs_data = [
            {
                "name": pool.name,
                "workers": pool.workers,
                "preferred_kinds": list(pool.preferred_kinds),
            }
            for pool in self._pools
        ]
        lane_snapshot = self._lane_snapshot
        lane_configs_data = [
            {
                "lane": lane_id,
                "weight": config.weight,
                "max_inflight": config.max_inflight,
            }
            for lane_id, config in lane_snapshot.lane_configs.items()
        ]
        lane_default_data = {
            "weight": lane_snapshot.default_config.weight,
            "max_inflight": lane_snapshot.default_config.max_inflight,
        }
        run_payload = {"pool_configs": pool_configs_data}
        if lane_configs_data:
            run_payload["lane_configs"] = lane_configs_data
        run_payload["lane_default"] = lane_default_data
        await self._emit(type="run_started", payload=run_payload)
        logger.info(
            "Scheduler run started",
            pools=pool_configs_data,
            lanes=lane_configs_data,
            queue_maxsize=self._queue.maxsize,
            producer_first=self._producer_first,
            max_deferrals=self._max_deferrals,
        )

        try:
            if self._producer_first:
                if self._queue.maxsize > 0:
                    raise ValueError("producer_first requires an unbounded queue")
                await self._produce(source)
                workers = self._start_workers(executor)
            else:
                workers = self._start_workers(executor)
                producer = asyncio.create_task(self._produce(source))
                await producer

            await self._queue.join()
            for _ in range(self._worker_count()):
                await self._queue.put(None)
            await asyncio.gather(*workers, return_exceptions=True)

            await self._emit(type="run_finished", payload=self._counts.copy())
            duration = time.monotonic() - start_ts
            logger.info(
                "Scheduler run finished",
                counts=self._counts.copy(),
                duration_s=duration,
            )
            report = WorkStealingReport(
                queued=self._counts["queued"],
                started=self._counts["started"],
                finished=self._counts["finished"],
                failed=self._counts["failed"],
                rejected=self._counts["rejected"],
                requeued=self._counts["requeued"],
                cancelled=self._counts["cancelled"],
                resubmitted=self._counts["resubmitted"],
                duration_s=duration,
            )
            self._clear_cancellations()
            return report
        finally:
            self._source = None
            self._loop = None

    async def _produce(self, source: WorkSource) -> None:
        async for job in source.stream_jobs():
            if not self._policy.admit(job):
                self._counts["rejected"] += 1
                payload = _payload_with_lane(
                    {
                        "reason": "policy_reject",
                        "policy": type(self._policy).__name__,
                    },
                    job,
                    self._lane_resolver(job),
                )
                await self._emit(
                    type="job_rejected",
                    job_id=str(job.id),
                    group_id=str(job.group_id) if job.group_id is not None else None,
                    follower_id=str(job.follower_id) if job.follower_id is not None else None,
                    kind=job.kind,
                    payload=payload,
                )
                continue

            kind = self._policy.queue_name(job)
            lane = self._lane_resolver(job)
            self._inc_pending(kind, lane)
            self._counts["queued"] += 1
            self._timings.mark_queued(job.id)
            await self._queue.put(_QueueItem(job=job, kind=kind, lane=lane))
            attempt, original_job_id = self._resolve_retry_meta(job)
            invoke_kwargs = _extract_invoke_kwargs(job)
            payload = {"attempt": attempt, "original_job_id": original_job_id}
            if invoke_kwargs is not None:
                payload["invoke_kwargs"] = invoke_kwargs
            payload = _payload_with_lane(payload, job, lane)
            await self._emit(
                type="job_queued",
                job_id=str(job.id),
                group_id=str(job.group_id) if job.group_id is not None else None,
                follower_id=str(job.follower_id) if job.follower_id is not None else None,
                kind=kind,
                payload=payload,
            )

    def _start_workers(self, executor: TaggedExecutor) -> list[asyncio.Task[None]]:
        tasks: list[asyncio.Task[None]] = []
        for pool in self._pools:
            for idx in range(pool.workers):
                tasks.append(asyncio.create_task(self._worker(pool, idx, executor)))
        return tasks

    async def _worker(self, pool: PoolConfig, wid: int, executor: TaggedExecutor) -> None:
        preferred = set(pool.preferred_kinds)
        while True:
            item = await self._queue.get()
            if item is None:
                self._queue.task_done()
                return

            if self._take_cancelled(item.job.id):
                self._counts["cancelled"] += 1
                self._timings.clear(item.job.id)
                cancel_reason = self._consume_cancel_reason(item.job.id) or "cancelled_before_start"
                await self._emit_job_cancelled(
                    item.job,
                    reason=cancel_reason,
                    phase="queued",
                    lane=item.lane,
                    kind=item.kind,
                )
                self._dec_pending(item.kind, item.lane)
                self._queue.task_done()
                continue

            decision = await self._select_job(item, preferred)
            if decision.job is None:
                continue

            if self._take_cancelled(decision.job.id):
                self._counts["cancelled"] += 1
                self._timings.clear(decision.job.id)
                cancel_reason = self._consume_cancel_reason(decision.job.id) or "cancelled_before_start"
                await self._emit_job_cancelled(
                    decision.job,
                    reason=cancel_reason,
                    phase="queued",
                    lane=decision.lane,
                    kind=decision.kind,
                )
                self._queue.task_done()
                continue

            self._counts["started"] += 1
            self._inc_inflight(decision.kind, decision.lane)
            queue_wait_s = self._timings.mark_started(decision.job.id)
            attempt, original_job_id = self._resolve_retry_meta(decision.job)
            started_payload = {
                "worker": f"{pool.name}-{wid}",
                "stolen": decision.stolen,
                "preferred_pending": decision.preferred_pending,
                "deferrals": decision.deferrals,
                "attempt": attempt,
                "original_job_id": original_job_id,
            }
            if queue_wait_s is not None:
                started_payload["queue_wait_s"] = queue_wait_s
            await self._emit(
                type="job_started",
                job_id=str(decision.job.id),
                group_id=str(decision.job.group_id) if decision.job.group_id is not None else None,
                follower_id=str(decision.job.follower_id) if decision.job.follower_id is not None else None,
                pool=pool.name,
                kind=decision.kind,
                payload=_payload_with_lane(started_payload, decision.job, decision.lane),
            )
            self._policy.on_job_started(decision.job)
            ok = False
            error: str | None = None
            result: JobResult | None = None
            cancelled = False
            exec_exc: Exception | None = None
            exec_tb: str | None = None
            if self._take_cancelled(decision.job.id):
                error = "cancelled"
                result = JobResult(
                    job_id=decision.job.id,
                    kind=decision.kind,
                    ok=False,
                    output=None,
                    error=error,
                    group_id=decision.job.group_id,
                    follower_id=decision.job.follower_id,
                )
                self._counts["cancelled"] += 1
                self._timings.finish(decision.job.id)
                self._dec_inflight(decision.kind, decision.lane)
                cancel_reason = self._consume_cancel_reason(decision.job.id) or "cancelled_inflight"
                await self._emit_job_cancelled(
                    decision.job,
                    reason=cancel_reason,
                    phase="inflight",
                    lane=decision.lane,
                    pool=pool.name,
                    kind=decision.kind,
                )
                result = self._merge_retry_meta(result, attempt, original_job_id)
                if self._result_sink is not None:
                    try:
                        await self._result_sink.handle(result)
                    except Exception:
                        self._result_sink_errors += 1
                        logger.exception(
                            "Result sink error",
                            job_id=str(result.job_id),
                            group_id=str(result.group_id) if result.group_id is not None else None,
                            follower_id=str(result.follower_id)
                            if result.follower_id is not None
                            else None,
                            kind=result.kind,
                        )
                        pass
                self._policy.on_job_finished(decision.job, False)
                self._queue.task_done()
                continue
            exec_task = asyncio.create_task(executor.execute(decision.job, pool=pool.name))
            self._inflight[decision.job.id] = exec_task
            if self._take_cancelled(decision.job.id):
                exec_task.cancel()
            try:
                result = await exec_task
                ok = result.ok
            except asyncio.CancelledError:
                cancelled = True
            except Exception as exc:  # noqa: BLE001 - keep scheduler running
                exec_exc = exc
                exec_tb = traceback.format_exc()
                ok = False
                error = str(exc)
                logger.exception(
                    "Job execution failed",
                    job_id=str(decision.job.id),
                    group_id=str(decision.job.group_id)
                    if decision.job.group_id is not None
                    else None,
                    follower_id=str(decision.job.follower_id)
                    if decision.job.follower_id is not None
                    else None,
                    pool=pool.name,
                    kind=decision.kind,
                )
            finally:
                self._inflight.pop(decision.job.id, None)
                self._policy.on_job_finished(decision.job, ok)

            if cancelled:
                self._cancelled_job_ids.pop(decision.job.id, None)
                error = error or "cancelled"
                result = JobResult(
                    job_id=decision.job.id,
                    kind=decision.kind,
                    ok=False,
                    output=None,
                    error=error,
                    group_id=decision.job.group_id,
                    follower_id=decision.job.follower_id,
                )

            if result is None:
                result = JobResult(
                    job_id=decision.job.id,
                    kind=decision.kind,
                    ok=False,
                    output=None,
                    error=error or "executor failed",
                    group_id=decision.job.group_id,
                    follower_id=decision.job.follower_id,
                )
            else:
                if result.error and error is None:
                    error = str(result.error)
                if (result.group_id is None and decision.job.group_id is not None) or (
                    result.follower_id is None and decision.job.follower_id is not None
                ):
                    result = JobResult(
                        job_id=result.job_id,
                        kind=result.kind,
                        ok=result.ok,
                        output=result.output,
                        error=result.error,
                        group_id=result.group_id or decision.job.group_id,
                        follower_id=result.follower_id or decision.job.follower_id,
                        meta=result.meta,
                    )
            result = self._merge_retry_meta(result, attempt, original_job_id)

            ignored_reason = None
            meta = result.meta if isinstance(result.meta, Mapping) else {}
            if meta.get("ignored"):
                ignored_reason = meta.get("ignore_reason") or "group_finalized"
            if ignored_reason:
                original = None
                if isinstance(meta, Mapping):
                    original = meta.get("original_job_id")
                self._timings.finish(decision.job.id)
                self._dec_inflight(decision.kind, decision.lane)
                await self._emit_job_ignored(
                    decision.job,
                    reason=str(ignored_reason),
                    group_state="done",
                    lane=decision.lane,
                    pool=pool.name,
                    kind=decision.kind,
                    original_job_id=str(original) if original is not None else None,
                )
                if self._result_sink is not None:
                    try:
                        await self._result_sink.handle(result)
                    except Exception:
                        # Result sink errors should not break scheduling.
                        self._result_sink_errors += 1
                        logger.exception(
                            "Result sink error",
                            job_id=str(result.job_id),
                            group_id=str(result.group_id) if result.group_id is not None else None,
                            follower_id=str(result.follower_id)
                            if result.follower_id is not None
                            else None,
                            kind=result.kind,
                        )
                        pass
                self._queue.task_done()
                continue

            if cancelled:
                self._counts["cancelled"] += 1
                self._timings.finish(decision.job.id)
                self._dec_inflight(decision.kind, decision.lane)
                cancel_reason = self._consume_cancel_reason(decision.job.id) or "cancelled_inflight"
                await self._emit_job_cancelled(
                    decision.job,
                    reason=cancel_reason,
                    phase="inflight",
                    lane=decision.lane,
                    pool=pool.name,
                    kind=decision.kind,
                )
                if self._result_sink is not None:
                    try:
                        await self._result_sink.handle(result)
                    except Exception:
                        # Result sink errors should not break scheduling.
                        self._result_sink_errors += 1
                        logger.exception(
                            "Result sink error",
                            job_id=str(result.job_id),
                            group_id=str(result.group_id) if result.group_id is not None else None,
                            follower_id=str(result.follower_id)
                            if result.follower_id is not None
                            else None,
                            kind=result.kind,
                        )
                        pass
                self._queue.task_done()
                continue

            resubmitted_action = meta.get("result_handler_action") == "resubmit"
            if resubmitted_action:
                self._counts["requeued"] += 1
                self._counts["resubmitted"] += 1
                self._timings.finish(decision.job.id)
                self._dec_inflight(decision.kind, decision.lane)
                await self._emit_result_handler_events(
                    result,
                    job=decision.job,
                    lane=decision.lane,
                    pool=pool.name,
                    kind=decision.kind,
                )
                await self._release_result_handler_resubmits(result)
                if self._result_sink is not None:
                    try:
                        await self._result_sink.handle(result)
                    except Exception:
                        # Result sink errors should not break scheduling.
                        self._result_sink_errors += 1
                        logger.exception(
                            "Result sink error",
                            job_id=str(result.job_id),
                            group_id=str(result.group_id) if result.group_id is not None else None,
                            follower_id=str(result.follower_id)
                            if result.follower_id is not None
                            else None,
                            kind=result.kind,
                        )
                        pass
                self._queue.task_done()
                continue

            if ok:
                self._counts["finished"] += 1
                exec_duration_s, queue_wait_s = self._timings.finish(decision.job.id)
                self._dec_inflight(decision.kind, decision.lane)
                session_id = None
                if result.meta is not None:
                    session_id = result.meta.get("session_id")
                payload = {
                    "attempt": attempt,
                    "original_job_id": original_job_id,
                    **({"session_id": str(session_id)} if session_id else {}),
                }
                if exec_duration_s is not None:
                    payload["exec_duration_s"] = exec_duration_s
                if queue_wait_s is not None:
                    payload["queue_wait_s"] = queue_wait_s
                trace_context = _extract_trace_context(result.meta)
                if trace_context is not None:
                    payload["trace_context"] = trace_context
                payload = _payload_with_lane(payload, decision.job, decision.lane)
                await self._emit(
                    type="job_succeeded",
                    job_id=str(decision.job.id),
                    group_id=str(decision.job.group_id) if decision.job.group_id is not None else None,
                    follower_id=str(decision.job.follower_id) if decision.job.follower_id is not None else None,
                    pool=pool.name,
                    kind=decision.kind,
                    payload=payload,
                )
            else:
                self._counts["failed"] += 1
                exec_duration_s, queue_wait_s = self._timings.finish(decision.job.id)
                self._dec_inflight(decision.kind, decision.lane)
                tenacity_attempts = None
                if result.meta is not None:
                    tenacity_attempts = result.meta.get("tenacity_attempts")
                invoke_kwargs = _extract_invoke_kwargs(decision.job)
                session_id = None
                if result.meta is not None:
                    session_id = result.meta.get("session_id")
                payload = {
                    "error": error,
                    "attempt": attempt,
                    "original_job_id": original_job_id,
                }
                if tenacity_attempts is not None:
                    payload["tenacity_attempts"] = tenacity_attempts
                if session_id:
                    payload["session_id"] = str(session_id)
                if invoke_kwargs is not None:
                    payload["invoke_kwargs"] = invoke_kwargs
                if exec_duration_s is not None:
                    payload["exec_duration_s"] = exec_duration_s
                if queue_wait_s is not None:
                    payload["queue_wait_s"] = queue_wait_s
                payload["error_info"] = build_error_info(
                    exec_exc or error,
                    message=error,
                    category="job_failed",
                    session_id=str(session_id) if session_id else None,
                    raw_error=exec_tb,
                    policy=self._error_payload_policy,
                )
                trace_context = _extract_trace_context(result.meta)
                if trace_context is not None:
                    payload["trace_context"] = trace_context
                payload = _payload_with_lane(payload, decision.job, decision.lane)
                await self._emit(
                    type="job_failed",
                    job_id=str(decision.job.id),
                    group_id=str(decision.job.group_id) if decision.job.group_id is not None else None,
                    follower_id=str(decision.job.follower_id) if decision.job.follower_id is not None else None,
                    pool=pool.name,
                    kind=decision.kind,
                    payload=payload,
                )

            await self._emit_result_handler_events(
                result,
                job=decision.job,
                lane=decision.lane,
                pool=pool.name,
                kind=decision.kind,
            )
            await self._release_result_handler_resubmits(result)

            if self._result_sink is not None:
                try:
                    await self._result_sink.handle(result)
                except Exception:
                    # Result sink errors should not break scheduling.
                    self._result_sink_errors += 1
                    logger.exception(
                        "Result sink error",
                        job_id=str(result.job_id),
                        group_id=str(result.group_id) if result.group_id is not None else None,
                        follower_id=str(result.follower_id)
                        if result.follower_id is not None
                        else None,
                        kind=result.kind,
                    )
                    pass

            self._queue.task_done()

    async def _select_job(
        self,
        item: _QueueItem,
        preferred: set[str],
    ) -> JobSelectionDecision:
        kind = item.kind
        self._dec_pending(kind, item.lane)
        lane_inflight = self._inflight_by_lane.get(item.lane, 0)
        lane_pending = self._pending_by_lane.get(item.lane, 0) + 1
        pending_other_lanes = self._pending_other_lanes(item.lane)
        lane_target = self._compute_lane_target(item.lane, lane_pending, lane_inflight)

        if (
            lane_target is not None
            and lane_inflight >= lane_target
            and pending_other_lanes > 0
            and item.deferrals < self._max_deferrals
        ):
            requeued = _QueueItem(
                job=item.job,
                kind=item.kind,
                lane=item.lane,
                deferrals=item.deferrals + 1,
            )
            if self._try_requeue(requeued):
                self._counts["requeued"] += 1
                await self._emit(
                    type="job_requeued",
                    job_id=str(item.job.id),
                    group_id=str(item.job.group_id) if item.job.group_id is not None else None,
                    follower_id=str(item.job.follower_id) if item.job.follower_id is not None else None,
                    kind=kind,
                    payload=_payload_with_lane(
                        {
                            "reason": "lane_balance_deferral",
                            "lane": item.lane,
                            "lane_target": lane_target,
                            "lane_inflight": lane_inflight,
                            "pending_other_lanes": pending_other_lanes,
                            "deferrals": requeued.deferrals,
                            "max_deferrals": self._max_deferrals,
                        },
                        item.job,
                        item.lane,
                    ),
                )
                self._queue.task_done()
                await asyncio.sleep(0)
                return JobSelectionDecision(
                    job=None,
                    kind=kind,
                    lane=item.lane,
                    stolen=False,
                    preferred_pending=0,
                    deferrals=requeued.deferrals,
                )
            await self._emit(
                type="job_requeue_dropped",
                job_id=str(item.job.id),
                group_id=str(item.job.group_id) if item.job.group_id is not None else None,
                follower_id=str(item.job.follower_id) if item.job.follower_id is not None else None,
                kind=kind,
                payload=_payload_with_lane(
                    {
                        "reason": "queue_full",
                        "queue_size": self._queue.qsize(),
                        "queue_maxsize": self._queue.maxsize,
                        "deferrals": requeued.deferrals,
                    },
                    item.job,
                    item.lane,
                ),
            )

        if kind in preferred:
            return JobSelectionDecision(
                job=item.job,
                kind=kind,
                lane=item.lane,
                stolen=False,
                preferred_pending=0,
                deferrals=item.deferrals,
            )

        preferred_pending = self._pending_count(preferred)
        if preferred_pending > 0 and item.deferrals < self._max_deferrals:
            requeued = _QueueItem(
                job=item.job,
                kind=item.kind,
                lane=item.lane,
                deferrals=item.deferrals + 1,
            )
            if self._try_requeue(requeued):
                self._counts["requeued"] += 1
                await self._emit(
                    type="job_requeued",
                    job_id=str(item.job.id),
                    group_id=str(item.job.group_id) if item.job.group_id is not None else None,
                    follower_id=str(item.job.follower_id) if item.job.follower_id is not None else None,
                    kind=kind,
                    payload=_payload_with_lane(
                        {
                            "reason": "work_steal_deferral",
                            "lane": item.lane,
                            "preferred_pending": preferred_pending,
                            "deferrals": requeued.deferrals,
                            "max_deferrals": self._max_deferrals,
                        },
                        item.job,
                        item.lane,
                    ),
                )
                self._queue.task_done()
                await asyncio.sleep(0)
                return JobSelectionDecision(
                    job=None,
                    kind=kind,
                    lane=item.lane,
                    stolen=False,
                    preferred_pending=preferred_pending,
                    deferrals=requeued.deferrals,
                )
            await self._emit(
                type="job_requeue_dropped",
                job_id=str(item.job.id),
                group_id=str(item.job.group_id) if item.job.group_id is not None else None,
                follower_id=str(item.job.follower_id) if item.job.follower_id is not None else None,
                kind=kind,
                payload=_payload_with_lane(
                    {
                        "reason": "queue_full",
                        "queue_size": self._queue.qsize(),
                        "queue_maxsize": self._queue.maxsize,
                        "deferrals": requeued.deferrals,
                    },
                    item.job,
                    item.lane,
                ),
            )

        return JobSelectionDecision(
            job=item.job,
            kind=kind,
            lane=item.lane,
            stolen=True,
            preferred_pending=preferred_pending,
            deferrals=item.deferrals,
        )

    def _pending_count(self, preferred: set[str]) -> int:
        return sum(self._pending_by_kind.get(kind, 0) for kind in preferred)

    def _pending_other_lanes(self, lane: str) -> int:
        return sum(
            count for lane_name, count in self._pending_by_lane.items() if lane_name != lane
        )

    def _lane_config_for(
        self, lane: str, snapshot: _LaneConfigSnapshot | None = None
    ) -> LaneConfig:
        lane_snapshot = snapshot or self._lane_snapshot
        return lane_snapshot.lane_configs.get(lane, lane_snapshot.default_config)

    def _compute_lane_target(self, lane: str, pending: int, inflight: int) -> int | None:
        total_workers = self._worker_count()
        if total_workers <= 0:
            return None
        lane_snapshot = self._lane_snapshot
        active_lanes = {
            lane_name
            for lane_name, lane_pending in self._pending_by_lane.items()
            if lane_pending > 0 or self._inflight_by_lane.get(lane_name, 0) > 0
        }
        if pending > 0 or inflight > 0:
            active_lanes.add(lane)
        if not active_lanes:
            return None
        weight_sum = sum(
            self._lane_config_for(lane_name, lane_snapshot).weight for lane_name in active_lanes
        )
        if weight_sum <= 0:
            return None
        base_targets: dict[str, int] = {}
        remainders: list[tuple[float, str]] = []
        total_base = 0
        for lane_name in active_lanes:
            config = self._lane_config_for(lane_name, lane_snapshot)
            share = config.weight / weight_sum * total_workers
            base = math.floor(share)
            remainder = share - base
            base_targets[lane_name] = int(base)
            remainders.append((remainder, lane_name))
            total_base += base
        remaining = max(0, total_workers - total_base)
        remainders.sort(key=lambda item: (-item[0], item[1]))
        extras: dict[str, int] = {lane_name: 0 for lane_name in active_lanes}
        for remainder, lane_name in remainders[:remaining]:
            extras[lane_name] += 1
        targets: dict[str, int] = {}
        for lane_name in active_lanes:
            lane_pending = pending if lane_name == lane else self._pending_by_lane.get(lane_name, 0)
            target = base_targets[lane_name] + extras.get(lane_name, 0)
            if lane_pending > 0:
                target = max(1, target)
            else:
                target = 0
            config = self._lane_config_for(lane_name, lane_snapshot)
            if config.max_inflight is not None:
                target = min(target, config.max_inflight)
            targets[lane_name] = target
        return targets.get(lane)

    def _try_requeue(self, item: _QueueItem) -> bool:
        try:
            self._queue.put_nowait(item)
        except asyncio.QueueFull:
            logger.debug(
                "Scheduler queue full; dropping requeue attempt",
                kind=item.kind,
                deferrals=item.deferrals,
                queue_maxsize=self._queue.maxsize,
                queue_size=self._queue.qsize(),
            )
            return False
        self._inc_pending(item.kind, item.lane)
        return True

    def _inc_pending(self, kind: str, lane: str | None) -> None:
        self._pending_by_kind[kind] = self._pending_by_kind.get(kind, 0) + 1
        if lane is not None:
            self._pending_by_lane[lane] = self._pending_by_lane.get(lane, 0) + 1

    def _dec_pending(self, kind: str, lane: str | None) -> None:
        self._pending_by_kind[kind] = max(0, self._pending_by_kind.get(kind, 1) - 1)
        if lane is not None:
            self._pending_by_lane[lane] = max(0, self._pending_by_lane.get(lane, 1) - 1)

    def _inc_inflight(self, kind: str | None, lane: str | None) -> None:
        if kind is None:
            return
        self._inflight_by_kind[kind] = self._inflight_by_kind.get(kind, 0) + 1
        if lane is not None:
            self._inflight_by_lane[lane] = self._inflight_by_lane.get(lane, 0) + 1

    def _dec_inflight(self, kind: str | None, lane: str | None) -> None:
        if kind is None:
            return
        self._inflight_by_kind[kind] = max(0, self._inflight_by_kind.get(kind, 1) - 1)
        if lane is not None:
            self._inflight_by_lane[lane] = max(0, self._inflight_by_lane.get(lane, 1) - 1)

    def _worker_count(self) -> int:
        return sum(pool.workers for pool in self._pools)

    def _clear_cancellations(self) -> None:
        self._cancelled_job_ids.clear()
        self._cancelled_job_tombstones.clear()
        self._cancelled_job_reasons.clear()

    def _take_cancelled(self, job_id: JobId) -> bool:
        if job_id in self._cancelled_job_tombstones:
            self._cancelled_job_ids.pop(job_id, None)
            return True
        return False

    def _consume_cancel_reason(self, job_id: JobId) -> str | None:
        return self._cancelled_job_reasons.pop(job_id, None)

    @staticmethod
    def _normalize_pool(pool: PoolConfig) -> PoolConfig:
        if pool.workers <= 0:
            raise ValueError("Pool workers must be > 0")
        return PoolConfig(
            name=pool.name,
            preferred_kinds=tuple(pool.preferred_kinds),
            workers=pool.workers,
        )

    @staticmethod
    def _resolve_retry_meta(job: Job) -> tuple[int, str]:
        attempt = job.attempt if job.attempt is not None and job.attempt > 0 else 1
        original_job_id = job.original_job_id or job.id
        return attempt, str(original_job_id)

    @staticmethod
    def _merge_retry_meta(result: JobResult, attempt: int, original_job_id: str) -> JobResult:
        meta = dict(result.meta) if result.meta else {}
        updated = False
        if "attempt" not in meta:
            meta["attempt"] = attempt
            updated = True
        if "original_job_id" not in meta:
            meta["original_job_id"] = original_job_id
            updated = True
        if not updated:
            return result
        return JobResult(
            job_id=result.job_id,
            kind=result.kind,
            ok=result.ok,
            output=result.output,
            error=result.error,
            group_id=result.group_id,
            follower_id=result.follower_id,
            meta=meta,
        )

class _QueueWorkSource:
    def __init__(self, queue: asyncio.Queue[Job | None]) -> None:
        self._queue = queue

    async def stream_jobs(self) -> AsyncIterator[Job]:
        """Yield jobs from an internal queue until a None sentinel is received."""
        while True:
            item = await self._queue.get()
            if item is None:
                return
            yield item


class SchedulerSession:
    def __init__(self, scheduler: WorkStealingScheduler, executor: TaggedExecutor) -> None:
        self._scheduler = scheduler
        self._executor = executor
        self._queue: asyncio.Queue[Job | None] = asyncio.Queue()
        self._task: asyncio.Task[WorkStealingReport] | None = None
        self._closed = False

    async def __aenter__(self) -> "SchedulerSession":
        source = _QueueWorkSource(self._queue)
        self._task = asyncio.create_task(self._scheduler.run(source, self._executor))
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def submit(self, job: Job) -> None:
        if self._closed:
            raise RuntimeError("Scheduler session is closed")
        await self._queue.put(job)

    async def close(self) -> WorkStealingReport:
        if self._closed:
            if self._task is None:
                raise RuntimeError("Scheduler session not started")
            return await self._task
        self._closed = True
        await self._queue.put(None)
        if self._task is None:
            raise RuntimeError("Scheduler session not started")
        return await self._task
