"""Group lifecycle controller (group-only)."""

from __future__ import annotations

import asyncio
import inspect
import time
from collections import deque
from dataclasses import dataclass, replace as dc_replace
from types import MappingProxyType
from typing import Any, Awaitable, Callable, Iterable, Literal, Mapping

import structlog

from acty_core.cache.handle import CacheHandle
from acty_core.cache.registry import CacheRegistry
from acty_core.core.types import FollowerId, GroupId, Job, JobId
from acty_core.events.bus import EventBus
from acty_core.events.payloads import (
    ErrorPayloadPolicy,
    build_error_info,
    extract_job_context,
    sanitize_for_event,
)
from acty_core.lifecycle.burst import BurstController, BurstStatus
from acty_core.lifecycle.dispatch import FollowerDispatchPolicy
from acty_core.lifecycle.groups import (
    FollowersStartMode,
    GroupLifecycleState,
    GroupSpec,
    GroupState,
    GroupTaskKind,
    PendingFollower,
)
from acty_core.lifecycle.failure import (
    FollowerFailurePolicy,
    FollowerRetryCallback,
    PrimerFailurePolicy,
    PrimerRetryCallback,
)

logger = structlog.get_logger(__name__)

GroupCompletionCallback = Callable[[str, bool], Awaitable[None] | None]


@dataclass(frozen=True)
class GroupStats:
    groups_by_state: dict[str, int]
    warm_tasks: int


@dataclass(frozen=True)
class GroupTask:
    kind: GroupTaskKind
    group_id: str
    payload: Mapping[str, Any]
    job_id: JobId | None = None
    follower_id: FollowerId | None = None
    attempt: int | None = None
    original_job_id: JobId | None = None
    exec_context: Any | None = None
    result_handler_attempt: int | None = None
    context_policy: Literal[
        "inherit",
        "drop_cache",
        "drop_group",
        "drop_all",
        "override",
    ] | None = None
    context_override: Mapping[str, Any] | None = None


class GroupLifecycleController:
    """Manage primer/follower transitions and warm delay for groups.

    This controller is a WorkSource: `stream_jobs()` yields Jobs for the scheduler.
    """

    def __init__(
        self,
        *,
        event_bus: EventBus | None = None,
        follower_dispatch_policy: FollowerDispatchPolicy | None = None,
        cache_registry: CacheRegistry | None = None,
        burst_controller: BurstController | None = None,
        primer_failure_policy: PrimerFailurePolicy = PrimerFailurePolicy.FAIL_GROUP,
        follower_failure_policy: FollowerFailurePolicy = FollowerFailurePolicy.FAIL_GROUP,
        primer_retry_callback: PrimerRetryCallback | None = None,
        follower_retry_callback: FollowerRetryCallback | None = None,
        error_payload_policy: ErrorPayloadPolicy | None = None,
        on_job_enqueued: Callable[[JobId, JobId], None] | None = None,
        on_group_completed: GroupCompletionCallback | None = None,
    ) -> None:
        self._event_bus = event_bus
        self._cache_registry = cache_registry
        self._burst_controller = burst_controller
        self._on_job_enqueued = on_job_enqueued
        self._groups: dict[str, GroupLifecycleState] = {}
        self._warm_tasks: dict[str, asyncio.Task[None]] = {}
        self._done_events: dict[str, asyncio.Event] = {}
        self._completed: set[str] = set()
        self._completed_cache_handles: dict[str, CacheHandle] = {}
        self._follower_rr: deque[str] = deque()
        self._queue: asyncio.Queue[Job | None] = asyncio.Queue()
        self._cancelled: set[str] = set()
        self._counter = 0
        self._closed = False
        self._follower_dispatch_policy = (
            follower_dispatch_policy or FollowerDispatchPolicy(mode="serial")
        )
        self._primer_failure_policy = primer_failure_policy
        self._follower_failure_policy = follower_failure_policy
        self._primer_retry_callback = primer_retry_callback
        self._follower_retry_callback = follower_retry_callback
        self._primer_attempts: dict[str, int] = {}
        self._follower_attempts: dict[str, dict[str, int]] = {}
        self._job_original_ids: dict[JobId, JobId] = {}
        self._result_handler_attempts: dict[JobId, int] = {}
        self._pending_result_handler_tasks: dict[JobId, list[GroupTask]] = {}
        self._on_group_completed = on_group_completed
        self._error_payload_policy = error_payload_policy or ErrorPayloadPolicy()
        self._lock = asyncio.Lock()

    @property
    def run_id(self) -> str | None:
        if self._event_bus is None:
            return None
        return self._event_bus.run_id

    def reserve_job_id(self, group_id: str, kind: GroupTaskKind) -> JobId:
        return self._next_job_id(group_id, kind)

    async def stream_jobs(self):
        """Yield scheduled jobs until the controller is closed (None sentinel)."""
        while True:
            item = await self._queue.get()
            if item is None:
                return
            yield item

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        tasks = list(self._warm_tasks.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._warm_tasks.clear()
        await self._queue.put(None)

    async def add_group(
        self,
        spec: GroupSpec,
        *,
        primer_job_id: JobId | None = None,
        primer_job_id_factory: Callable[[], JobId] | None = None,
    ) -> JobId | None:
        self._validate_spec(spec)
        if primer_job_id is not None and primer_job_id_factory is not None:
            raise ValueError("Provide either primer_job_id or primer_job_id_factory, not both.")
        if spec.defer_primer and (primer_job_id is not None or primer_job_id_factory is not None):
            raise ValueError("defer_primer groups cannot supply primer job ids")

        cache_handle = None
        cache_hit: bool | None = None
        cache_created: bool | None = None
        if not spec.defer_primer and self._cache_registry is not None:
            cache_group_id = spec.cache_group_id or spec.group_id
            primer_content = self._resolve_primer_content(spec)
            cache_meta = self._build_cache_meta(spec.group_context)
            cache_handle, created = await self._cache_registry.get_or_create_with_status(
                cache_group_id,
                primer_content,
                spec.cache_context,
                meta=cache_meta,
            )
            cache_hit = not created
            cache_created = created

        async with self._lock:
            if spec.group_id in self._groups:
                raise ValueError(f"group already exists: {spec.group_id}")
            self._completed.discard(spec.group_id)
            self._cancelled.discard(spec.group_id)
            self._completed_cache_handles.pop(spec.group_id, None)
            state = GroupLifecycleState(spec=spec)
            state.closed = spec.followers_total is not None
            state.cache_handle = cache_handle
            state.cache_hit = cache_hit
            state.cache_created = cache_created
            if not spec.defer_primer:
                state.primer_enqueued = True
            self._groups[spec.group_id] = state
            self._done_events[spec.group_id] = asyncio.Event()

        await self._emit(
            type="group_activated",
            group_id=spec.group_id,
        )
        if spec.defer_primer:
            return None
        if cache_hit and not spec.run_primer_on_cache_hit:
            await self._start_warm_delay(spec.group_id)
            return None
        if primer_job_id is None and primer_job_id_factory is not None:
            primer_job_id = primer_job_id_factory()
        return await self._enqueue_task(
            GroupTask(
                kind=GroupTaskKind.PRIMER,
                group_id=spec.group_id,
                payload=spec.payload,
                job_id=primer_job_id,
            )
        )

    async def add_followers(
        self,
        group_id: str,
        items: Iterable[Mapping[str, Any]],
        *,
        job_ids: Iterable[JobId] | None = None,
        follower_ids: Iterable[FollowerId | str | None] | None = None,
        attempts: Iterable[int] | None = None,
        original_job_ids: Iterable[JobId | None] | None = None,
        exec_contexts: Iterable[Any | None] | None = None,
    ) -> list[JobId]:
        payloads = list(items)
        if not payloads:
            return []
        ids = list(job_ids) if job_ids is not None else []
        follower_ids_list = list(follower_ids) if follower_ids is not None else []
        attempt_list = list(attempts) if attempts is not None else []
        original_ids_list = list(original_job_ids) if original_job_ids is not None else []
        exec_context_list = list(exec_contexts) if exec_contexts is not None else []
        if ids and len(ids) != len(payloads):
            raise ValueError("job_ids length must match items length")
        if follower_ids_list and len(follower_ids_list) != len(payloads):
            raise ValueError("follower_ids length must match items length")
        if attempt_list and len(attempt_list) != len(payloads):
            raise ValueError("attempts length must match items length")
        if original_ids_list and len(original_ids_list) != len(payloads):
            raise ValueError("original_job_ids length must match items length")
        if exec_context_list and len(exec_context_list) != len(payloads):
            raise ValueError("exec_contexts length must match items length")
        if not follower_ids_list:
            follower_ids_list = [None] * len(payloads)
        if not ids:
            ids = [self._next_job_id(group_id, GroupTaskKind.FOLLOWER) for _ in payloads]
        if not attempt_list:
            attempt_list = [1] * len(payloads)
        if not original_ids_list:
            original_ids_list = list(ids)
        if not exec_context_list:
            exec_context_list = [None] * len(payloads)

        enqueue_tasks: list[GroupTask] = []
        should_fill = False
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                missing = True
            else:
                missing = False
            if not missing:
                if state.state is GroupState.DONE:
                    raise ValueError(f"group already done: {group_id}")
                if state.spec.followers_total is not None:
                    raise ValueError(f"cannot add followers to finite group: {group_id}")
                if state.closed:
                    raise ValueError(f"group is closed: {group_id}")
                state.pending_followers.extend(
                    PendingFollower(
                        job_id=job_id,
                        payload=payload,
                        follower_id=follower_id,
                        attempt=attempt,
                        original_job_id=original_job_id,
                        exec_context=exec_context,
                    )
                    for job_id, payload, follower_id, attempt, original_job_id, exec_context in zip(
                        ids,
                        payloads,
                        follower_ids_list,
                        attempt_list,
                        original_ids_list,
                        exec_context_list,
                    )
                )
                state.job_ids.update(ids)

                if state.state is GroupState.FOLLOWERS_READY:
                    if group_id not in self._follower_rr and state.pending_followers:
                        self._follower_rr.append(group_id)
                    if self._dispatch_is_eager():
                        enqueue_tasks = self._collect_eager_tasks(state)
                    elif self._dispatch_is_serial():
                        if (state.followers_enqueued - state.followers_done) == 0:
                            enqueue_task = self._next_follower_task(state)
                            if enqueue_task is not None:
                                state.followers_enqueued += 1
                                enqueue_tasks.append(enqueue_task)
                    else:
                        should_fill = True

        if missing:
            await self._emit_group_action_ignored(group_id, "add_followers")
            raise ValueError(f"unknown group: {group_id}")

        for task in enqueue_tasks:
            await self._enqueue_task(task)
        if should_fill:
            await self._fill_followers()
        return ids

    async def submit_primer(
        self,
        group_id: str,
        payload: Mapping[str, Any],
        *,
        job_id: JobId | None = None,
        job_id_factory: Callable[[], JobId] | None = None,
        cache_group_id: str | None = None,
        cache_context: Mapping[str, Any] | None = None,
        exec_context: Any | None = None,
    ) -> JobId | None:
        if job_id is not None and job_id_factory is not None:
            raise ValueError("Provide either job_id or job_id_factory, not both.")
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                missing = True
            else:
                missing = False
                if state.state is not GroupState.PRIMER_READY:
                    raise ValueError(f"primer not ready for group {group_id}: {state.state}")
                if state.primer_enqueued:
                    raise ValueError(f"primer already enqueued for group {group_id}")
                state.primer_enqueued = True
                if exec_context is not None:
                    state.spec = dc_replace(state.spec, exec_context=exec_context)
                run_primer_on_cache_hit = state.spec.run_primer_on_cache_hit

        if missing:
            await self._emit_group_action_ignored(group_id, "submit_primer")
            raise ValueError(f"unknown group: {group_id}")

        cache_handle = None
        cache_hit: bool | None = None
        cache_created: bool | None = None
        if self._cache_registry is not None:
            cache_group_id = cache_group_id or state.spec.cache_group_id or group_id
            cache_context = cache_context or state.spec.cache_context
            cache_meta = self._build_cache_meta(state.spec.group_context)
            cache_handle, created = await self._cache_registry.get_or_create_with_status(
                cache_group_id,
                payload,
                cache_context,
                meta=cache_meta,
            )
            cache_hit = not created
            cache_created = created

        if cache_handle is not None:
            async with self._lock:
                state = self._groups.get(group_id)
                if state is not None:
                    state.cache_handle = cache_handle
                    state.cache_hit = cache_hit
                    state.cache_created = cache_created

        if cache_hit and not run_primer_on_cache_hit:
            await self._start_warm_delay(group_id)
            return None

        if job_id is None and job_id_factory is not None:
            job_id = job_id_factory()
        return await self._enqueue_task(
            GroupTask(
                kind=GroupTaskKind.PRIMER,
                group_id=group_id,
                payload=payload,
                job_id=job_id,
                exec_context=exec_context,
            )
        )

    async def close_group(self, group_id: str) -> None:
        finalize = False
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                missing = True
                completed = group_id in self._completed
            else:
                missing = False
                completed = False
                if state.state is GroupState.DONE:
                    return
                state.closed = True
                if state.spec.followers_total is None and state.state is GroupState.FOLLOWERS_READY:
                    outstanding = state.followers_enqueued - state.followers_done
                    if outstanding == 0 and not state.pending_followers:
                        state.state = GroupState.DONE
                        finalize = True
                if (
                    state.spec.followers_total is None
                    and state.state is GroupState.PRIMER_READY
                    and not state.primer_enqueued
                    and not state.pending_followers
                ):
                    state.state = GroupState.DONE
                    finalize = True

        if missing:
            await self._emit_group_action_ignored(group_id, "close_group")
            if completed:
                return
            raise ValueError(f"unknown group: {group_id}")

        if finalize:
            await self._finalize_group(group_id, ok=True, reason=None)

    async def set_follower_dispatch_policy(self, policy: FollowerDispatchPolicy) -> None:
        changed = policy != self._follower_dispatch_policy
        self._follower_dispatch_policy = policy
        if not changed:
            return
        if self._dispatch_is_target():
            await self._fill_followers()
        elif self._dispatch_is_eager():
            await self._enqueue_eager_followers()

    async def update_burst(self, *, runnable: int, base_cap: int) -> BurstStatus:
        if self._burst_controller is None:
            raise RuntimeError("burst_controller is not configured")
        status = await self._burst_controller.update(runnable=runnable, base_cap=base_cap)
        policy = self._follower_dispatch_policy
        if policy.mode == "target":
            await self.set_follower_dispatch_policy(
                dc_replace(policy, target_total=status.cap)
            )
        return status

    async def get_cache_handle(self, group_id: str) -> CacheHandle | None:
        async with self._lock:
            state = self._groups.get(group_id)
            if state is not None:
                return state.cache_handle
            cached = self._completed_cache_handles.get(group_id)
            completed = group_id in self._completed
            cache_registry = self._cache_registry
        if completed:
            if cached is not None:
                return cached
            if cache_registry is not None:
                handle = await cache_registry.get(group_id)
                if handle is not None:
                    return handle
            return None
        await self._emit_group_action_ignored(group_id, "get_cache_handle")
        raise ValueError(f"unknown group: {group_id}")

    async def attach_cache_provider_ref(
        self,
        group_id: str,
        provider_ref: str,
        *,
        expected_fingerprint: str | None = None,
        expected_created_at: float | None = None,
        replace: bool = False,
    ) -> bool:
        if self._cache_registry is None:
            return False
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                missing = True
            else:
                missing = False
                handle = state.cache_handle
                cache_group_id = handle.group_id if handle is not None else state.spec.cache_group_id or group_id
        if missing:
            await self._emit_group_action_ignored(group_id, "attach_cache_provider_ref")
            raise ValueError(f"unknown group: {group_id}")
        if handle is None:
            return False
        if expected_fingerprint is None:
            expected_fingerprint = handle.fingerprint
        if expected_created_at is None:
            expected_created_at = handle.created_at
        if expected_fingerprint is None or expected_created_at is None:
            return False
        updated = await self._cache_registry.attach_provider_ref(
            cache_group_id,
            provider_ref,
            expected_fingerprint,
            expected_created_at,
            replace=replace,
        )
        if not updated:
            return False
        refreshed = await self._cache_registry.get(cache_group_id)
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                return False
            state.cache_handle = refreshed or dc_replace(handle, provider_ref=provider_ref)
        return True

    async def wait_group_done(self, group_id: str) -> None:
        async with self._lock:
            event = self._done_events.get(group_id)
            already_done = group_id in self._completed
        if event is None:
            if already_done:
                return
            await self._emit_group_action_ignored(group_id, "wait_group_done")
            raise ValueError(f"unknown group: {group_id}")
        await event.wait()

    async def has_primer(self, group_id: str) -> bool:
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                missing = True
            else:
                missing = False
                if state.state is not GroupState.PRIMER_READY:
                    return True
                return state.primer_enqueued
        if missing:
            await self._emit_group_action_ignored(group_id, "has_primer")
            raise ValueError(f"unknown group: {group_id}")

    async def list_group_ids(self) -> list[str]:
        async with self._lock:
            return list(self._groups.keys())

    async def is_group_completed(self, group_id: str) -> bool:
        async with self._lock:
            return group_id in self._completed

    async def get_group_status(
        self,
        group_id: str,
    ) -> Literal["active", "done", "cancelled", "missing"]:
        async with self._lock:
            if group_id in self._cancelled:
                return "cancelled"
            state = self._groups.get(group_id)
            if state is not None:
                if state.state is GroupState.DONE:
                    return "done"
                return "active"
            if group_id in self._completed:
                return "done"
            return "missing"

    async def get_stats(self) -> GroupStats:
        async with self._lock:
            counts = {
                GroupState.PRIMER_READY.name: 0,
                GroupState.PRIMER_INFLIGHT.name: 0,
                GroupState.WARM_DELAY.name: 0,
                GroupState.FOLLOWERS_READY.name: 0,
                GroupState.DONE.name: len(self._completed),
            }
            for state in self._groups.values():
                if state.state is GroupState.DONE:
                    continue
                counts[state.state.name] = counts.get(state.state.name, 0) + 1
            warm_tasks = len(self._warm_tasks)
        return GroupStats(groups_by_state=counts, warm_tasks=warm_tasks)

    async def cancel_group(self, group_id: str, *, reason: str | None = None) -> list[JobId]:
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                missing = True
            else:
                missing = False
                job_ids = list(state.job_ids)
                self._cancelled.add(group_id)
        if missing:
            await self._emit_group_action_ignored(group_id, "cancel_group")
            raise ValueError(f"unknown group: {group_id}")
        await self.mark_group_failed(group_id, reason=reason)
        return job_ids

    async def mark_primer_started(self, group_id: str) -> None:
        if await self._is_cancelled(group_id):
            return
        state = await self._require_state(
            group_id,
            GroupState.PRIMER_READY,
            action="mark_primer_started",
        )
        state.state = GroupState.PRIMER_INFLIGHT
        start_warm_delay = False
        if (
            state.spec.followers_start_mode is FollowersStartMode.AFTER_WARMUP
            and not state.warm_delay_started
        ):
            start_warm_delay = True
        if start_warm_delay:
            await self._begin_warm_delay(group_id, state)

    async def mark_primer_failed(
        self,
        group_id: str,
        error: Exception,
        *,
        payload: Mapping[str, Any] | None = None,
        job_id: JobId | None = None,
        exec_context: Any | None = None,
        extra_meta: Mapping[str, Any] | None = None,
    ) -> bool:
        if await self._is_cancelled(group_id):
            return False
        state = await self._require_state(
            group_id,
            GroupState.PRIMER_INFLIGHT,
            action="mark_primer_failed",
        )
        state.state = GroupState.PRIMER_READY
        state.primer_ok = False
        attempt = self._primer_attempts.get(group_id, 0) + 1
        self._primer_attempts[group_id] = attempt
        original_job_id = self._resolve_original_job_id(job_id)
        meta = {
            "job_id": str(job_id) if job_id is not None else None,
            "kind": GroupTaskKind.PRIMER.value,
            "attempt": attempt,
            "group_id": group_id,
        }
        if original_job_id is not None:
            meta["original_job_id"] = str(original_job_id)
        if extra_meta:
            for key, value in extra_meta.items():
                if key in meta or key == "payload":
                    continue
                meta[key] = value
        if payload is None:
            payload = state.spec.payload
        await self._emit(
            type="primer_failed",
            group_id=group_id,
            payload={
                "attempt": attempt,
                "error": str(error),
                "error_info": build_error_info(
                    error,
                    category="primer_failed",
                    policy=self._error_payload_policy,
                ),
            },
        )

        if self._primer_failure_policy is PrimerFailurePolicy.RETRY:
            if self._primer_retry_callback is None:
                raise RuntimeError("primer_failure_policy=RETRY requires primer_retry_callback")
            decision = await self._primer_retry_callback(group_id, attempt, error, payload, meta)
            if decision is None:
                logger.info(
                    "core_retry_skipped",
                    kind=GroupTaskKind.PRIMER.value,
                    group_id=group_id,
                    attempt=attempt,
                )
                await self._emit(
                    type="group_failed",
                    group_id=group_id,
                    payload=self._group_failed_payload(
                        reason="primer_failed",
                        failed_job_id=job_id,
                        failed_kind=GroupTaskKind.PRIMER.value,
                        failed_follower_id=None,
                    ),
                )
                await self._finalize_group(group_id, ok=False, reason="primer_failed")
                return False
            logger.info(
                "core_retry_scheduled",
                kind=GroupTaskKind.PRIMER.value,
                group_id=group_id,
                attempt=attempt,
                delay_s=decision.delay_s,
            )
            retry_payload = {
                "attempt": attempt,
                "delay_s": decision.delay_s,
                "error_type": error.__class__.__name__,
                "original_job_id": str(original_job_id) if original_job_id is not None else None,
                "source": "core",
            }
            trace_context = None
            if isinstance(extra_meta, Mapping):
                trace_context = extra_meta.get("trace_context")
            if trace_context is not None and "trace_context" not in retry_payload:
                retry_payload["trace_context"] = sanitize_for_event(trace_context)
            job_context = extract_job_context(payload, group_context=state.spec.group_context)
            if job_context is not None:
                retry_payload["job_context"] = job_context
            await self._emit(
                type="job_retrying",
                job_id=str(job_id) if job_id is not None else None,
                group_id=group_id,
                follower_id=None,
                kind=GroupTaskKind.PRIMER.value,
                payload=retry_payload,
            )
            await self._emit(
                type="primer_retrying",
                group_id=group_id,
                payload={"attempt": attempt, "delay_s": decision.delay_s},
            )
            await asyncio.sleep(decision.delay_s)
            await self._enqueue_task(
                GroupTask(
                    kind=GroupTaskKind.PRIMER,
                    group_id=group_id,
                    payload=decision.payload,
                    attempt=attempt + 1,
                    original_job_id=original_job_id,
                    exec_context=exec_context,
                )
            )
            return True

        if self._primer_failure_policy is PrimerFailurePolicy.RUN_FOLLOWERS_WITHOUT_PRIMER:
            # Make followers ready immediately.
            await self._cancel_warm_delay(group_id)
            enqueue_tasks: list[GroupTask] = []
            should_fill = False
            finalize = False
            async with self._lock:
                state = self._groups.get(group_id)
                if state is None:
                    missing = True
                else:
                    missing = False
                    state.primer_done = True
                    followers_total, enqueue_tasks, should_fill, finalize = self._prepare_followers_ready(
                        group_id,
                        state,
                    )
            if missing:
                await self._emit_group_action_ignored(group_id, "primer_failed_run_followers")
                raise ValueError(f"unknown group: {group_id}")
            await self._dispatch_followers_ready(
                group_id,
                followers_total,
                enqueue_tasks,
                should_fill,
                finalize,
            )
            return False

        if self._primer_failure_policy is PrimerFailurePolicy.SKIP_FOLLOWERS:
            await self._emit(
                type="group_failed",
                group_id=group_id,
                payload=self._group_failed_payload(
                    reason="primer_failed_skip_followers",
                    failed_job_id=job_id,
                    failed_kind=GroupTaskKind.PRIMER.value,
                    failed_follower_id=None,
                ),
            )
            await self._finalize_group(group_id, ok=False, reason="primer_failed_skip_followers")
            return False

        # FAIL_GROUP (default)
        await self._emit(
            type="group_failed",
            group_id=group_id,
            payload=self._group_failed_payload(
                reason="primer_failed",
                failed_job_id=job_id,
                failed_kind=GroupTaskKind.PRIMER.value,
                failed_follower_id=None,
            ),
        )
        await self._finalize_group(group_id, ok=False, reason="primer_failed")
        return False

    async def schedule_primer_resubmit(
        self,
        group_id: str,
        payload: Mapping[str, Any],
        *,
        job_id: JobId | None = None,
        original_job_id: JobId | None = None,
        attempt: int | None = None,
        result_handler_attempt: int | None = None,
        exec_context: Any | None = None,
        context_policy: Literal[
            "inherit",
            "drop_cache",
            "drop_group",
            "drop_all",
            "override",
        ]
        | None = None,
        context_override: Mapping[str, Any] | None = None,
        delay_s: float = 0.0,
        event_payload: Mapping[str, Any] | None = None,
        defer_enqueue: bool = True,
    ) -> JobId | None:
        if await self._is_cancelled(group_id):
            return None
        state = await self._require_state(
            group_id,
            GroupState.PRIMER_INFLIGHT,
            action="schedule_primer_resubmit",
        )
        state.state = GroupState.PRIMER_READY
        if attempt is None or attempt <= 0:
            attempt = 1
        if delay_s < 0:
            raise ValueError("delay_s must be >= 0")
        resolved_original = original_job_id or self._resolve_original_job_id(job_id) or job_id
        current_attempt = result_handler_attempt
        if current_attempt is None:
            if resolved_original is not None:
                current_attempt = self._result_handler_attempts.get(resolved_original, 1)
            else:
                current_attempt = 1
        current_attempt = max(1, current_attempt)
        next_attempt = current_attempt + 1
        retry_payload = {
            "attempt": attempt,
            "delay_s": delay_s,
            "original_job_id": str(resolved_original) if resolved_original is not None else None,
            "source": "result_handler",
            "result_handler_attempt": current_attempt,
        }
        if event_payload:
            for key, value in event_payload.items():
                if key not in retry_payload:
                    retry_payload[key] = value
        job_context = extract_job_context(payload, group_context=state.spec.group_context)
        if job_context is not None and "job_context" not in retry_payload:
            retry_payload["job_context"] = job_context
        await self._emit(
            type="job_retrying",
            job_id=str(job_id) if job_id is not None else None,
            group_id=group_id,
            follower_id=None,
            kind=GroupTaskKind.PRIMER.value,
            payload=retry_payload,
        )
        if delay_s:
            await asyncio.sleep(delay_s)
        task = GroupTask(
            kind=GroupTaskKind.PRIMER,
            group_id=group_id,
            payload=payload,
            attempt=attempt,
            original_job_id=resolved_original,
            exec_context=exec_context,
            result_handler_attempt=next_attempt,
            context_policy=context_policy,
            context_override=context_override,
        )
        if not defer_enqueue:
            return await self._enqueue_task(task)
        # Defer enqueue until the scheduler has emitted job_failed/job_result_handled
        # to preserve result-handler event ordering for resubmits.
        return await self._stage_result_handler_task(resolved_original, task)

    async def mark_follower_failed(
        self,
        group_id: str,
        error: Exception,
        *,
        payload: Mapping[str, Any] | None = None,
        job_id: JobId | None = None,
        follower_id: str | None = None,
        exec_context: Any | None = None,
        extra_meta: Mapping[str, Any] | None = None,
    ) -> bool:
        if await self._is_cancelled(group_id):
            return False
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                missing = True
            else:
                missing = False
                if state.state is GroupState.DONE:
                    return False
                if state.state is not GroupState.FOLLOWERS_READY:
                    raise ValueError(f"followers not ready for group {group_id}: {state.state}")
                if payload is None and state.spec.followers_total is not None:
                    payload = state.spec.payload
        if missing:
            await self._emit_group_action_ignored(group_id, "mark_follower_failed")
            raise ValueError(f"unknown group: {group_id}")
        state_spec = state.spec
        original_job_id = self._resolve_original_job_id(job_id)
        dep_id = follower_id or (str(original_job_id) if original_job_id is not None else "unknown")
        attempts = self._follower_attempts.setdefault(group_id, {})
        attempt = attempts.get(dep_id, 0) + 1
        attempts[dep_id] = attempt
        meta = {
            "job_id": str(job_id) if job_id is not None else None,
            "kind": GroupTaskKind.FOLLOWER.value,
            "attempt": attempt,
            "group_id": group_id,
            "follower_id": follower_id,
        }
        if original_job_id is not None:
            meta["original_job_id"] = str(original_job_id)
        if extra_meta:
            for key, value in extra_meta.items():
                if key in meta or key == "payload":
                    continue
                meta[key] = value

        await self._emit(
            type="follower_failed",
            group_id=group_id,
            payload={
                "attempt": attempt,
                "error": str(error),
                "follower_id": follower_id,
                "error_info": build_error_info(
                    error,
                    category="follower_failed",
                    policy=self._error_payload_policy,
                ),
            },
        )

        if self._follower_failure_policy is FollowerFailurePolicy.RETRY:
            if self._follower_retry_callback is None:
                raise RuntimeError("follower_failure_policy=RETRY requires follower_retry_callback")
            decision = await self._follower_retry_callback(
                group_id,
                attempt,
                error,
                payload,
                meta,
                follower_id,
            )
            if decision is None:
                logger.info(
                    "core_retry_skipped",
                    kind=GroupTaskKind.FOLLOWER.value,
                    group_id=group_id,
                    attempt=attempt,
                    follower_id=follower_id,
                )
                state.followers_done += 1
                state.followers_failed += 1
                await self._emit(
                    type="group_failed",
                    group_id=group_id,
                    payload=self._group_failed_payload(
                        reason="follower_failed",
                        failed_job_id=job_id,
                        failed_kind=GroupTaskKind.FOLLOWER.value,
                        failed_follower_id=follower_id,
                    ),
                )
                await self._finalize_group(group_id, ok=False, reason="follower_failed")
                return False
            logger.info(
                "core_retry_scheduled",
                kind=GroupTaskKind.FOLLOWER.value,
                group_id=group_id,
                attempt=attempt,
                follower_id=follower_id,
                delay_s=decision.delay_s,
            )
            retry_payload = {
                "attempt": attempt,
                "delay_s": decision.delay_s,
                "error_type": error.__class__.__name__,
                "original_job_id": str(original_job_id) if original_job_id is not None else None,
                "source": "core",
            }
            trace_context = None
            if isinstance(extra_meta, Mapping):
                trace_context = extra_meta.get("trace_context")
            if trace_context is not None and "trace_context" not in retry_payload:
                retry_payload["trace_context"] = sanitize_for_event(trace_context)
            job_context = extract_job_context(payload, group_context=state_spec.group_context)
            if job_context is not None:
                retry_payload["job_context"] = job_context
            await self._emit(
                type="job_retrying",
                job_id=str(job_id) if job_id is not None else None,
                group_id=group_id,
                follower_id=follower_id,
                kind=GroupTaskKind.FOLLOWER.value,
                payload=retry_payload,
            )
            await self._emit(
                type="follower_retrying",
                group_id=group_id,
                payload={"attempt": attempt, "delay_s": decision.delay_s, "follower_id": follower_id},
            )
            await asyncio.sleep(decision.delay_s)
            await self._enqueue_task(
                GroupTask(
                    kind=GroupTaskKind.FOLLOWER,
                    group_id=group_id,
                    payload=decision.payload,
                    follower_id=follower_id,
                    attempt=attempt + 1,
                    original_job_id=original_job_id,
                    exec_context=exec_context,
                )
            )
            return True

        if self._follower_failure_policy is FollowerFailurePolicy.COUNT_AS_DONE_WITH_ERROR:
            await self.mark_follower_done(group_id, ok=False)
            return False

        if self._follower_failure_policy is FollowerFailurePolicy.SKIP_FOLLOWER:
            await self.mark_follower_done(group_id, ok=False)
            return False

        # FAIL_GROUP (default)
        state.followers_done += 1
        state.followers_failed += 1
        await self._emit(
            type="group_failed",
            group_id=group_id,
            payload=self._group_failed_payload(
                reason="follower_failed",
                failed_job_id=job_id,
                failed_kind=GroupTaskKind.FOLLOWER.value,
                failed_follower_id=follower_id,
            ),
        )
        await self._finalize_group(group_id, ok=False, reason="follower_failed")
        return False

    async def schedule_follower_resubmit(
        self,
        group_id: str,
        payload: Mapping[str, Any],
        *,
        job_id: JobId | None = None,
        original_job_id: JobId | None = None,
        attempt: int | None = None,
        follower_id: str | None = None,
        result_handler_attempt: int | None = None,
        exec_context: Any | None = None,
        context_policy: Literal[
            "inherit",
            "drop_cache",
            "drop_group",
            "drop_all",
            "override",
        ]
        | None = None,
        context_override: Mapping[str, Any] | None = None,
        delay_s: float = 0.0,
        event_payload: Mapping[str, Any] | None = None,
        defer_enqueue: bool = True,
    ) -> JobId | None:
        if await self._is_cancelled(group_id):
            return None
        group_context = None
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                missing = True
            else:
                missing = False
                if state.state is GroupState.DONE:
                    return None
                if state.state is not GroupState.FOLLOWERS_READY:
                    raise ValueError(f"followers not ready for group {group_id}: {state.state}")
                group_context = state.spec.group_context
        if missing:
            await self._emit_group_action_ignored(group_id, "schedule_follower_resubmit")
            raise ValueError(f"unknown group: {group_id}")
        if attempt is None or attempt <= 0:
            attempt = 1
        if delay_s < 0:
            raise ValueError("delay_s must be >= 0")
        resolved_original = original_job_id or self._resolve_original_job_id(job_id) or job_id
        current_attempt = result_handler_attempt
        if current_attempt is None:
            if resolved_original is not None:
                current_attempt = self._result_handler_attempts.get(resolved_original, 1)
            else:
                current_attempt = 1
        current_attempt = max(1, current_attempt)
        next_attempt = current_attempt + 1
        retry_payload = {
            "attempt": attempt,
            "delay_s": delay_s,
            "original_job_id": str(resolved_original) if resolved_original is not None else None,
            "source": "result_handler",
            "result_handler_attempt": current_attempt,
        }
        if event_payload:
            for key, value in event_payload.items():
                if key not in retry_payload:
                    retry_payload[key] = value
        job_context = extract_job_context(payload, group_context=group_context)
        if job_context is not None and "job_context" not in retry_payload:
            retry_payload["job_context"] = job_context
        await self._emit(
            type="job_retrying",
            job_id=str(job_id) if job_id is not None else None,
            group_id=group_id,
            follower_id=follower_id,
            kind=GroupTaskKind.FOLLOWER.value,
            payload=retry_payload,
        )
        if delay_s:
            await asyncio.sleep(delay_s)
        task = GroupTask(
            kind=GroupTaskKind.FOLLOWER,
            group_id=group_id,
            payload=payload,
            follower_id=follower_id,
            attempt=attempt,
            original_job_id=resolved_original,
            exec_context=exec_context,
            result_handler_attempt=next_attempt,
            context_policy=context_policy,
            context_override=context_override,
        )
        if not defer_enqueue:
            return await self._enqueue_task(task)
        # Defer enqueue until the scheduler has emitted job_failed/job_result_handled
        # to preserve result-handler event ordering for resubmits.
        return await self._stage_result_handler_task(resolved_original, task)

    async def release_result_handler_resubmits(self, original_job_id: JobId) -> None:
        tasks: list[GroupTask] | None = None
        async with self._lock:
            tasks = self._pending_result_handler_tasks.pop(original_job_id, None)
        if not tasks:
            return
        for task in tasks:
            await self._enqueue_task(task)

    async def _stage_result_handler_task(
        self,
        original_job_id: JobId | None,
        task: GroupTask,
    ) -> JobId | None:
        if original_job_id is None:
            return await self._enqueue_task(task)
        job_id = task.job_id
        if job_id is None:
            job_id = self._next_job_id(task.group_id, task.kind)
            task = dc_replace(task, job_id=job_id)
        async with self._lock:
            self._pending_result_handler_tasks.setdefault(original_job_id, []).append(task)
        return job_id

    async def mark_group_failed(
        self,
        group_id: str,
        *,
        reason: str | None = None,
        error: Exception | None = None,
    ) -> None:
        async with self._lock:
            if group_id not in self._groups:
                missing = True
            else:
                missing = False
        if missing:
            await self._emit_group_action_ignored(group_id, "mark_group_failed")
            raise ValueError(f"unknown group: {group_id}")
        payload = self._group_failed_payload(reason=reason, error=error)
        await self._emit(
            type="group_failed",
            group_id=group_id,
            payload=payload,
        )
        await self._finalize_group(group_id, ok=False, reason=reason)

    async def mark_primer_done(self, group_id: str) -> None:
        """Mark primer completion and advance the group to warm delay/followers."""
        if await self._is_cancelled(group_id):
            return
        enqueue_tasks: list[GroupTask] = []
        should_fill = False
        finalize = False
        followers_total: int | None = None
        start_warm_delay = False
        dispatch_followers_ready = False
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                missing = True
            else:
                missing = False
                if state.state is not GroupState.PRIMER_INFLIGHT:
                    raise ValueError(f"expected {GroupState.PRIMER_INFLIGHT} for group {group_id}, got {state.state}")
                state.primer_ok = True
                state.primer_done = True
                if state.spec.followers_start_mode is FollowersStartMode.AFTER_PRIMER:
                    (
                        followers_total,
                        enqueue_tasks,
                        should_fill,
                        finalize,
                    ) = self._prepare_followers_ready(group_id, state)
                    dispatch_followers_ready = True
                elif state.warm_delay_done:
                    (
                        followers_total,
                        enqueue_tasks,
                        should_fill,
                        finalize,
                    ) = self._prepare_followers_ready(group_id, state)
                    dispatch_followers_ready = True
                else:
                    state.state = GroupState.WARM_DELAY
                    if not state.warm_delay_started:
                        start_warm_delay = True
        if missing:
            await self._emit_group_action_ignored(group_id, "mark_primer_done")
            raise ValueError(f"unknown group: {group_id}")
        if dispatch_followers_ready:
            await self._dispatch_followers_ready(
                group_id,
                followers_total,
                enqueue_tasks,
                should_fill,
                finalize,
            )
            return
        if start_warm_delay:
            await self._begin_warm_delay(group_id, state)

    async def mark_follower_done(self, group_id: str, *, ok: bool = True) -> None:
        if await self._is_cancelled(group_id):
            return
        enqueue_next = False
        finalize = False
        next_task: GroupTask | None = None
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                missing = True
            else:
                missing = False
                if state.state not in (GroupState.FOLLOWERS_READY, GroupState.DONE):
                    raise ValueError(f"followers not ready for group {group_id}: {state.state}")
                if state.state is GroupState.DONE:
                    return
                state.followers_done += 1
                if ok:
                    state.followers_succeeded += 1
                else:
                    state.followers_failed += 1
                if state.spec.followers_total is not None:
                    if state.followers_done >= state.spec.followers_total:
                        state.state = GroupState.DONE
                        finalize = True
                    elif (
                        self._dispatch_is_serial()
                        and state.followers_enqueued < state.spec.followers_total
                    ):
                        next_task = GroupTask(
                            kind=GroupTaskKind.FOLLOWER,
                            group_id=group_id,
                            payload=state.spec.payload,
                        )
                        state.followers_enqueued += 1
                        enqueue_next = True
                else:
                    if self._dispatch_is_serial() and state.pending_followers:
                        next_task = self._next_follower_task(state)
                        if next_task is not None:
                            state.followers_enqueued += 1
                            enqueue_next = True
                    outstanding = state.followers_enqueued - state.followers_done
                    if state.closed and outstanding == 0 and not state.pending_followers:
                        state.state = GroupState.DONE
                        finalize = True

        if missing:
            await self._emit_group_action_ignored(group_id, "mark_follower_done")
            raise ValueError(f"unknown group: {group_id}")

        if enqueue_next:
            await self._enqueue_task(next_task or GroupTask(kind=GroupTaskKind.FOLLOWER, group_id=group_id, payload={}))
        if finalize:
            await self._finalize_group(group_id, ok=True, reason=None)
            if self._dispatch_is_target():
                await self._fill_followers()
            return
        if self._dispatch_is_target():
            await self._fill_followers()

    def _prepare_followers_ready(
        self,
        group_id: str,
        state: GroupLifecycleState,
    ) -> tuple[int | None, list[GroupTask], bool, bool]:
        state.state = GroupState.FOLLOWERS_READY
        followers_total = state.spec.followers_total
        enqueue_tasks: list[GroupTask] = []
        should_fill = False
        finalize = False
        if self._has_remaining_followers(state):
            if group_id not in self._follower_rr:
                self._follower_rr.append(group_id)
        if self._ready_should_finalize(state):
            state.state = GroupState.DONE
            finalize = True
        elif self._dispatch_is_eager():
            enqueue_tasks = self._collect_eager_tasks(state)
        elif self._dispatch_is_serial() and self._has_remaining_followers(state):
            enqueue_task = self._next_follower_task(state)
            if enqueue_task is not None:
                state.followers_enqueued += 1
                enqueue_tasks.append(enqueue_task)
        else:
            should_fill = self._dispatch_is_target()
        return followers_total, enqueue_tasks, should_fill, finalize

    async def _dispatch_followers_ready(
        self,
        group_id: str,
        followers_total: int | None,
        enqueue_tasks: list[GroupTask],
        should_fill: bool,
        finalize: bool,
    ) -> None:
        await self._emit(
            type="followers_ready",
            group_id=group_id,
            payload={"followers_total": followers_total},
        )
        if finalize:
            await self._finalize_group(group_id, ok=True, reason=None)
            return
        if enqueue_tasks:
            for task in enqueue_tasks:
                await self._enqueue_task(task)
        elif should_fill:
            await self._fill_followers()

    async def _begin_warm_delay(self, group_id: str, state: GroupLifecycleState) -> None:
        state.warm_delay_started = True
        await self._emit(
            type="warm_delay_start",
            group_id=group_id,
            payload={
                "delay_s": state.spec.warm_delay_s,
                "followers_total": state.spec.followers_total,
            },
        )
        if group_id in self._warm_tasks:
            raise RuntimeError(f"warm delay task already scheduled for {group_id}")
        task = asyncio.create_task(self._finish_warm_delay(group_id))
        self._warm_tasks[group_id] = task

    async def _cancel_warm_delay(self, group_id: str) -> None:
        task: asyncio.Task[None] | None = None
        async with self._lock:
            task = self._warm_tasks.pop(group_id, None)
            state = self._groups.get(group_id)
            if state is not None:
                state.warm_delay_done = True
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _start_warm_delay(self, group_id: str) -> None:
        enqueue_tasks: list[GroupTask] = []
        should_fill = False
        finalize = False
        followers_total: int | None = None
        start_warm_delay = False
        dispatch_followers_ready = False
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                missing = True
            else:
                missing = False
                if state.state is not GroupState.PRIMER_READY:
                    raise ValueError(f"expected PRIMER_READY for group {group_id}, got {state.state}")
                state.primer_done = True
                if state.spec.followers_start_mode is FollowersStartMode.AFTER_PRIMER:
                    (
                        followers_total,
                        enqueue_tasks,
                        should_fill,
                        finalize,
                    ) = self._prepare_followers_ready(group_id, state)
                    dispatch_followers_ready = True
                else:
                    state.state = GroupState.WARM_DELAY
                    if not state.warm_delay_started:
                        start_warm_delay = True
        if missing:
            await self._emit_group_action_ignored(group_id, "start_warm_delay")
            raise ValueError(f"unknown group: {group_id}")
        if dispatch_followers_ready:
            await self._dispatch_followers_ready(
                group_id,
                followers_total,
                enqueue_tasks,
                should_fill,
                finalize,
            )
            return
        if start_warm_delay:
            await self._begin_warm_delay(group_id, state)

    async def _finish_warm_delay(self, group_id: str) -> None:
        try:
            async with self._lock:
                state = self._groups.get(group_id)
                delay = state.spec.warm_delay_s if state else 0.0
            if delay > 0:
                await asyncio.sleep(delay)

            enqueue_tasks: list[GroupTask] = []
            should_fill = False
            finalize = False
            followers_total: int | None = None
            dispatch_followers_ready = False
            async with self._lock:
                state = self._groups.get(group_id)
                if state is None:
                    return
                if state.warm_delay_done:
                    return
                state.warm_delay_done = True
                followers_total = state.spec.followers_total
                if (
                    state.primer_done
                    and state.state not in (GroupState.FOLLOWERS_READY, GroupState.DONE)
                ):
                    (
                        followers_total,
                        enqueue_tasks,
                        should_fill,
                        finalize,
                    ) = self._prepare_followers_ready(group_id, state)
                    dispatch_followers_ready = True

            await self._emit(
                type="warm_delay_end",
                group_id=group_id,
            )
            if dispatch_followers_ready:
                await self._dispatch_followers_ready(
                    group_id,
                    followers_total,
                    enqueue_tasks,
                    should_fill,
                    finalize,
                )
        finally:
            async with self._lock:
                self._warm_tasks.pop(group_id, None)

    async def _finalize_group(self, group_id: str, *, ok: bool, reason: str | None) -> None:
        warm_task: asyncio.Task[None] | None = None
        done_event: asyncio.Event | None = None
        job_ids: set[JobId] = set()
        summary_payload: dict[str, Any] | None = None
        async with self._lock:
            done_event = self._done_events.get(group_id)
            state = self._groups.pop(group_id, None)
            if state is not None:
                job_ids = set(state.job_ids)
                if state.cache_handle is not None:
                    self._completed_cache_handles[group_id] = state.cache_handle
                else:
                    self._completed_cache_handles.pop(group_id, None)
                summary_payload = {
                    "ok": ok,
                    "reason": reason,
                    "followers_total": state.spec.followers_total,
                    "followers_enqueued": state.followers_enqueued,
                    "followers_done": state.followers_done,
                    "followers_failed": state.followers_failed,
                    "followers_succeeded": state.followers_succeeded,
                    "primer_ok": state.primer_ok,
                }
            warm_task = self._warm_tasks.pop(group_id, None)
            self._done_events.pop(group_id, None)
            self._primer_attempts.pop(group_id, None)
            self._follower_attempts.pop(group_id, None)
            self._remove_from_rr(group_id)
            self._completed.add(group_id)
        if job_ids:
            for job_id in job_ids:
                self._job_original_ids.pop(job_id, None)
                self._result_handler_attempts.pop(job_id, None)
                self._pending_result_handler_tasks.pop(job_id, None)
        if done_event is not None:
            done_event.set()
        callback = self._on_group_completed
        if callback is not None:
            result = callback(group_id, ok)
            if inspect.isawaitable(result):
                await result
        await self._emit(type="group_done", group_id=group_id, payload=summary_payload)
        if warm_task is not None and warm_task is not asyncio.current_task():
            warm_task.cancel()
            await asyncio.gather(warm_task, return_exceptions=True)

    def _remove_from_rr(self, group_id: str) -> None:
        if not self._follower_rr:
            return
        try:
            self._follower_rr.remove(group_id)
        except ValueError:
            logger.debug(
                "Group not present in follower round-robin; skipping",
                group_id=group_id,
                rr_len=len(self._follower_rr),
            )
            return

    def _dispatch_is_serial(self) -> bool:
        return self._follower_dispatch_policy.mode == "serial"

    def _dispatch_is_target(self) -> bool:
        return self._follower_dispatch_policy.mode == "target"

    def _dispatch_is_eager(self) -> bool:
        return self._follower_dispatch_policy.mode == "eager"

    def _dispatch_min_per_group(self) -> int:
        return max(self._follower_dispatch_policy.min_per_group, 0)

    def _dispatch_target_total(self) -> int:
        if self._follower_dispatch_policy.target_total is None:
            return 0
        return self._follower_dispatch_policy.target_total

    def _effective_max_inflight(self, state: GroupLifecycleState) -> int | None:
        spec_limit = state.spec.max_followers_inflight
        policy_limit = self._follower_dispatch_policy.max_per_group
        if spec_limit is None and policy_limit is None:
            return None
        if spec_limit is None:
            return policy_limit
        if policy_limit is None:
            return spec_limit
        return min(spec_limit, policy_limit)

    def _collect_eager_tasks(self, state: GroupLifecycleState) -> list[GroupTask]:
        tasks: list[GroupTask] = []
        if state.spec.followers_total is None:
            while state.pending_followers:
                task = self._next_follower_task(state)
                if task is None:
                    break
                state.followers_enqueued += 1
                tasks.append(task)
            return tasks

        remaining = self._remaining_to_enqueue(state)
        for _ in range(remaining):
            task = self._next_follower_task(state)
            if task is None:
                break
            state.followers_enqueued += 1
            tasks.append(task)
        return tasks

    async def _enqueue_eager_followers(self) -> None:
        if not self._dispatch_is_eager():
            return
        tasks: list[GroupTask] = []
        async with self._lock:
            for gid, state in self._groups.items():
                if state.state is not GroupState.FOLLOWERS_READY:
                    continue
                if self._remaining_to_enqueue(state) <= 0:
                    continue
                if gid not in self._follower_rr:
                    self._follower_rr.append(gid)
                tasks.extend(self._collect_eager_tasks(state))
        for task in tasks:
            await self._enqueue_task(task)

    async def _fill_followers(self) -> None:
        if not self._dispatch_is_target():
            return
        tasks: list[GroupTask] = []
        async with self._lock:
            ordered: list[tuple[str, GroupLifecycleState]] = []
            seen: set[str] = set()
            outstanding_total = 0

            for gid in self._follower_rr:
                state = self._groups.get(gid)
                if state is None or state.state is not GroupState.FOLLOWERS_READY:
                    continue
                if self._remaining_to_enqueue(state) <= 0:
                    continue
                ordered.append((gid, state))
                seen.add(gid)

            for gid, state in self._groups.items():
                if gid in seen:
                    continue
                if state.state is not GroupState.FOLLOWERS_READY:
                    continue
                if self._remaining_to_enqueue(state) <= 0:
                    continue
                ordered.append((gid, state))

            if not ordered:
                self._follower_rr.clear()
                return

            self._follower_rr = deque(gid for gid, _ in ordered)

            for _, state in ordered:
                outstanding_total += max(0, state.followers_enqueued - state.followers_done)

            min_per_group = self._dispatch_min_per_group()

            # Baseline: ensure each ready group reaches the minimum outstanding count.
            if min_per_group > 0:
                for _, state in ordered:
                    remaining = self._remaining_to_enqueue(state)
                    if remaining <= 0:
                        continue
                    max_inflight = self._effective_max_inflight(state)
                    inflight_for_group = state.followers_enqueued - state.followers_done
                    while inflight_for_group < min_per_group and remaining > 0:
                        if max_inflight is not None and inflight_for_group >= max_inflight:
                            break
                        task = self._next_follower_task(state)
                        if task is None:
                            break
                        state.followers_enqueued += 1
                        tasks.append(task)
                        inflight_for_group += 1
                        outstanding_total += 1
                        remaining -= 1

            target = max(min_per_group * len(ordered), self._dispatch_target_total())
            needed = target - outstanding_total
            if needed > 0:
                for _, state in ordered:
                    if needed <= 0:
                        break
                    remaining = self._remaining_to_enqueue(state)
                    if remaining <= 0:
                        continue
                    max_inflight = self._effective_max_inflight(state)
                    inflight_for_group = state.followers_enqueued - state.followers_done
                    while needed > 0 and remaining > 0:
                        if max_inflight is not None and inflight_for_group >= max_inflight:
                            break
                        task = self._next_follower_task(state)
                        if task is None:
                            break
                        state.followers_enqueued += 1
                        tasks.append(task)
                        inflight_for_group += 1
                        outstanding_total += 1
                        remaining -= 1
                        needed -= 1

        for task in tasks:
            await self._enqueue_task(task)

    def _remaining_to_enqueue(self, state: GroupLifecycleState) -> int:
        if state.spec.followers_total is None:
            return len(state.pending_followers)
        return max(0, state.spec.followers_total - state.followers_enqueued)

    def _has_remaining_followers(self, state: GroupLifecycleState) -> bool:
        return self._remaining_to_enqueue(state) > 0

    def _next_follower_task(self, state: GroupLifecycleState) -> GroupTask | None:
        if state.spec.followers_total is None:
            if not state.pending_followers:
                return None
            pending = state.pending_followers.popleft()
            return GroupTask(
                kind=GroupTaskKind.FOLLOWER,
                group_id=state.spec.group_id,
                payload=pending.payload,
                job_id=pending.job_id,
                follower_id=pending.follower_id,
                attempt=pending.attempt,
                original_job_id=pending.original_job_id,
                exec_context=pending.exec_context,
            )
        return GroupTask(
            kind=GroupTaskKind.FOLLOWER,
            group_id=state.spec.group_id,
            payload=state.spec.payload,
            attempt=1,
        )

    def _ready_should_finalize(self, state: GroupLifecycleState) -> bool:
        if state.spec.followers_total is None:
            outstanding = state.followers_enqueued - state.followers_done
            return state.closed and outstanding == 0 and not state.pending_followers
        return state.spec.followers_total <= 0

    def _next_job_id(self, group_id: str, kind: GroupTaskKind) -> JobId:
        self._counter += 1
        return JobId(f"{group_id}:{kind.value}:{self._counter}")

    async def _enqueue_task(self, task: GroupTask) -> JobId:
        kind = task.kind.value
        job_id = task.job_id or self._next_job_id(task.group_id, task.kind)
        attempt = task.attempt if task.attempt is not None and task.attempt > 0 else 1
        original_job_id = task.original_job_id or job_id
        result_handler_attempt = task.result_handler_attempt
        if result_handler_attempt is None:
            result_handler_attempt = self._result_handler_attempts.get(original_job_id, 1)
        if result_handler_attempt <= 0:
            result_handler_attempt = 1
        cache_handle: CacheHandle | None = None
        group_context: Mapping[str, Any] | None = None
        cache_hit: bool | None = None
        cache_created: bool | None = None
        exec_context = task.exec_context
        async with self._lock:
            state = self._groups.get(task.group_id)
            if state is not None:
                state.job_ids.add(job_id)
                cache_handle = state.cache_handle
                group_context = self._resolve_group_context(state.spec.group_context, cache_handle)
                cache_hit = state.cache_hit
                cache_created = state.cache_created
                if exec_context is None:
                    exec_context = state.spec.exec_context
        context_policy = task.context_policy or "inherit"
        if context_policy not in {
            "inherit",
            "drop_cache",
            "drop_group",
            "drop_all",
            "override",
        }:
            raise ValueError(f"unknown context_policy: {context_policy}")
        if context_policy != "inherit":
            logger.debug(
                "resubmit_context_policy_applied",
                group_id=task.group_id,
                kind=kind,
                policy=context_policy,
            )
        if context_policy in {"drop_cache", "drop_all", "override"}:
            cache_handle = None
            cache_hit = None
            cache_created = None
        if context_policy in {"drop_group", "drop_all", "override"}:
            group_context = None
        self._job_original_ids[job_id] = original_job_id
        self._result_handler_attempts[original_job_id] = result_handler_attempt
        context: Mapping[str, Any] | None
        if context_policy == "override":
            context = task.context_override
        elif context_policy == "drop_all":
            context = None
        elif context_policy == "drop_cache":
            frozen_group_context = self._freeze_mapping(group_context)
            if frozen_group_context is None:
                context = None
            else:
                context = MappingProxyType({"group_context": frozen_group_context})
        elif context_policy == "drop_group":
            if self._cache_registry is None:
                context = None
            else:
                cache_context = self._build_cache_context(
                    cache_handle=cache_handle,
                    cache_hit=cache_hit,
                    cache_created=cache_created,
                )
                context = MappingProxyType({"cache": cache_context})
        else:
            context = self._build_job_context(
                group_context=group_context,
                cache_handle=cache_handle,
                cache_hit=cache_hit,
                cache_created=cache_created,
            )
        job = Job(
            id=job_id,
            kind=kind,
            payload=task.payload,
            group_id=GroupId(task.group_id),
            follower_id=task.follower_id,
            attempt=attempt,
            original_job_id=original_job_id,
            cache_handle=cache_handle,
            context=context,
            exec_context=exec_context,
            result_handler_attempt=result_handler_attempt,
        )
        await self._queue.put(job)
        if self._on_job_enqueued is not None:
            try:
                self._on_job_enqueued(job_id, original_job_id)
            except Exception:
                logger.exception("on_job_enqueued callback failed", job_id=str(job_id))
        return job_id

    def _resolve_original_job_id(self, job_id: JobId | None) -> JobId | None:
        if job_id is None:
            return None
        return self._job_original_ids.get(job_id, job_id)

    @staticmethod
    def _build_cache_meta(group_context: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
        if group_context is None:
            return None
        return {"group_context": dict(group_context)}

    def _group_failed_payload(
        self,
        *,
        reason: str | None = None,
        error: Exception | None = None,
        failed_job_id: JobId | None = None,
        failed_kind: str | None = None,
        failed_follower_id: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if reason:
            payload["reason"] = reason
        if error:
            payload["error"] = str(error)
        elif reason:
            payload["error"] = str(reason)
        if failed_job_id is not None:
            payload["failed_job_id"] = str(failed_job_id)
        if failed_kind is not None:
            payload["failed_kind"] = failed_kind
        if failed_follower_id is not None:
            payload["failed_follower_id"] = failed_follower_id
        error_source: Exception | str = error if error is not None else (reason or "group_failed")
        error_type = None if error is not None else (reason or "group_failed")
        payload["error_info"] = build_error_info(
            error_source,
            error_type=error_type,
            category="group_failed",
            policy=self._error_payload_policy,
        )
        return payload

    @staticmethod
    def _resolve_group_context(
        group_context: Mapping[str, Any] | None,
        cache_handle: CacheHandle | None,
    ) -> Mapping[str, Any] | None:
        if group_context is not None:
            return group_context
        if cache_handle is None or cache_handle.meta is None:
            return None
        cached = cache_handle.meta.get("group_context")
        if isinstance(cached, Mapping):
            return cached
        return None

    def _build_job_context(
        self,
        *,
        group_context: Mapping[str, Any] | None,
        cache_handle: CacheHandle | None,
        cache_hit: bool | None,
        cache_created: bool | None,
    ) -> Mapping[str, Any] | None:
        if group_context is None and self._cache_registry is None:
            return None
        frozen_group_context = self._freeze_mapping(group_context)
        cache_context = None
        if self._cache_registry is not None:
            cache_context = self._build_cache_context(
                cache_handle=cache_handle,
                cache_hit=cache_hit,
                cache_created=cache_created,
            )
        return MappingProxyType({"group_context": frozen_group_context, "cache": cache_context})

    @staticmethod
    def _freeze_mapping(value: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
        if value is None:
            return None
        return MappingProxyType(dict(value))

    @staticmethod
    def _build_cache_context(
        *,
        cache_handle: CacheHandle | None,
        cache_hit: bool | None,
        cache_created: bool | None,
    ) -> Mapping[str, Any]:
        handle_summary = None
        provider_ref = None
        if cache_handle is not None:
            provider_ref = cache_handle.provider_ref
            handle_summary = MappingProxyType(
                {
                    "provider": cache_handle.provider,
                    "fingerprint": cache_handle.fingerprint,
                    "created_at": cache_handle.created_at,
                    "handle_ttl_s": cache_handle.handle_ttl_s,
                }
            )
        return MappingProxyType(
            {
                "hit": cache_hit,
                "created": cache_created,
                "provider_ref": provider_ref,
                "handle_summary": handle_summary,
            }
        )

    async def _emit(self, type: str, **kwargs) -> None:
        if self._event_bus is None:
            return
        await self._event_bus.emit(type=type, **kwargs)

    async def _emit_group_action_ignored(self, group_id: str, action: str) -> None:
        await self._emit(
            type="group_action_ignored",
            group_id=group_id,
            payload={"action": action, "reason": "unknown_group"},
        )

    async def _is_cancelled(self, group_id: str) -> bool:
        async with self._lock:
            return group_id in self._cancelled

    async def _require_state(
        self,
        group_id: str,
        expected: GroupState,
        *,
        action: str,
    ) -> GroupLifecycleState:
        async with self._lock:
            state = self._groups.get(group_id)
            if state is None:
                missing = True
            else:
                missing = False
                if state.state is not expected:
                    raise ValueError(f"expected {expected} for group {group_id}, got {state.state}")
                return state
        await self._emit_group_action_ignored(group_id, action)
        raise ValueError(f"unknown group: {group_id}")

    @staticmethod
    def _validate_spec(spec: GroupSpec) -> None:
        if spec.followers_total is not None and spec.followers_total < 0:
            raise ValueError("followers_total must be >= 0 or None")
        if spec.warm_delay_s < 0:
            raise ValueError("warm_delay_s must be >= 0")
        if spec.max_followers_inflight is not None and spec.max_followers_inflight <= 0:
            raise ValueError("max_followers_inflight must be > 0 or None")
        if not isinstance(spec.followers_start_mode, FollowersStartMode):
            raise ValueError("followers_start_mode must be a FollowersStartMode value")
        if spec.defer_primer and spec.followers_total is not None:
            raise ValueError("defer_primer is only supported for open groups")

    @staticmethod
    def _resolve_primer_content(spec: GroupSpec) -> Any:
        content = spec.primer_content if spec.primer_content is not None else spec.payload
        if callable(content):
            return content()
        return content
