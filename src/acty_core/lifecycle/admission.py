"""Group admission scheduler with burst/waterline caps."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Deque, Iterable, Mapping

import structlog

from acty_core.core.types import JobId
from acty_core.events.bus import EventBus
from acty_core.lifecycle.burst import BurstController
from acty_core.lifecycle.groups import GroupSpec

logger = structlog.get_logger(__name__)

@dataclass(frozen=True)
class GroupAdmissionReport:
    groups_seen: int
    groups_admitted: int
    groups_retired: int
    duration_s: float


@dataclass
class PendingGroup:
    spec: GroupSpec
    primer_job_id: JobId | None = None
    primer_job_id_factory: Callable[[], JobId] | None = None
    primer_payload: Mapping[str, Any] | None = None
    primer_cancel: Callable[[], None] | None = None
    follower_payloads: list[Mapping[str, Any]] = field(default_factory=list)
    follower_job_ids: list[JobId] = field(default_factory=list)
    follower_ids: list[str | None] = field(default_factory=list)
    follower_attempts: list[int] = field(default_factory=list)
    follower_original_job_ids: list[JobId | None] = field(default_factory=list)
    follower_exec_contexts: list[Any | None] = field(default_factory=list)
    close_after_admit: bool = False


class GroupAdmissionScheduler:
    """Admit groups to the lifecycle controller under a dynamic cap."""

    def __init__(
        self,
        *,
        controller,
        max_active_groups: int,
        event_bus: EventBus | None = None,
        burst_controller: BurstController | None = None,
        runnable_provider: Callable[[], int] | None = None,
        tick_interval_s: float = 0.1,
    ) -> None:
        if max_active_groups <= 0:
            raise ValueError("max_active_groups must be > 0")
        if tick_interval_s <= 0:
            raise ValueError("tick_interval_s must be > 0")
        if burst_controller is not None and runnable_provider is None:
            raise ValueError("runnable_provider is required when burst_controller is set")

        self._controller = controller
        self._max_active_groups = max_active_groups
        self._event_bus = event_bus
        self._burst_controller = burst_controller
        self._runnable_provider = runnable_provider
        self._tick_interval_s = tick_interval_s

        self._pending: dict[str, PendingGroup] = {}
        self._pending_queue: Deque[str] = deque()
        self._active: set[str] = set()
        self._done_queue: asyncio.Queue[str] = asyncio.Queue()
        self._done_tasks: dict[str, asyncio.Task[None]] = {}
        self._preclosed: set[str] = set()
        self._pre_followers: dict[
            str,
            list[
                tuple[
                    Mapping[str, Any],
                    JobId | None,
                    str | None,
                    int | None,
                    JobId | None,
                    Any | None,
                ]
            ],
        ] = {}
        self._current_cap = max_active_groups
        self._counts = {
            "groups_seen": 0,
            "groups_admitted": 0,
            "groups_retired": 0,
        }
        self._closed = False
        self._wake_event = asyncio.Event()
        self._task: asyncio.Task[GroupAdmissionReport] | None = None
        self._lock = asyncio.Lock()

    @property
    def current_cap(self) -> int:
        return self._current_cap

    @property
    def pending_count(self) -> int:
        return len(self._pending_queue)

    @property
    def active_count(self) -> int:
        return len(self._active)

    async def list_group_ids(self) -> tuple[list[str], list[str]]:
        async with self._lock:
            return list(self._pending.keys()), list(self._active)

    async def close_all_groups(self) -> None:
        async with self._lock:
            pending_ids = list(self._pending.keys())
            active_ids = list(self._active)
            self._preclosed.clear()
            self._pre_followers.clear()
            for gid in pending_ids:
                self._pending[gid].close_after_admit = True
        for gid in active_ids:
            await self._controller.close_group(gid)
        await self._emit_pending()
        self._wake_event.set()

    async def drop_pending_groups(self) -> list[JobId]:
        async with self._lock:
            if not self._pending:
                self._preclosed.clear()
                buffered = self._pre_followers
                self._pre_followers = {}
                return [
                    job_id
                    for entries in buffered.values()
                    for _, job_id, _, _, _, _ in entries
                    if job_id is not None
                ]
            job_ids: list[JobId] = [
                job_id
                for entries in self._pre_followers.values()
                for _, job_id, _, _, _, _ in entries
                if job_id is not None
            ]
            for pending in self._pending.values():
                job_ids.extend(pending.follower_job_ids)
                if pending.primer_job_id is not None:
                    job_ids.append(pending.primer_job_id)
            self._pending.clear()
            self._pending_queue = deque()
            self._preclosed.clear()
            self._pre_followers.clear()
        await self._emit_pending()
        self._wake_event.set()
        return job_ids

    async def has_primer(self, group_id: str) -> bool:
        async with self._lock:
            if group_id in self._pending:
                pending = self._pending[group_id]
                return not pending.spec.defer_primer
            if group_id not in self._active:
                missing = True
            else:
                missing = False
        if missing:
            await self._emit_group_action_ignored(group_id, "admission.has_primer")
            raise ValueError(f"unknown group: {group_id}")
        return await self._controller.has_primer(group_id)

    async def drop_all_groups(self, *, reason: str | None = None) -> list[JobId]:
        job_ids = await self.drop_pending_groups()
        active_ids: list[str] = []
        async with self._lock:
            active_ids = list(self._active)
        for gid in active_ids:
            job_ids.extend(await self._controller.cancel_group(gid, reason=reason))
        self._wake_event.set()
        return job_ids

    async def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self.run())
            logger.info(
                "Admission scheduler started",
                max_active_groups=self._max_active_groups,
                tick_interval_s=self._tick_interval_s,
            )

    async def close(self) -> GroupAdmissionReport | None:
        self._closed = True
        self._wake_event.set()
        if self._task is not None:
            report = await self._task
            logger.info(
                "Admission scheduler stopped",
                groups_seen=report.groups_seen,
                groups_admitted=report.groups_admitted,
                groups_retired=report.groups_retired,
                duration_s=report.duration_s,
            )
            return report
        logger.info("Admission scheduler stopped")
        return None

    async def submit_group(
        self,
        spec: GroupSpec,
        *,
        primer_job_id: JobId | None = None,
        primer_job_id_factory: Callable[[], JobId] | None = None,
        primer_cancel: Callable[[], None] | None = None,
        follower_payloads: Iterable[Mapping[str, Any]] | None = None,
        follower_job_ids: Iterable[JobId] | None = None,
        follower_ids: Iterable[str | None] | None = None,
        follower_exec_contexts: Iterable[Any | None] | None = None,
        close_after_admit: bool = False,
    ) -> None:
        if primer_job_id is not None and primer_job_id_factory is not None:
            raise ValueError("Provide either primer_job_id or primer_job_id_factory, not both.")
        if spec.followers_total is not None and follower_payloads:
            raise ValueError("Cannot supply follower payloads for finite groups.")

        payloads = list(follower_payloads) if follower_payloads is not None else []
        job_ids = list(follower_job_ids) if follower_job_ids is not None else []
        follower_ids_list = list(follower_ids) if follower_ids is not None else []
        exec_context_list = list(follower_exec_contexts) if follower_exec_contexts is not None else []
        if job_ids and len(job_ids) != len(payloads):
            raise ValueError("follower_job_ids length must match follower_payloads length")
        if follower_ids_list and len(follower_ids_list) != len(payloads):
            raise ValueError("follower_ids length must match follower_payloads length")
        if exec_context_list and len(exec_context_list) != len(payloads):
            raise ValueError("follower_exec_contexts length must match follower_payloads length")
        if not follower_ids_list:
            follower_ids_list = [None] * len(payloads)
        if not exec_context_list:
            exec_context_list = [None] * len(payloads)
        follower_attempts = [1] * len(payloads)
        follower_original_job_ids = list(job_ids) if job_ids else [None] * len(payloads)

        async with self._lock:
            if self._closed:
                raise RuntimeError("admission scheduler is closed")
            if spec.group_id in self._pending or spec.group_id in self._active:
                raise ValueError(f"group already submitted: {spec.group_id}")
            buffered = self._pre_followers.pop(spec.group_id, [])
            if buffered and spec.followers_total is not None:
                raise ValueError("cannot buffer followers for finite groups")
            pending = PendingGroup(
                spec=spec,
                primer_job_id=primer_job_id,
                primer_job_id_factory=primer_job_id_factory,
                primer_cancel=primer_cancel,
                follower_payloads=payloads,
                follower_job_ids=job_ids,
                follower_ids=follower_ids_list,
                follower_attempts=follower_attempts,
                follower_original_job_ids=follower_original_job_ids,
                follower_exec_contexts=exec_context_list,
                close_after_admit=close_after_admit,
            )
            if buffered:
                for payload, job_id, follower_id, attempt, original_job_id, exec_context in buffered:
                    pending.follower_payloads.append(payload)
                    if job_id is not None:
                        pending.follower_job_ids.append(job_id)
                    pending.follower_ids.append(follower_id)
                    pending.follower_attempts.append(attempt or 1)
                    pending.follower_original_job_ids.append(original_job_id or job_id)
                    pending.follower_exec_contexts.append(exec_context)
            if spec.group_id in self._preclosed:
                pending.close_after_admit = True
                self._preclosed.discard(spec.group_id)
            self._pending[spec.group_id] = pending
            self._pending_queue.append(spec.group_id)
            self._counts["groups_seen"] += 1

        await self._emit_pending()
        self._wake_event.set()

    async def submit_followers(
        self,
        group_id: str,
        items: Iterable[Mapping[str, Any]],
        *,
        job_ids: Iterable[JobId] | None = None,
        follower_ids: Iterable[str | None] | None = None,
        exec_contexts: Iterable[Any | None] | None = None,
    ) -> list[JobId]:
        payloads = list(items)
        if not payloads:
            return []
        ids = list(job_ids) if job_ids is not None else []
        follower_ids_list = list(follower_ids) if follower_ids is not None else []
        exec_context_list = list(exec_contexts) if exec_contexts is not None else []
        if ids and len(ids) != len(payloads):
            raise ValueError("job_ids length must match items length")
        if follower_ids_list and len(follower_ids_list) != len(payloads):
            raise ValueError("follower_ids length must match items length")
        if exec_context_list and len(exec_context_list) != len(payloads):
            raise ValueError("exec_contexts length must match items length")
        if not follower_ids_list:
            follower_ids_list = [None] * len(payloads)
        if not exec_context_list:
            exec_context_list = [None] * len(payloads)
        follower_attempts = [1] * len(payloads)
        follower_original_job_ids = list(ids) if ids else [None] * len(payloads)

        pending: PendingGroup | None = None
        async with self._lock:
            if group_id in self._pending:
                pending = self._pending[group_id]
                if pending.spec.followers_total is not None:
                    raise ValueError("cannot add followers to finite group")
                if ids:
                    pending.follower_job_ids.extend(ids)
                pending.follower_payloads.extend(payloads)
                pending.follower_ids.extend(follower_ids_list)
                pending.follower_attempts.extend(follower_attempts)
                pending.follower_original_job_ids.extend(follower_original_job_ids)
                pending.follower_exec_contexts.extend(exec_context_list)
                return list(ids)
            if group_id not in self._active:
                buffered = self._pre_followers.setdefault(group_id, [])
                for payload, job_id, follower_id, attempt, original_job_id, exec_context in zip(
                    payloads,
                    ids or [None] * len(payloads),
                    follower_ids_list,
                    follower_attempts,
                    follower_original_job_ids,
                    exec_context_list,
                ):
                    buffered.append((payload, job_id, follower_id, attempt, original_job_id, exec_context))
                return list(ids)

        # Active group: forward directly to controller.
        exec_contexts = exec_context_list or None
        if exec_contexts is not None and all(ctx is None for ctx in exec_contexts):
            exec_contexts = None
        kwargs = {
            "job_ids": ids or None,
            "follower_ids": follower_ids_list if follower_ids is not None else None,
            "attempts": follower_attempts or None,
            "original_job_ids": follower_original_job_ids or None,
        }
        if exec_contexts is not None:
            kwargs["exec_contexts"] = exec_contexts
        return await self._controller.add_followers(group_id, payloads, **kwargs)

    async def submit_primer(
        self,
        group_id: str,
        payload: Mapping[str, Any],
        *,
        job_id: JobId | None = None,
        job_id_factory: Callable[[], JobId] | None = None,
        cache_group_id: str | None = None,
        cache_context: Mapping[str, Any] | None = None,
        primer_cancel: Callable[[], None] | None = None,
        exec_context: Any | None = None,
    ) -> JobId | None:
        if job_id is not None and job_id_factory is not None:
            raise ValueError("Provide either job_id or job_id_factory, not both.")
        async with self._lock:
            if group_id in self._pending:
                pending = self._pending[group_id]
                if not pending.spec.defer_primer:
                    raise ValueError(f"primer already set for group: {group_id}")
                if pending.primer_payload is not None or pending.primer_job_id is not None:
                    raise ValueError(f"primer already submitted for group: {group_id}")
                pending.primer_payload = payload
                pending.primer_job_id = job_id
                pending.primer_job_id_factory = job_id_factory
                pending.primer_cancel = primer_cancel
                pending.spec = replace(
                    pending.spec,
                    payload=payload,
                    primer_content=payload,
                    cache_group_id=cache_group_id or pending.spec.cache_group_id,
                    cache_context=cache_context or pending.spec.cache_context,
                    exec_context=exec_context if exec_context is not None else pending.spec.exec_context,
                    defer_primer=False,
                )
                return job_id
            if group_id not in self._active:
                missing = True
            else:
                missing = False

        if missing:
            await self._emit_group_action_ignored(group_id, "admission.submit_primer")
            raise ValueError(f"unknown group: {group_id}")

        result = await self._controller.submit_primer(
            group_id,
            payload,
            job_id=job_id,
            job_id_factory=job_id_factory,
            cache_group_id=cache_group_id,
            cache_context=cache_context,
            exec_context=exec_context,
        )
        if result is None and primer_cancel is not None:
            primer_cancel()
        return result

    async def close_group(self, group_id: str) -> None:
        async with self._lock:
            if group_id in self._pending:
                pending = self._pending[group_id]
                pending.close_after_admit = True
                self._wake_event.set()
                return
            if group_id not in self._active:
                self._preclosed.add(group_id)
                return

        await self._controller.close_group(group_id)

    async def run(self) -> GroupAdmissionReport:
        start_ts = time.monotonic()
        done_task = asyncio.create_task(self._done_queue.get())
        wake_task = asyncio.create_task(self._wake_event.wait())
        tick_task = asyncio.create_task(asyncio.sleep(self._tick_interval_s))

        try:
            while True:
                await self._update_cap()
                await self._admit_pending()

                async with self._lock:
                    should_stop = self._closed and not self._pending_queue and not self._active
                if should_stop:
                    break

                done, _ = await asyncio.wait(
                    {done_task, wake_task, tick_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )

                if done_task in done:
                    group_id = done_task.result()
                    await self._on_group_done(group_id)
                    done_task = asyncio.create_task(self._done_queue.get())

                if wake_task in done:
                    self._wake_event.clear()
                    wake_task = asyncio.create_task(self._wake_event.wait())

                if tick_task in done:
                    tick_task = asyncio.create_task(asyncio.sleep(self._tick_interval_s))
        finally:
            for task in (done_task, wake_task, tick_task):
                task.cancel()
            await asyncio.gather(done_task, wake_task, tick_task, return_exceptions=True)

        duration = time.monotonic() - start_ts
        return GroupAdmissionReport(
            groups_seen=self._counts["groups_seen"],
            groups_admitted=self._counts["groups_admitted"],
            groups_retired=self._counts["groups_retired"],
            duration_s=duration,
        )

    async def _update_cap(self) -> None:
        previous = self._current_cap
        if self._burst_controller is None:
            self._current_cap = self._max_active_groups
            if self._current_cap != previous:
                logger.info(
                    "Admission cap updated",
                    cap=self._current_cap,
                    previous=previous,
                )
            return
        runnable = self._runnable_provider() if self._runnable_provider is not None else 0
        status = await self._burst_controller.update(
            runnable=runnable,
            base_cap=self._max_active_groups,
        )
        self._current_cap = status.cap
        if self._current_cap != previous:
            logger.info(
                "Admission cap updated",
                cap=self._current_cap,
                previous=previous,
                runnable=runnable,
                bursting=status.burst_mode,
            )

    async def _admit_pending(self) -> None:
        """Admit queued groups while below the active cap; emit failures on errors."""
        while True:
            async with self._lock:
                if len(self._active) >= self._current_cap:
                    return
                if not self._pending_queue:
                    return
                group_id = self._pending_queue.popleft()
                pending = self._pending.pop(group_id, None)
                if pending is None:
                    continue
                self._active.add(group_id)

            try:
                primer_job_id = await self._controller.add_group(
                    pending.spec,
                    primer_job_id=pending.primer_job_id,
                    primer_job_id_factory=pending.primer_job_id_factory,
                )
                if primer_job_id is None and pending.primer_cancel is not None and pending.primer_job_id is not None:
                    pending.primer_cancel()
                if pending.follower_payloads:
                    exec_contexts = pending.follower_exec_contexts or None
                    if exec_contexts is not None and all(ctx is None for ctx in exec_contexts):
                        exec_contexts = None
                    kwargs = {
                        "job_ids": pending.follower_job_ids or None,
                        "follower_ids": pending.follower_ids if pending.follower_ids else None,
                        "attempts": pending.follower_attempts or None,
                        "original_job_ids": pending.follower_original_job_ids or None,
                    }
                    if exec_contexts is not None:
                        kwargs["exec_contexts"] = exec_contexts
                    await self._controller.add_followers(group_id, pending.follower_payloads, **kwargs)
                if pending.close_after_admit:
                    await self._controller.close_group(group_id)
            except Exception:
                async with self._lock:
                    self._active.discard(group_id)
                logger.exception(
                    "Group admission failed",
                    group_id=group_id,
                )
                await self._emit(type="group_admit_failed", group_id=group_id)
                continue

            async with self._lock:
                self._counts["groups_admitted"] += 1
            await self._emit(type="group_admitted", group_id=group_id)
            await self._emit_pending()
            task = asyncio.create_task(self._wait_group_done(group_id))
            self._done_tasks[group_id] = task

    async def _wait_group_done(self, group_id: str) -> None:
        try:
            await self._controller.wait_group_done(group_id)
            await self._done_queue.put(group_id)
        except Exception:
            logger.exception(
                "Failed while waiting for group completion",
                group_id=group_id,
            )
            await self._done_queue.put(group_id)

    async def _on_group_done(self, group_id: str) -> None:
        async with self._lock:
            if group_id in self._active:
                self._active.remove(group_id)
                self._counts["groups_retired"] += 1
            task = self._done_tasks.pop(group_id, None)
        if task is not None and task is not asyncio.current_task():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await self._emit(type="group_retired", group_id=group_id)
        await self._emit_pending()
        self._wake_event.set()

    async def _emit_pending(self) -> None:
        async with self._lock:
            pending = len(self._pending_queue)
            active = len(self._active)
            cap = self._current_cap
        await self._emit(
            type="groups_pending",
            payload={"pending": pending, "active": active, "cap": cap},
        )

    async def _emit(self, *, type: str, **kwargs) -> None:
        if self._event_bus is None:
            return
        await self._event_bus.emit(type=type, **kwargs)

    async def _emit_group_action_ignored(self, group_id: str, action: str) -> None:
        await self._emit(
            type="group_action_ignored",
            group_id=group_id,
            payload={"action": action, "reason": "unknown_group"},
        )
