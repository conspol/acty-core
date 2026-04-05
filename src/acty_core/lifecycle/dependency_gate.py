"""Group dependency gate for connected groups."""

from __future__ import annotations

import asyncio
import inspect
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Iterable, Mapping, Sequence

import structlog

from acty_core.core.types import JobId
from acty_core.events.bus import EventBus
from acty_core.lifecycle.admission import GroupAdmissionScheduler
from acty_core.lifecycle.controller import GroupLifecycleController
from acty_core.lifecycle.groups import (
    GroupDependency,
    GroupDependencyPolicy,
    GroupSpec,
    normalize_dependencies,
)

logger = structlog.get_logger(__name__)

DependencyFailureCallback = Callable[[str, str, GroupDependencyPolicy, str | None], Any]


@dataclass
class PendingDependencyGroup:
    spec: GroupSpec
    primer_job_id: JobId | None = None
    primer_job_id_factory: Callable[[], JobId] | None = None
    primer_cancel: Callable[[], None] | None = None
    primer_payload: Mapping[str, Any] | None = None
    follower_payloads: list[Mapping[str, Any]] = field(default_factory=list)
    follower_job_ids: list[JobId] = field(default_factory=list)
    follower_ids: list[str | None] = field(default_factory=list)
    follower_attempts: list[int] = field(default_factory=list)
    follower_original_job_ids: list[JobId | None] = field(default_factory=list)
    follower_exec_contexts: list[Any | None] = field(default_factory=list)
    close_after_admit: bool = False
    pending_dependencies: dict[str, GroupDependency] = field(default_factory=dict)


@dataclass(frozen=True)
class DependencyResolution:
    status: str
    dependency: GroupDependency
    pending: PendingDependencyGroup | None = None


class GroupDependencyGate:
    """Block groups until dependency requirements are satisfied."""

    def __init__(
        self,
        *,
        controller: GroupLifecycleController,
        admission: GroupAdmissionScheduler | None = None,
        event_bus: EventBus | None = None,
        on_dependency_failed: DependencyFailureCallback | None = None,
    ) -> None:
        self._controller = controller
        self._admission = admission
        self._event_bus = event_bus
        self._on_dependency_failed = on_dependency_failed

        self._blocked: dict[str, PendingDependencyGroup] = {}
        self._forwarded: set[str] = set()
        self._completed: dict[str, bool] = {}
        self._done_events: dict[str, asyncio.Event] = {}
        self._dependencies: dict[str, tuple[GroupDependency, ...]] = {}
        self._dependents: dict[str, set[str]] = {}
        self._timeout_tasks: dict[tuple[str, str], asyncio.Task[None]] = {}
        self._closed = False
        self._lock = asyncio.Lock()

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
        if primer_job_id is None and primer_job_id_factory is not None:
            primer_job_id = primer_job_id_factory()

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

        pending = PendingDependencyGroup(
            spec=spec,
            primer_job_id=primer_job_id,
            primer_job_id_factory=None,
            primer_cancel=primer_cancel,
            follower_payloads=payloads,
            follower_job_ids=job_ids,
            follower_ids=follower_ids_list,
            follower_attempts=follower_attempts,
            follower_original_job_ids=follower_original_job_ids,
            follower_exec_contexts=exec_context_list,
            close_after_admit=close_after_admit,
        )

        deps = self._normalize_dependencies(spec.depends_on)
        failed_dep: GroupDependency | None = None
        pending_deps: dict[str, GroupDependency] = {}
        should_block = False
        should_forward = False
        async with self._lock:
            if spec.group_id in self._blocked or spec.group_id in self._forwarded:
                raise ValueError(f"group already submitted: {spec.group_id}")
            if spec.group_id in self._completed:
                self._completed.pop(spec.group_id, None)
            if self._detect_cycle(spec.group_id, deps):
                raise ValueError(f"dependency cycle detected for group {spec.group_id}")
            self._dependencies[spec.group_id] = tuple(deps)
            self._done_events[spec.group_id] = asyncio.Event()
            pending_deps, failed_dep = self._evaluate_dependencies(deps)
            if failed_dep is not None:
                should_forward = False
                should_block = False
            elif pending_deps:
                pending.pending_dependencies = dict(pending_deps)
                self._blocked[spec.group_id] = pending
                for dep_id in pending_deps:
                    self._dependents.setdefault(dep_id, set()).add(spec.group_id)
                should_block = True
            else:
                self._forwarded.add(spec.group_id)
                should_forward = True

        if failed_dep is not None:
            await self._emit_dependency_failed(
                spec.group_id,
                failed_dep.group_id,
                failed_dep.policy,
                timeout_s=failed_dep.timeout_s,
            )
            await self._notify_dependency_failed(spec.group_id, failed_dep)
            await self._complete_group(spec.group_id, ok=False)
            return

        if should_block:
            await self._schedule_dependency_timeouts(spec.group_id, pending_deps.values())
            for dep in pending_deps.values():
                await self._emit_blocked(spec.group_id, dep.group_id, dep.policy, dep.timeout_s)
            return

        if should_forward:
            try:
                await self._submit_pending_group(pending)
            except Exception:
                await self._rollback_group(spec.group_id)
                raise

    async def submit_followers(
        self,
        group_id: str,
        items: Iterable[Mapping[str, Any]],
        *,
        job_ids: Iterable[JobId] | None = None,
        follower_ids: Iterable[str | None] | None = None,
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
        if not attempt_list:
            attempt_list = [1] * len(payloads)
        if not original_ids_list:
            original_ids_list = list(ids) if ids else [None] * len(payloads)
        if not exec_context_list:
            exec_context_list = [None] * len(payloads)

        async with self._lock:
            pending = self._blocked.get(group_id)
            if pending is not None:
                if pending.spec.followers_total is not None:
                    raise ValueError("cannot add followers to finite group")
                if not ids:
                    raise ValueError("job_ids are required for blocked groups")
                pending.follower_payloads.extend(payloads)
                pending.follower_job_ids.extend(ids)
                pending.follower_ids.extend(follower_ids_list)
                pending.follower_attempts.extend(attempt_list)
                pending.follower_original_job_ids.extend(original_ids_list)
                pending.follower_exec_contexts.extend(exec_context_list)
                return list(ids)

        if self._admission is not None:
            return await self._admission.submit_followers(
                group_id,
                payloads,
                job_ids=ids or None,
                follower_ids=follower_ids_list if follower_ids is not None else None,
                exec_contexts=exec_context_list if exec_contexts is not None else None,
            )
        return await self._controller.add_followers(
            group_id,
            payloads,
            job_ids=ids or None,
            follower_ids=follower_ids_list if follower_ids is not None else None,
            attempts=attempt_list or None,
            original_job_ids=original_ids_list or None,
            exec_contexts=exec_context_list if exec_contexts is not None else None,
        )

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
        if job_id is None and job_id_factory is not None:
            job_id = job_id_factory()
        async with self._lock:
            pending = self._blocked.get(group_id)
            if pending is not None:
                if not pending.spec.defer_primer:
                    raise ValueError(f"primer already set for group: {group_id}")
                if pending.primer_payload is not None or pending.primer_job_id is not None:
                    raise ValueError(f"primer already submitted for group: {group_id}")
                pending.primer_payload = payload
                pending.primer_job_id = job_id
                pending.primer_job_id_factory = None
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

        if self._admission is not None:
            return await self._admission.submit_primer(
                group_id,
                payload,
                job_id=job_id,
                job_id_factory=job_id_factory,
                cache_group_id=cache_group_id,
                cache_context=cache_context,
                primer_cancel=primer_cancel,
                exec_context=exec_context,
            )
        return await self._controller.submit_primer(
            group_id,
            payload,
            job_id=job_id,
            job_id_factory=job_id_factory,
            cache_group_id=cache_group_id,
            cache_context=cache_context,
            exec_context=exec_context,
        )

    async def close_group(self, group_id: str) -> None:
        async with self._lock:
            pending = self._blocked.get(group_id)
            if pending is not None:
                pending.close_after_admit = True
                return

        if self._admission is not None:
            await self._admission.close_group(group_id)
            return
        await self._controller.close_group(group_id)

    async def close_all_groups(self) -> None:
        async with self._lock:
            for pending in self._blocked.values():
                pending.close_after_admit = True
        if self._admission is not None:
            await self._admission.close_all_groups()
            return
        group_ids = await self._controller.list_group_ids()
        for gid in group_ids:
            await self._controller.close_group(gid)

    async def shutdown(self) -> None:
        tasks: list[asyncio.Task[None]] = []
        async with self._lock:
            self._closed = True
            tasks = list(self._timeout_tasks.values())
            self._timeout_tasks.clear()
        current = asyncio.current_task()
        for task in tasks:
            if task is current:
                continue
            task.cancel()

    async def drop_all_groups(self, *, reason: str | None = None) -> list[JobId]:
        blocked_ids: list[str] = []
        blocked: list[PendingDependencyGroup] = []
        async with self._lock:
            blocked_ids = list(self._blocked.keys())
            blocked = list(self._blocked.values())
            self._blocked.clear()
            for pending in blocked:
                self._cancel_timeouts_for_group_locked(pending.spec.group_id)
                for dep_id in pending.pending_dependencies:
                    dependents = self._dependents.get(dep_id)
                    if dependents is None:
                        continue
                    dependents.discard(pending.spec.group_id)
                    if not dependents:
                        self._dependents.pop(dep_id, None)

        job_ids: list[JobId] = []
        for pending in blocked:
            if pending.primer_job_id is not None:
                job_ids.append(pending.primer_job_id)
            job_ids.extend(pending.follower_job_ids)

        for gid in blocked_ids:
            await self._complete_group(gid, ok=False)

        if self._admission is None:
            active_ids = await self._controller.list_group_ids()
            for gid in active_ids:
                job_ids.extend(await self._controller.cancel_group(gid, reason=reason))
            return job_ids

        pending_ids, active_ids = await self._admission.list_group_ids()
        job_ids.extend(await self._admission.drop_all_groups(reason=reason))
        for gid in pending_ids:
            await self._complete_group(gid, ok=False)
        return job_ids

    async def has_primer(self, group_id: str) -> bool:
        async with self._lock:
            pending = self._blocked.get(group_id)
            if pending is not None:
                return not pending.spec.defer_primer
        if self._admission is not None:
            return await self._admission.has_primer(group_id)
        return await self._controller.has_primer(group_id)

    async def list_group_ids(self) -> tuple[list[str], list[str]]:
        blocked_ids: list[str] = []
        async with self._lock:
            blocked_ids = list(self._blocked.keys())
        if self._admission is not None:
            pending_ids, active_ids = await self._admission.list_group_ids()
            return [*blocked_ids, *pending_ids], active_ids
        active_ids = await self._controller.list_group_ids()
        return blocked_ids, active_ids

    async def wait_group_done(self, group_id: str) -> None:
        async with self._lock:
            if group_id in self._completed:
                return
            event = self._done_events.get(group_id)
        if event is None:
            await self._emit_group_action_ignored(group_id, "dependency_gate.wait_group_done")
            raise ValueError(f"unknown group: {group_id}")
        await event.wait()

    async def on_group_completed(self, group_id: str, ok: bool) -> None:
        try:
            await self._complete_group(group_id, ok=ok)
        except Exception:
            logger.exception("Dependency gate failed while handling group completion", group_id=group_id)

    async def _submit_pending_group(self, pending: PendingDependencyGroup) -> None:
        spec = pending.spec
        if self._admission is not None:
            await self._admission.submit_group(
                spec,
                primer_job_id=pending.primer_job_id,
                primer_job_id_factory=None,
                primer_cancel=pending.primer_cancel,
                follower_payloads=pending.follower_payloads,
                follower_job_ids=pending.follower_job_ids,
                follower_ids=pending.follower_ids,
                follower_exec_contexts=pending.follower_exec_contexts,
                close_after_admit=pending.close_after_admit,
            )
            return

        primer_job_id = await self._controller.add_group(
            spec,
            primer_job_id=pending.primer_job_id,
            primer_job_id_factory=None,
        )
        if primer_job_id is None and pending.primer_cancel is not None and pending.primer_job_id is not None:
            pending.primer_cancel()
        if pending.follower_payloads:
            exec_contexts = pending.follower_exec_contexts or None
            if exec_contexts is not None and all(ctx is None for ctx in exec_contexts):
                exec_contexts = None
            await self._controller.add_followers(
                spec.group_id,
                pending.follower_payloads,
                job_ids=pending.follower_job_ids or None,
                follower_ids=pending.follower_ids or None,
                attempts=pending.follower_attempts or None,
                original_job_ids=pending.follower_original_job_ids or None,
                exec_contexts=exec_contexts,
            )
        if pending.close_after_admit:
            await self._controller.close_group(spec.group_id)

    async def _complete_group(self, group_id: str, *, ok: bool) -> None:
        dependents: list[str] = []
        event: asyncio.Event | None = None
        async with self._lock:
            if group_id in self._completed:
                return
            self._completed[group_id] = ok
            event = self._done_events.pop(group_id, None)
            self._forwarded.discard(group_id)
            if group_id in self._blocked:
                self._blocked.pop(group_id, None)
            self._cancel_timeouts_for_group_locked(group_id)
            dependents = list(self._dependents.pop(group_id, set()))
        if event is not None:
            event.set()

        for dependent_id in dependents:
            resolution = await self._handle_dependency_completion(dependent_id, group_id, ok)
            if resolution is None:
                continue
            dependency = resolution.dependency
            if not ok:
                await self._emit_dependency_failed(
                    dependent_id,
                    dependency.group_id,
                    dependency.policy,
                    timeout_s=dependency.timeout_s,
                )
            if resolution.status == "failed" and resolution.pending is not None:
                await self._notify_dependency_failed(dependent_id, dependency)
                await self._complete_group(dependent_id, ok=False)
            elif resolution.status == "ready" and resolution.pending is not None:
                try:
                    await self._submit_pending_group(resolution.pending)
                except Exception:
                    await self._rollback_group(dependent_id)
                    logger.exception(
                        "Failed to submit dependent group after unblocking",
                        group_id=dependent_id,
                        dependency_id=dependency.group_id,
                    )
                    await self._complete_group(dependent_id, ok=False)
                    continue
                await self._emit_unblocked(
                    dependent_id,
                    dependency.group_id,
                    dependency.policy,
                    dependency.timeout_s,
                )

    async def _handle_dependency_completion(
        self,
        dependent_id: str,
        dependency_id: str,
        ok: bool,
    ) -> DependencyResolution | None:
        async with self._lock:
            pending = self._blocked.get(dependent_id)
            if pending is None:
                return None
            dependency = pending.pending_dependencies.get(dependency_id)
            if dependency is None:
                return None
            self._cancel_timeout_locked(dependent_id, dependency_id)
            self._remove_dependent_locked(dependency_id, dependent_id)
            if dependency.policy is GroupDependencyPolicy.REQUIRE_SUCCESS and not ok:
                pending = self._blocked.pop(dependent_id)
                for dep_id in pending.pending_dependencies:
                    if dep_id == dependency_id:
                        continue
                    self._remove_dependent_locked(dep_id, dependent_id)
                self._cancel_timeouts_for_group_locked(dependent_id)
                return DependencyResolution(
                    status="failed",
                    dependency=dependency,
                    pending=pending,
                )

            pending.pending_dependencies.pop(dependency_id, None)
            if pending.pending_dependencies:
                return DependencyResolution(status="blocked", dependency=dependency)

            pending = self._blocked.pop(dependent_id)
            self._forwarded.add(dependent_id)
            self._cancel_timeouts_for_group_locked(dependent_id)
            return DependencyResolution(
                status="ready",
                dependency=dependency,
                pending=pending,
            )

    def _normalize_dependencies(
        self,
        depends_on: Sequence[GroupDependency] | None,
    ) -> list[GroupDependency]:
        normalized = normalize_dependencies(depends_on)
        return [
            GroupDependency(group_id=group_id, policy=policy, timeout_s=timeout_s)
            for group_id, policy, timeout_s in normalized
        ]

    def _detect_cycle(self, group_id: str, deps: Sequence[GroupDependency]) -> bool:
        if not deps:
            return False
        for dep in deps:
            if dep.group_id == group_id:
                return True
            if self._has_path(dep.group_id, group_id):
                return True
        return False

    def _has_path(self, start: str, target: str) -> bool:
        if start == target:
            return True
        visited: set[str] = set()
        stack = [start]
        while stack:
            node = stack.pop()
            if node in visited:
                continue
            visited.add(node)
            deps = self._dependencies.get(node, ())
            for dep in deps:
                if dep.group_id == target:
                    return True
                stack.append(dep.group_id)
        return False

    def _evaluate_dependencies(
        self,
        deps: Sequence[GroupDependency],
    ) -> tuple[dict[str, GroupDependency], GroupDependency | None]:
        pending: dict[str, GroupDependency] = {}
        for dep in deps:
            if dep.group_id in self._completed:
                ok = self._completed[dep.group_id]
                if dep.policy is GroupDependencyPolicy.REQUIRE_SUCCESS and not ok:
                    return {}, dep
                continue
            pending[dep.group_id] = dep
        return pending, None

    async def _emit_blocked(
        self,
        group_id: str,
        dependency_id: str,
        policy: GroupDependencyPolicy,
        timeout_s: float | None,
    ) -> None:
        await self._emit(
            "group_blocked",
            group_id,
            dependency_id=dependency_id,
            policy=policy,
            timeout_s=timeout_s,
        )

    async def _emit_unblocked(
        self,
        group_id: str,
        dependency_id: str,
        policy: GroupDependencyPolicy,
        timeout_s: float | None,
    ) -> None:
        await self._emit(
            "group_unblocked",
            group_id,
            dependency_id=dependency_id,
            policy=policy,
            timeout_s=timeout_s,
        )

    async def _emit_dependency_failed(
        self,
        group_id: str,
        dependency_id: str,
        policy: GroupDependencyPolicy,
        *,
        timeout_s: float | None = None,
        reason: str | None = None,
    ) -> None:
        await self._emit(
            "group_dependency_failed",
            group_id,
            dependency_id=dependency_id,
            policy=policy,
            timeout_s=timeout_s,
            reason=reason,
        )

    async def _emit(
        self,
        event_type: str,
        group_id: str,
        *,
        dependency_id: str | None = None,
        policy: GroupDependencyPolicy | None = None,
        timeout_s: float | None = None,
        reason: str | None = None,
    ) -> None:
        if self._event_bus is None:
            return
        payload: dict[str, Any] = {}
        if dependency_id is not None:
            payload["dependency_id"] = dependency_id
        if policy is not None:
            payload["policy"] = policy.value
        if timeout_s is not None:
            payload["timeout_s"] = timeout_s
        if reason is not None:
            payload["reason"] = reason
        await self._event_bus.emit(
            type=event_type,
            group_id=group_id,
            payload=payload or None,
        )

    async def _emit_group_action_ignored(self, group_id: str, action: str) -> None:
        if self._event_bus is None:
            return
        await self._event_bus.emit(
            type="group_action_ignored",
            group_id=group_id,
            payload={"action": action, "reason": "unknown_group"},
        )

    async def _schedule_dependency_timeouts(
        self,
        group_id: str,
        dependencies: Iterable[GroupDependency],
    ) -> None:
        for dependency in dependencies:
            if dependency.timeout_s is None:
                continue
            await self._schedule_dependency_timeout(group_id, dependency)

    async def _schedule_dependency_timeout(
        self,
        group_id: str,
        dependency: GroupDependency,
    ) -> None:
        timeout_s = dependency.timeout_s
        if timeout_s is None:
            return
        async with self._lock:
            if self._closed:
                return
            if group_id not in self._blocked:
                return
            key = (group_id, dependency.group_id)
            if key in self._timeout_tasks:
                return
            self._timeout_tasks[key] = asyncio.create_task(
                self._dependency_timeout_task(group_id, dependency)
            )

    async def _dependency_timeout_task(
        self,
        group_id: str,
        dependency: GroupDependency,
    ) -> None:
        timeout_s = dependency.timeout_s
        if timeout_s is None:
            return
        try:
            await asyncio.sleep(timeout_s)
        except asyncio.CancelledError:
            return
        try:
            await self._handle_dependency_timeout(group_id, dependency)
        except Exception:
            logger.exception(
                "Dependency gate failed while handling timeout",
                group_id=group_id,
                dependency_id=dependency.group_id,
            )

    async def _handle_dependency_timeout(
        self,
        dependent_id: str,
        dependency: GroupDependency,
    ) -> None:
        if self._is_shutdown():
            async with self._lock:
                self._cancel_timeout_locked(dependent_id, dependency.group_id)
            return
        resolution = await self._handle_dependency_completion(
            dependent_id,
            dependency.group_id,
            ok=False,
        )
        if resolution is None:
            async with self._lock:
                self._cancel_timeout_locked(dependent_id, dependency.group_id)
            return

        dependency = resolution.dependency
        await self._emit_dependency_failed(
            dependent_id,
            dependency.group_id,
            dependency.policy,
            timeout_s=dependency.timeout_s,
            reason="timeout",
        )
        if resolution.status == "failed" and resolution.pending is not None:
            await self._notify_dependency_failed(dependent_id, dependency, reason="timeout")
            await self._complete_group(dependent_id, ok=False)
            return
        if resolution.status == "ready" and resolution.pending is not None:
            try:
                await self._submit_pending_group(resolution.pending)
            except Exception:
                await self._rollback_group(dependent_id)
                logger.exception(
                    "Failed to submit dependent group after timeout",
                    group_id=dependent_id,
                    dependency_id=dependency.group_id,
                )
                await self._complete_group(dependent_id, ok=False)
                return
            await self._emit_unblocked(
                dependent_id,
                dependency.group_id,
                dependency.policy,
                dependency.timeout_s,
            )

    def _cancel_timeout_locked(self, dependent_id: str, dependency_id: str) -> None:
        key = (dependent_id, dependency_id)
        task = self._timeout_tasks.pop(key, None)
        if task is None:
            return
        current = asyncio.current_task()
        if task is current:
            return
        task.cancel()

    def _cancel_timeouts_for_group_locked(self, group_id: str) -> None:
        current = asyncio.current_task()
        keys = [key for key in self._timeout_tasks if key[0] == group_id]
        for key in keys:
            task = self._timeout_tasks.pop(key, None)
            if task is None:
                continue
            if task is current:
                continue
            task.cancel()

    def _remove_dependent_locked(self, dependency_id: str, dependent_id: str) -> None:
        dependents = self._dependents.get(dependency_id)
        if dependents is None:
            return
        dependents.discard(dependent_id)
        if not dependents:
            self._dependents.pop(dependency_id, None)

    def _is_shutdown(self) -> bool:
        if self._closed:
            return True
        if getattr(self._controller, "_closed", False):
            return True
        if self._admission is not None and getattr(self._admission, "_closed", False):
            return True
        return False

    async def _notify_dependency_failed(
        self,
        group_id: str,
        dependency: GroupDependency,
        *,
        reason: str | None = None,
    ) -> None:
        if self._on_dependency_failed is None:
            return
        try:
            result = self._on_dependency_failed(group_id, dependency.group_id, dependency.policy, reason)
        except TypeError:
            result = self._on_dependency_failed(group_id, dependency.group_id, dependency.policy)
        if inspect.isawaitable(result):
            await result

    async def _rollback_group(self, group_id: str) -> None:
        async with self._lock:
            self._forwarded.discard(group_id)
            self._blocked.pop(group_id, None)
            self._done_events.pop(group_id, None)
            self._completed.pop(group_id, None)
            self._dependencies.pop(group_id, None)
            self._cancel_timeouts_for_group_locked(group_id)
