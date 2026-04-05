"""Dev/test executors for acty-core."""

from __future__ import annotations

import asyncio
import inspect
import random
import re
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Mapping

from acty_core.context import ContextPropagator
from acty_core.core.types import Job, JobId, JobResult
from acty_core.events.payloads import job_context_from_job
from acty_core.lifecycle import GroupLifecycleController, GroupTaskKind
from acty_core.result_handlers import (
    AcceptResult,
    FailResult,
    JobResultHandler,
    JobResultHandlerContext,
    ReplaceResult,
    ResubmitJob,
    ResultHandlerErrorPolicy,
    ResultHandlerRetryError,
    ResultHandlerTelemetryConfig,
)
from acty_core.telemetry import TelemetryPrivacyConfig
from acty_core.scheduler.work_stealing import TaggedExecutor

try:  # Optional OpenTelemetry dependency.
    from opentelemetry import trace as otel_trace
    from opentelemetry.trace import Status, StatusCode
except Exception:  # pragma: no cover - optional dependency
    otel_trace = None
    Status = None
    StatusCode = None


def _propagate_supports_executor_retry(executor: object, supported: bool) -> None:
    """Best-effort propagation for executor retry capability."""

    seen: set[int] = set()

    def looks_like_executor(target: object) -> bool:
        return bool(
            hasattr(target, "execute")
            or hasattr(target, "supports_executor_retry")
            or hasattr(target, "handles_lifecycle")
        )

    def apply(target: object | None) -> None:
        if target is None:
            return
        target_id = id(target)
        if target_id in seen:
            return
        seen.add(target_id)
        try:
            setattr(target, "supports_executor_retry", supported)
        except Exception:
            pass
        for attr in ("_executor", "_inner", "inner", "executor"):
            try:
                inner = getattr(target, attr)
            except Exception:
                continue
            # Only propagate to objects that resemble executors to avoid mutating unrelated objects.
            if not looks_like_executor(inner):
                continue
            apply(inner)

    apply(executor)


def _bind_telemetry_privacy(
    executor: object | None,
    telemetry_privacy: TelemetryPrivacyConfig | None,
) -> None:
    if executor is None or telemetry_privacy is None:
        return
    if hasattr(executor, "bind_telemetry_privacy"):
        try:
            executor.bind_telemetry_privacy(telemetry_privacy)  # type: ignore[attr-defined]
        except TypeError:
            try:
                executor.bind_telemetry_privacy()  # type: ignore[attr-defined]
            except Exception:
                return


def _merge_core_retry_meta(result: JobResult, retry_scheduled: bool | None) -> JobResult:
    if retry_scheduled is None:
        return result
    meta = dict(result.meta) if result.meta else {}
    if "core_retry_scheduled" in meta:
        return result
    meta["core_retry_scheduled"] = bool(retry_scheduled)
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


def _error_message_from_exception(exc: BaseException) -> str:
    message = str(exc)
    if message:
        return message
    return exc.__class__.__name__


class _BaseExecutor:
    """Shared controller binding and validation for executor helpers."""

    handles_lifecycle = True
    supports_executor_retry = False

    def __init__(self, controller: GroupLifecycleController | None = None) -> None:
        self._controller = controller

    def bind(self, controller: GroupLifecycleController) -> None:
        self._controller = controller

    def _require_controller(self) -> GroupLifecycleController:
        controller = self._controller
        if controller is None:
            raise RuntimeError("Executor is not bound to a GroupLifecycleController")
        return controller


class NoopExecutor(_BaseExecutor):
    """Immediate success for every job (no payload echo)."""

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        controller = self._require_controller()
        group_id = str(job.group_id) if job.group_id is not None else ""
        if job.kind == GroupTaskKind.PRIMER.value:
            await controller.mark_primer_started(group_id)
            await controller.mark_primer_done(group_id)
        elif job.kind == GroupTaskKind.FOLLOWER.value:
            await controller.mark_follower_done(group_id)
        return JobResult(job_id=job.id, kind=job.kind, ok=True, group_id=job.group_id)


class EchoExecutor(_BaseExecutor):
    """Immediate success with payload echoed into output."""

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        controller = self._require_controller()
        group_id = str(job.group_id) if job.group_id is not None else ""
        if job.kind == GroupTaskKind.PRIMER.value:
            await controller.mark_primer_started(group_id)
            await controller.mark_primer_done(group_id)
        elif job.kind == GroupTaskKind.FOLLOWER.value:
            await controller.mark_follower_done(group_id)
        return JobResult(
            job_id=job.id,
            kind=job.kind,
            ok=True,
            output={"payload": job.payload},
            group_id=job.group_id,
        )


@dataclass(frozen=True)
class SimulatedExecutorConfig:
    min_delay_s: float = 0.0
    max_delay_s: float = 0.0
    seed: int | None = None


class SimulatedExecutor(_BaseExecutor):
    """Delay-based executor with optional deterministic jitter."""

    def __init__(
        self,
        controller: GroupLifecycleController | None = None,
        *,
        min_delay_s: float = 0.0,
        max_delay_s: float = 0.0,
        seed: int | None = None,
    ) -> None:
        super().__init__(controller)
        if min_delay_s < 0 or max_delay_s < 0:
            raise ValueError("delay values must be >= 0")
        if max_delay_s < min_delay_s:
            raise ValueError("max_delay_s must be >= min_delay_s")
        self._min_delay_s = min_delay_s
        self._max_delay_s = max_delay_s
        self._rng = random.Random(seed) if seed is not None else random.Random()

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        controller = self._require_controller()
        group_id = str(job.group_id) if job.group_id is not None else ""
        delay = self._rng.uniform(self._min_delay_s, self._max_delay_s)
        if job.kind == GroupTaskKind.PRIMER.value:
            await controller.mark_primer_started(group_id)
            if delay > 0:
                await asyncio.sleep(delay)
            await controller.mark_primer_done(group_id)
        elif job.kind == GroupTaskKind.FOLLOWER.value:
            if delay > 0:
                await asyncio.sleep(delay)
            await controller.mark_follower_done(group_id)
        else:
            if delay > 0:
                await asyncio.sleep(delay)
        return JobResult(
            job_id=job.id,
            kind=job.kind,
            ok=True,
            output={"payload": job.payload, "delay_s": delay},
            group_id=job.group_id,
        )


class LifecycleExecutorAdapter:
    """Wrap an executor that does not manage lifecycle transitions."""

    handles_lifecycle = True

    def __init__(
        self,
        executor: TaggedExecutor,
        controller: GroupLifecycleController,
        *,
        context_propagator: ContextPropagator | None = None,
        result_handler: JobResultHandler | None = None,
        result_handler_error_policy: ResultHandlerErrorPolicy = ResultHandlerErrorPolicy.FAIL,
        max_result_handler_attempts: int = 1,
        result_handler_telemetry: ResultHandlerTelemetryConfig | None = None,
        telemetry_privacy: TelemetryPrivacyConfig | None = None,
    ) -> None:
        self._executor = executor
        self._controller = controller
        self._context_propagator = context_propagator
        self._supports_executor_retry = False
        self._result_handler = result_handler
        self._result_handler_error_policy = result_handler_error_policy
        self._result_handler_telemetry = result_handler_telemetry or ResultHandlerTelemetryConfig()
        self._telemetry_privacy = telemetry_privacy or TelemetryPrivacyConfig()
        self._job_span_registry = _JobSpanRegistry(self._result_handler_telemetry)
        if max_result_handler_attempts < 1:
            raise ValueError("max_result_handler_attempts must be >= 1")
        self._max_result_handler_attempts = max_result_handler_attempts
        _bind_telemetry_privacy(self._executor, telemetry_privacy)

    @property
    def supports_executor_retry(self) -> bool:
        try:
            return bool(getattr(self._executor, "supports_executor_retry"))
        except Exception:
            return self._supports_executor_retry

    @supports_executor_retry.setter
    def supports_executor_retry(self, value: bool) -> None:
        self._supports_executor_retry = bool(value)
        _propagate_supports_executor_retry(self._executor, value)

    def bind(self, controller: GroupLifecycleController) -> None:
        self._controller = controller
        if hasattr(self._executor, "bind"):
            try:
                self._executor.bind(controller)  # type: ignore[attr-defined]
            except TypeError:
                return

    def bind_result_handler(self, handler: JobResultHandler | None) -> None:
        self._result_handler = handler

    def bind_telemetry_privacy(self, telemetry_privacy: TelemetryPrivacyConfig | None) -> None:
        if telemetry_privacy is None:
            return
        self._telemetry_privacy = telemetry_privacy
        _bind_telemetry_privacy(self._executor, telemetry_privacy)

    def bind_result_handler_config(
        self,
        handler: JobResultHandler | None,
        *,
        error_policy: ResultHandlerErrorPolicy,
        max_attempts: int,
    ) -> None:
        self._result_handler = handler
        self._result_handler_error_policy = error_policy
        if max_attempts < 1:
            raise ValueError("max_result_handler_attempts must be >= 1")
        self._max_result_handler_attempts = max_attempts

    @staticmethod
    def _is_unknown_group_error(exc: Exception) -> bool:
        return isinstance(exc, ValueError) and str(exc).startswith("unknown group")

    async def _resolve_ignore_reason(
        self,
        controller: GroupLifecycleController,
        group_id: str,
    ) -> str:
        if not group_id:
            return "unknown_group"
        try:
            completed = await controller.is_group_completed(group_id)
        except Exception:
            return "unknown_group"
        return "group_finalized" if completed else "unknown_group"

    @staticmethod
    def _ignored_result(
        job: Job,
        result: JobResult | None = None,
        *,
        reason: str = "group_finalized",
    ) -> JobResult:
        base = result or JobResult(
            job_id=job.id,
            kind=job.kind,
            ok=False,
            output=None,
            error=None,
            group_id=job.group_id,
            follower_id=job.follower_id,
        )
        meta = dict(base.meta) if base.meta else {}
        meta["ignored"] = True
        meta["ignore_reason"] = reason
        return JobResult(
            job_id=base.job_id,
            kind=base.kind,
            ok=base.ok,
            output=base.output,
            error=base.error,
            group_id=base.group_id,
            follower_id=base.follower_id,
            meta=meta,
        )

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        if self._context_propagator is None or job.exec_context is None:
            return await self._execute_inner(job, pool=pool)
        return await self._context_propagator.run(
            job.exec_context,
            self._execute_inner(job, pool=pool),
        )

    async def _execute_inner(self, job: Job, *, pool: str) -> JobResult:
        controller = self._controller
        if controller is None:
            raise RuntimeError("Executor is not bound to a GroupLifecycleController")

        group_id = str(job.group_id) if job.group_id is not None else ""
        follower_id = str(job.follower_id) if job.follower_id is not None else None
        started_at = time.monotonic()

        span_handle = self._job_span_registry.acquire(job)
        final_span = True
        try:
            with span_handle.activate() as job_span:
                trace_context = _trace_context_from_span(job_span)
                if job.kind == GroupTaskKind.PRIMER.value:
                    try:
                        await controller.mark_primer_started(group_id)
                    except ValueError as exc:
                        if self._is_unknown_group_error(exc):
                            reason = await self._resolve_ignore_reason(controller, group_id)
                            return _with_trace_context(self._ignored_result(job, reason=reason), trace_context)
                        raise

                exec_error: Exception | None = None
                try:
                    result = await self._executor.execute(job, pool=pool)
                except Exception as exc:
                    exec_error = exc
                    error_message = _error_message_from_exception(exc)
                    result = JobResult(
                        job_id=job.id,
                        kind=job.kind,
                        ok=False,
                        error=error_message,
                        group_id=job.group_id,
                        follower_id=job.follower_id,
                    )
                result = self._normalize_result_for_job(result, job)
                if not result.ok and result.error is None:
                    result = JobResult(
                        job_id=result.job_id,
                        kind=result.kind,
                        ok=False,
                        output=result.output,
                        error="executor returned ok=False",
                        group_id=result.group_id,
                        follower_id=result.follower_id,
                        meta=result.meta,
                    )

                existing_trace_context = None
                if isinstance(result.meta, Mapping):
                    existing_trace_context = result.meta.get("trace_context")

                handled = await self._apply_result_handler(
                    job,
                    result,
                    job_span=job_span,
                    started_at=started_at,
                )
                result = _with_trace_context(handled.result, existing_trace_context or trace_context)
                if handled.resubmitted:
                    final_span = False
                    return result

                if not result.ok:
                    error = result.error or "executor returned ok=False"
                    exc = exec_error if exec_error is not None and error == str(exec_error) else RuntimeError(error)
                    retry_scheduled: bool | None = None
                    if job.kind == GroupTaskKind.PRIMER.value:
                        try:
                            retry_scheduled = await controller.mark_primer_failed(
                                group_id,
                                exc,
                                payload=job.payload,
                                job_id=job.id,
                                extra_meta=result.meta,
                                exec_context=job.exec_context,
                            )
                        except ValueError as exc2:
                            if self._is_unknown_group_error(exc2):
                                reason = await self._resolve_ignore_reason(controller, group_id)
                                return _with_trace_context(self._ignored_result(job, result, reason=reason), trace_context)
                            raise
                    elif job.kind == GroupTaskKind.FOLLOWER.value:
                        try:
                            retry_scheduled = await controller.mark_follower_failed(
                                group_id,
                                exc,
                                payload=job.payload,
                                job_id=job.id,
                                follower_id=follower_id,
                                extra_meta=result.meta,
                                exec_context=job.exec_context,
                            )
                        except ValueError as exc2:
                            if self._is_unknown_group_error(exc2):
                                reason = await self._resolve_ignore_reason(controller, group_id)
                                return _with_trace_context(self._ignored_result(job, result, reason=reason), trace_context)
                            raise
                    if result.error is None:
                        result = JobResult(
                            job_id=result.job_id,
                            kind=result.kind,
                            ok=False,
                            output=result.output,
                            error=error,
                            group_id=result.group_id,
                            follower_id=result.follower_id,
                            meta=result.meta,
                        )
                    final_span = not bool(retry_scheduled)
                    return _merge_core_retry_meta(result, retry_scheduled)

                if job.kind == GroupTaskKind.PRIMER.value:
                    try:
                        await controller.mark_primer_done(group_id)
                    except ValueError as exc:
                        if self._is_unknown_group_error(exc):
                            reason = await self._resolve_ignore_reason(controller, group_id)
                            return _with_trace_context(self._ignored_result(job, result, reason=reason), trace_context)
                        raise
                elif job.kind == GroupTaskKind.FOLLOWER.value:
                    try:
                        await controller.mark_follower_done(group_id)
                    except ValueError as exc:
                        if self._is_unknown_group_error(exc):
                            reason = await self._resolve_ignore_reason(controller, group_id)
                            return _with_trace_context(self._ignored_result(job, result, reason=reason), trace_context)
                        raise

                return result
        finally:
            span_handle.finish(final=final_span)

    @dataclass(frozen=True)
    class _HandledResult:
        result: JobResult
        resubmitted: bool

    async def _apply_result_handler(
        self,
        job: Job,
        result: JobResult,
        *,
        job_span: Any | None,
        started_at: float,
    ) -> "_HandledResult":
        handler = self._result_handler
        if handler is None:
            return self._HandledResult(result=result, resubmitted=False)

        handler_name = self._handler_name(handler)
        attempt = self._resolve_result_handler_attempt(job)
        _set_span_attributes(job_span, {"acty.result_handler_attempt": attempt})
        context = JobResultHandlerContext(
            run_id=self._controller.run_id if self._controller is not None else None,
            job_id=job.id,
            group_id=job.group_id,
            kind=job.kind,
            original_job_id=job.original_job_id or job.id,
            result_handler_attempt=attempt,
            meta=result.meta,
            job=job,
        )
        try:
            action = handler(result, context)
            if inspect.isawaitable(action):
                action = await action
            return await self._apply_handler_action(
                job,
                result,
                action,
                handler_name,
                attempt,
                job_span=job_span,
                started_at=started_at,
            )
        except Exception as exc:
            failed = self._apply_handler_exception(result, handler_name, exc)
            return self._HandledResult(result=failed, resubmitted=False)

    async def _apply_handler_action(
        self,
        job: Job,
        result: JobResult,
        action: object,
        handler_name: str,
        attempt: int,
        *,
        job_span: Any | None,
        started_at: float,
    ) -> "_HandledResult":
        if action is None or isinstance(action, AcceptResult):
            _maybe_emit_parse_repaired(
                job_span,
                job,
                started_at=started_at,
            )
            return self._HandledResult(result=result, resubmitted=False)

        if isinstance(action, ReplaceResult):
            replaced = self._normalize_result_for_job(action.result, job)
            final_failure = _maybe_emit_parse_failed(
                job_span,
                job,
                result,
                reason=action.reason,
                action="fail",
                attempt=job.attempt,
                result_handler_attempt=attempt,
                max_snippet_chars=self._result_handler_telemetry.max_snippet_chars,
                telemetry_privacy=self._telemetry_privacy,
            )
            if final_failure:
                _mark_span_error(job_span, action.reason)
            replaced = self._with_handler_meta(
                replaced,
                handler_name,
                action="replace",
                attempt=attempt,
                reason=action.reason,
            )
            return self._HandledResult(result=replaced, resubmitted=False)

        if isinstance(action, FailResult):
            final_failure = _maybe_emit_parse_failed(
                job_span,
                job,
                result,
                reason=action.reason,
                action="fail",
                attempt=job.attempt,
                result_handler_attempt=attempt,
                max_snippet_chars=self._result_handler_telemetry.max_snippet_chars,
                telemetry_privacy=self._telemetry_privacy,
            )
            if final_failure:
                _mark_span_error(job_span, action.reason)
            failed = JobResult(
                job_id=job.id,
                kind=job.kind,
                ok=False,
                output=result.output,
                error=action.error,
                group_id=job.group_id,
                follower_id=job.follower_id,
                meta=None,
            )
            failed = self._with_handler_meta(
                failed,
                handler_name,
                action="fail",
                attempt=attempt,
                reason=action.reason,
            )
            return self._HandledResult(result=failed, resubmitted=False)

        if isinstance(action, ResubmitJob):
            return await self._apply_resubmit(
                job,
                result,
                action,
                handler_name,
                attempt,
                job_span=job_span,
                started_at=started_at,
            )

        raise TypeError("JobResultHandler must return a JobResultAction or None")

    async def _apply_resubmit(
        self,
        job: Job,
        result: JobResult,
        action: ResubmitJob,
        handler_name: str,
        attempt: int,
        *,
        job_span: Any | None,
        started_at: float,
    ) -> "_HandledResult":
        if attempt > self._max_result_handler_attempts:
            failed = JobResult(
                job_id=job.id,
                kind=job.kind,
                ok=False,
                output=result.output,
                error="result_handler_max_attempts_exceeded",
                group_id=job.group_id,
                follower_id=job.follower_id,
                meta=None,
            )
            failed = self._with_handler_meta(
                failed,
                handler_name,
                action="fail",
                attempt=attempt,
                reason="max_attempts_exceeded",
            )
            return self._HandledResult(result=failed, resubmitted=False)
        if action.delay_s < 0:
            raise ValueError("delay_s must be >= 0")

        if job.group_id is None:
            raise ValueError("job_result_handler resubmit requires group_id")
        event_payload = None
        session_policy: str | None = None
        payload = action.payload
        parent_span_context = _trace_context_from_span(job_span)
        if parent_span_context is None and isinstance(result.meta, Mapping):
            candidate = result.meta.get("llm_span_context")
            if isinstance(candidate, Mapping):
                parent_span_context = candidate
            if parent_span_context is None:
                candidate = result.meta.get("trace_context")
                if isinstance(candidate, Mapping):
                    parent_span_context = candidate
        if isinstance(action.payload, Mapping):
            meta = action.payload.get("meta")
            if isinstance(meta, Mapping):
                if "repair_attempt" in meta:
                    event_payload = {"repair_attempt": meta.get("repair_attempt")}
                cache_hint = meta.get("cache_hint")
                if cache_hint is not None:
                    if event_payload is None:
                        event_payload = {}
                    event_payload["cache_hint"] = cache_hint
                candidate = meta.get("session_policy")
                if candidate in {"reuse", "reset", "reset_and_detach"}:
                    session_policy = str(candidate)
                    if event_payload is None:
                        event_payload = {}
                    event_payload["session_policy"] = session_policy
        trace_context = parent_span_context
        if trace_context is not None:
            if event_payload is None:
                event_payload = {}
            if "trace_context" not in event_payload:
                event_payload["trace_context"] = trace_context
        context_policy = action.context_policy or "inherit"
        exec_context = job.exec_context
        if self._context_propagator is not None:
            try:
                exec_context = self._context_propagator.capture()
            except Exception:
                exec_context = job.exec_context
        scheduled_job_id: JobId | None
        status_override: str | None = None
        try:
            if job.kind == GroupTaskKind.PRIMER.value:
                scheduled_job_id = await self._controller.schedule_primer_resubmit(
                    str(job.group_id),
                    payload,
                    job_id=job.id,
                    original_job_id=job.original_job_id or job.id,
                    attempt=job.attempt,
                    result_handler_attempt=attempt,
                    exec_context=exec_context,
                    context_policy=action.context_policy,
                    context_override=action.context_override,
                    delay_s=action.delay_s,
                    event_payload=event_payload,
                    defer_enqueue=True,
                )
            elif job.kind == GroupTaskKind.FOLLOWER.value:
                follower_id = str(job.follower_id) if job.follower_id is not None else None
                scheduled_job_id = await self._controller.schedule_follower_resubmit(
                    str(job.group_id),
                    payload,
                    job_id=job.id,
                    original_job_id=job.original_job_id or job.id,
                    attempt=job.attempt,
                    follower_id=follower_id,
                    result_handler_attempt=attempt,
                    exec_context=exec_context,
                    context_policy=action.context_policy,
                    context_override=action.context_override,
                    delay_s=action.delay_s,
                    event_payload=event_payload,
                    defer_enqueue=True,
                )
            else:
                raise ValueError(f"job_result_handler resubmit unsupported for kind: {job.kind}")
        except ValueError as exc:
            if self._is_unknown_group_error(exc):
                scheduled_job_id = None
                status_override = "missing"
            else:
                raise

        if scheduled_job_id is None:
            final_failure = _maybe_emit_parse_failed(
                job_span,
                job,
                result,
                reason=action.reason,
                action="skip",
                attempt=job.attempt,
                result_handler_attempt=attempt,
                max_snippet_chars=self._result_handler_telemetry.max_snippet_chars,
                telemetry_privacy=self._telemetry_privacy,
            )
            if final_failure:
                _mark_span_error(job_span, action.reason)
            reason = "group_done"
            try:
                status = status_override or await self._controller.get_group_status(str(job.group_id))
            except Exception:
                status = status_override or "missing"
            if status == "cancelled":
                reason = "group_cancelled"
            elif status == "missing":
                reason = "group_missing"
            skipped = self._with_handler_meta(
                result,
                handler_name,
                action="resubmit_skipped",
                attempt=attempt,
                reason=reason,
            )
            meta_updates = {"context_policy": context_policy}
            if session_policy is not None:
                meta_updates["session_policy"] = session_policy
            skipped = self._with_meta(skipped, meta_updates)
            if event_payload:
                skipped = self._with_meta(skipped, dict(event_payload))
            return self._HandledResult(result=skipped, resubmitted=False)

        _maybe_emit_parse_failed(
            job_span,
            job,
            result,
            reason=action.reason,
            action="resubmit",
            attempt=job.attempt,
            result_handler_attempt=attempt,
            max_snippet_chars=self._result_handler_telemetry.max_snippet_chars,
            telemetry_privacy=self._telemetry_privacy,
        )
        resubmitted = JobResult(
            job_id=job.id,
            kind=job.kind,
            ok=False,
            output=result.output,
            error="result_handler_resubmit",
            group_id=job.group_id,
            follower_id=job.follower_id,
            meta=None,
        )
        resubmitted = self._with_handler_meta(
            resubmitted,
            handler_name,
            action="resubmit",
            attempt=attempt,
            reason=action.reason,
            retry_scheduled=True,
        )
        meta_updates = {"context_policy": context_policy}
        if session_policy is not None:
            meta_updates["session_policy"] = session_policy
        resubmitted = self._with_meta(resubmitted, meta_updates)
        if event_payload:
            resubmitted = self._with_meta(resubmitted, dict(event_payload))
        return self._HandledResult(result=resubmitted, resubmitted=True)

    def _apply_handler_exception(
        self,
        result: JobResult,
        handler_name: str,
        exc: Exception,
    ) -> JobResult:
        error_type = exc.__class__.__name__
        error_message = str(exc)
        attempts: int | None = None
        if isinstance(exc, ResultHandlerRetryError):
            attempts = exc.attempts
            if exc.cause is not None:
                error_type = exc.cause.__class__.__name__
                error_message = str(exc.cause)
        meta = {
            "result_handler_name": handler_name,
            "result_handler_error_type": error_type,
            "result_handler_error": error_message,
            "result_handler_error_policy": self._result_handler_error_policy.value,
        }
        if attempts is not None:
            meta["result_handler_error_attempts"] = attempts
        if self._result_handler_error_policy is ResultHandlerErrorPolicy.PASS_THROUGH:
            return self._with_meta(result, meta)
        failed = JobResult(
            job_id=result.job_id,
            kind=result.kind,
            ok=False,
            output=result.output,
            error="result_handler_failed",
            group_id=result.group_id,
            follower_id=result.follower_id,
            meta=None,
        )
        return self._with_meta(failed, meta)

    @staticmethod
    def _handler_name(handler: JobResultHandler) -> str:
        name = getattr(handler, "__name__", None)
        if isinstance(name, str) and name:
            return name
        return handler.__class__.__name__

    @staticmethod
    def _with_meta(result: JobResult, updates: dict[str, Any]) -> JobResult:
        meta = dict(result.meta) if result.meta else {}
        meta.update(updates)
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

    def _with_handler_meta(
        self,
        result: JobResult,
        handler_name: str,
        *,
        action: str,
        attempt: int,
        reason: str | None = None,
        retry_scheduled: bool | None = None,
    ) -> JobResult:
        meta = {
            "result_handler_name": handler_name,
            "result_handler_action": action,
            "result_handler_attempt": attempt,
        }
        if reason is not None:
            meta["result_handler_reason"] = reason
        if retry_scheduled:
            meta["result_handler_retry_scheduled"] = True
        return self._with_meta(result, meta)

    @staticmethod
    def _normalize_result_for_job(result: JobResult, job: Job) -> JobResult:
        group_id = result.group_id if result.group_id is not None else job.group_id
        follower_id = result.follower_id if result.follower_id is not None else job.follower_id
        if (
            result.job_id != job.id
            or result.kind != job.kind
            or group_id != result.group_id
            or follower_id != result.follower_id
        ):
            return JobResult(
                job_id=job.id,
                kind=job.kind,
                ok=result.ok,
                output=result.output,
                error=result.error,
                group_id=group_id,
                follower_id=follower_id,
                meta=result.meta,
            )
        return result

    @staticmethod
    def _resolve_result_handler_attempt(job: Job) -> int:
        attempt = job.result_handler_attempt if job.result_handler_attempt is not None else 1
        if attempt <= 0:
            return 1
        return attempt


_REPAIR_RUN_NAME_SUFFIX = re.compile(r"/repair-\d+$")


def _extract_run_name(job: Job) -> str | None:
    if not isinstance(job.payload, Mapping):
        return None
    job_ctx = job_context_from_job(job)
    if isinstance(job_ctx, Mapping):
        run_name = job_ctx.get("run_name")
        if run_name is not None:
            return str(run_name)
    return None


def _normalize_job_span_name(run_name: str | None) -> str:
    if run_name:
        cleaned = run_name.strip()
        if cleaned:
            cleaned = _REPAIR_RUN_NAME_SUFFIX.sub("", cleaned)
            return cleaned or "acty.job"
    return "acty.job"


_FLUSH_INTERVAL_S = 0.5
_LAST_FLUSH_TS = 0.0
_FLUSH_LOCK = threading.Lock()


def _force_flush_tracer() -> None:
    if otel_trace is None:
        return
    global _LAST_FLUSH_TS
    now = time.monotonic()
    with _FLUSH_LOCK:
        if now - _LAST_FLUSH_TS < _FLUSH_INTERVAL_S:
            return
        _LAST_FLUSH_TS = now
    try:
        provider = otel_trace.get_tracer_provider()
    except Exception:
        return
    force_flush = getattr(provider, "force_flush", None)
    if not callable(force_flush):
        return

    def _run() -> None:
        try:
            force_flush(timeout_millis=1)
        except TypeError:
            try:
                force_flush()
            except Exception:
                return
        except Exception:
            return

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()


@dataclass
class _JobSpanState:
    span: Any
    active: int = 0
    end_requested: bool = False


class _JobSpanHandle:
    def __init__(
        self,
        *,
        registry: "_JobSpanRegistry | None",
        key: JobId | None,
        span: Any | None,
        managed: bool,
    ) -> None:
        self._registry = registry
        self._key = key
        self._span = span
        self._managed = managed
        self._finished = False

    @contextmanager
    def activate(self):
        if otel_trace is None or self._span is None:
            yield None
            return
        with otel_trace.use_span(self._span, end_on_exit=False):
            yield self._span

    def finish(self, *, final: bool) -> None:
        if self._finished:
            return
        self._finished = True
        if not self._managed or self._registry is None or self._key is None:
            return
        self._registry.release(self._key, final=final)


class _JobSpanRegistry:
    def __init__(self, telemetry: ResultHandlerTelemetryConfig) -> None:
        self._telemetry = telemetry
        self._spans: dict[JobId, _JobSpanState] = {}
        self._lock = threading.Lock()

    def acquire(self, job: Job) -> _JobSpanHandle:
        if otel_trace is None or not self._telemetry.enabled:
            return _JobSpanHandle(registry=None, key=None, span=None, managed=False)
        if not self._telemetry.emit_job_span:
            return _JobSpanHandle(registry=None, key=None, span=_get_current_span(), managed=False)

        key = job.original_job_id or job.id
        tracer = otel_trace.get_tracer(__name__)
        span = None
        new_span = False
        with self._lock:
            state = self._spans.get(key)
            if state is None:
                span_name = _normalize_job_span_name(_extract_run_name(job))
                span = tracer.start_span(span_name)
                state = _JobSpanState(span=span, active=0, end_requested=False)
                self._spans[key] = state
                new_span = True
            else:
                span = state.span
            state.active += 1

        if new_span:
            _set_span_attributes(
                span,
                {
                    "acty.span_kind": "job",
                    "acty.job_id": str(job.id),
                    "acty.group_id": str(job.group_id) if job.group_id is not None else None,
                    "acty.follower_id": str(job.follower_id) if job.follower_id is not None else None,
                    "acty.kind": str(job.kind),
                    "acty.original_job_id": str(job.original_job_id or job.id),
                },
            )
            run_name = _extract_run_name(job)
            if run_name:
                _set_span_attributes(span, {"acty.run_name": run_name})
            _force_flush_tracer()
        _decorate_span_for_attempt(span, job)
        return _JobSpanHandle(registry=self, key=key, span=span, managed=True)

    def release(self, key: JobId, *, final: bool) -> None:
        span_to_end = None
        with self._lock:
            state = self._spans.get(key)
            if state is None:
                return
            state.active = max(state.active - 1, 0)
            if final:
                state.end_requested = True
            if state.active == 0 and state.end_requested:
                span_to_end = state.span
                self._spans.pop(key, None)
        if span_to_end is not None:
            span_to_end.end()
            _force_flush_tracer()


def _decorate_span_for_attempt(span: Any | None, job: Job) -> None:
    if span is None:
        return
    _set_span_attributes(
        span,
        {
            "acty.job_id": str(job.id),
            "acty.attempt": int(job.attempt) if job.attempt is not None else None,
        },
    )
    if isinstance(job.payload, Mapping):
        meta = job.payload.get("meta")
        if isinstance(meta, Mapping):
            repair_attempt = meta.get("repair_attempt")
            if repair_attempt is not None:
                _set_span_attributes(span, {"acty.repair_attempt": repair_attempt})


def _get_current_span() -> Any | None:
    if otel_trace is None:
        return None
    span = otel_trace.get_current_span()
    if span is None or not span.is_recording():
        return None
    return span


def _trace_context_from_span(span: Any | None) -> Mapping[str, str] | None:
    if span is None:
        return None
    try:
        span_context = span.get_span_context()
    except Exception:
        return None
    if span_context is None or not getattr(span_context, "is_valid", False):
        return None
    return {
        "trace_id": f"{span_context.trace_id:032x}",
        "span_id": f"{span_context.span_id:016x}",
    }


def _with_trace_context(result: JobResult, trace_context: Mapping[str, str] | None) -> JobResult:
    if not trace_context:
        return result
    meta = dict(result.meta) if result.meta else {}
    if "trace_context" in meta:
        return result
    meta["trace_context"] = trace_context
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


def _set_span_attributes(span: Any | None, attributes: Mapping[str, Any]) -> None:
    if span is None or not getattr(span, "is_recording", lambda: False)():
        return
    for key, value in attributes.items():
        if value is None:
            continue
        span.set_attribute(key, value)


def _maybe_emit_parse_failed(
    span: Any | None,
    job: Job,
    result: JobResult,
    *,
    reason: str | None,
    action: str,
    attempt: int | None,
    result_handler_attempt: int,
    max_snippet_chars: int,
    telemetry_privacy: TelemetryPrivacyConfig | None = None,
) -> bool:
    if span is None or not span.is_recording():
        return False
    if not _is_parse_failure_reason(reason, job):
        return False
    attrs: dict[str, Any] = {
        "reason": reason,
        "action": action,
        "attempt": attempt or 1,
        "result_handler_attempt": result_handler_attempt,
    }
    snippet = _extract_result_snippet(
        result,
        max_snippet_chars,
        telemetry_privacy=telemetry_privacy,
    )
    if snippet is not None:
        attrs["snippet"] = snippet
    if (schema_name := _extract_schema_name(job)) is not None:
        attrs["schema_name"] = schema_name
    span.add_event("acty.parse_failed", attributes=attrs)
    return action in {"fail", "skip"}


def _maybe_emit_parse_repaired(
    span: Any | None,
    job: Job,
    *,
    started_at: float,
) -> None:
    if span is None or not span.is_recording():
        return
    repair_attempt = _extract_repair_attempt(job)
    if repair_attempt is None:
        return
    duration_ms = int((time.monotonic() - started_at) * 1000)
    span.add_event(
        "acty.parse_repaired",
        attributes={
            "repair_attempt": repair_attempt,
            "duration_ms": duration_ms,
        },
    )


def _mark_span_error(span: Any | None, reason: str | None) -> None:
    if span is None or Status is None or StatusCode is None:
        return
    if not span.is_recording():
        return
    description = str(reason) if reason else ""
    span.set_status(Status(StatusCode.ERROR, description=description))


def _is_parse_failure_reason(reason: str | None, job: Job) -> bool:
    if not reason:
        return False
    lowered = reason.lower()
    if "parse" in lowered:
        return True
    if "repair" in lowered and _is_prompted_job(job):
        return True
    return False


def _is_prompted_job(job: Job) -> bool:
    payload = job.payload
    if isinstance(payload, Mapping):
        return payload.get("structured_mode") == "prompted"
    return False


def _extract_schema_name(job: Job) -> str | None:
    payload = job.payload
    if not isinstance(payload, Mapping):
        return None
    schema = payload.get("prompted_schema")
    if schema is None:
        return None
    if isinstance(schema, str):
        return schema
    name = getattr(schema, "__name__", None)
    if name:
        return str(name)
    return schema.__class__.__name__


def _extract_repair_attempt(job: Job) -> int | None:
    payload = job.payload
    if not isinstance(payload, Mapping):
        return None
    meta = payload.get("meta")
    if not isinstance(meta, Mapping):
        return None
    return _coerce_int(meta.get("repair_attempt"))


def _extract_result_snippet(
    result: JobResult,
    max_chars: int,
    *,
    telemetry_privacy: TelemetryPrivacyConfig | None = None,
) -> str | None:
    if max_chars <= 0 or not _should_emit_snippet(telemetry_privacy):
        return None
    output = result.output
    if isinstance(output, Mapping) and "result" in output:
        output = output.get("result")
    if output is None:
        return None
    if isinstance(output, str):
        text = output
    else:
        try:
            import json

            text = json.dumps(output, default=str, ensure_ascii=True)
        except Exception:
            text = str(output)
    if len(text) > max_chars:
        return text[:max_chars]
    return text


def _should_emit_snippet(telemetry_privacy: TelemetryPrivacyConfig | None = None) -> bool:
    policy = telemetry_privacy or TelemetryPrivacyConfig()
    return policy.should_emit_output_snippets()


def _coerce_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def ensure_lifecycle_executor(
    executor: TaggedExecutor,
    controller: GroupLifecycleController,
    *,
    context_propagator: ContextPropagator | None = None,
    result_handler: JobResultHandler | None = None,
    result_handler_error_policy: ResultHandlerErrorPolicy = ResultHandlerErrorPolicy.FAIL,
    max_result_handler_attempts: int = 1,
    result_handler_telemetry: ResultHandlerTelemetryConfig | None = None,
    telemetry_privacy: TelemetryPrivacyConfig | None = None,
) -> TaggedExecutor:
    """Ensure the executor will drive lifecycle transitions."""

    if getattr(executor, "handles_lifecycle", False):
        _bind_telemetry_privacy(executor, telemetry_privacy)
        if result_handler is not None:
            if hasattr(executor, "bind_result_handler_config"):
                executor.bind_result_handler_config(  # type: ignore[attr-defined]
                    result_handler,
                    error_policy=result_handler_error_policy,
                    max_attempts=max_result_handler_attempts,
                )
            else:
                raise ValueError(
                    "job_result_handler requires bind_result_handler_config(handler, error_policy, max_attempts) "
                    "on lifecycle executor"
                )
        if hasattr(executor, "bind"):
            try:
                executor.bind(controller)  # type: ignore[attr-defined]
            except TypeError:
                return executor
        return executor
    if hasattr(executor, "bind"):
        try:
            executor.bind(controller)  # type: ignore[attr-defined]
        except TypeError:
            pass
    adapter = LifecycleExecutorAdapter(
        executor,
        controller,
        context_propagator=context_propagator,
        result_handler=result_handler,
        result_handler_error_policy=result_handler_error_policy,
        max_result_handler_attempts=max_result_handler_attempts,
        result_handler_telemetry=result_handler_telemetry,
        telemetry_privacy=telemetry_privacy,
    )
    if getattr(executor, "supports_executor_retry", False):
        adapter.supports_executor_retry = True
    return adapter


__all__ = [
    "EchoExecutor",
    "NoopExecutor",
    "SimulatedExecutor",
    "SimulatedExecutorConfig",
    "LifecycleExecutorAdapter",
    "ensure_lifecycle_executor",
]
