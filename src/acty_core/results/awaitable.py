"""Awaitable result sink for per-job futures."""

from __future__ import annotations

import asyncio
from typing import Iterable

from acty_core.core.types import JobId, JobResult
from acty_core.results.base import ResultSink


class AwaitableResultSink(ResultSink):
    """Resolve per-job futures when results arrive."""

    def __init__(self) -> None:
        self._futures: dict[JobId, asyncio.Future[JobResult]] = {}

    def register(self, job_id: JobId) -> asyncio.Future[JobResult]:
        if job_id in self._futures:
            raise ValueError(f"job_id already registered: {job_id}")
        loop = asyncio.get_running_loop()
        future: asyncio.Future[JobResult] = loop.create_future()
        self._futures[job_id] = future
        return future

    @property
    def pending_count(self) -> int:
        return len(self._futures)

    def cancel_pending(self) -> None:
        for future in self._futures.values():
            if not future.done():
                future.cancel()
        self._futures.clear()

    def cancel_jobs(self, job_ids: Iterable[JobId]) -> None:
        for job_id in job_ids:
            future = self._futures.pop(job_id, None)
            if future is None:
                continue
            if not future.done():
                future.cancel()

    def resolve(self, job_id: JobId, result: JobResult) -> bool:
        """Resolve a pending future with a provided result."""
        future = self._futures.pop(job_id, None)
        if future is None:
            return False
        if not future.done():
            future.set_result(result)
        return True

    async def handle(self, result: JobResult) -> None:
        future = self._futures.pop(result.job_id, None)
        if future is None:
            return
        if not future.done():
            future.set_result(result)


class RetryAwareAwaitableResultSink(ResultSink):
    """Resolve futures based on final retry outcomes keyed by original_job_id."""

    def __init__(self) -> None:
        self._futures: dict[JobId, asyncio.Future[JobResult]] = {}
        self._job_to_original: dict[JobId, JobId] = {}
        self._last_failures: dict[JobId, JobResult] = {}

    def register(self, job_id: JobId) -> asyncio.Future[JobResult]:
        if job_id in self._futures:
            raise ValueError(f"job_id already registered: {job_id}")
        loop = asyncio.get_running_loop()
        future: asyncio.Future[JobResult] = loop.create_future()
        self._futures[job_id] = future
        self._job_to_original[job_id] = job_id
        return future

    @property
    def pending_count(self) -> int:
        return len(self._futures)

    def cancel_pending(self) -> None:
        for future in self._futures.values():
            if not future.done():
                future.cancel()
        self._futures.clear()
        self._job_to_original.clear()
        self._last_failures.clear()

    def cancel_jobs(self, job_ids: Iterable[JobId]) -> None:
        for job_id in job_ids:
            original = self._job_to_original.get(job_id, job_id)
            future = self._futures.pop(original, None)
            if future is None:
                continue
            if not future.done():
                future.cancel()
            self._last_failures.pop(original, None)
            self._job_to_original.pop(job_id, None)

    def resolve(self, job_id: JobId, result: JobResult) -> bool:
        """Resolve a pending future for the original job id."""
        future = self._futures.pop(job_id, None)
        if future is None:
            return False
        self._last_failures.pop(job_id, None)
        if not future.done():
            future.set_result(result)
        self._job_to_original.pop(job_id, None)
        for key, original in list(self._job_to_original.items()):
            if original == job_id:
                self._job_to_original.pop(key, None)
        return True

    async def handle(self, result: JobResult) -> None:
        original_job_id = self._extract_original_job_id(result)
        self._job_to_original[result.job_id] = original_job_id

        if result.ok:
            future = self._futures.pop(original_job_id, None)
            self._last_failures.pop(original_job_id, None)
            if future is not None and not future.done():
                future.set_result(result)
            return

        # Missing core_retry_scheduled/result_handler_retry_scheduled means "final"
        # failure; custom lifecycle executors must set them when scheduling retries.
        retry_scheduled = None
        if result.meta is not None and (
            "core_retry_scheduled" in result.meta or "result_handler_retry_scheduled" in result.meta
        ):
            retry_scheduled = bool(
                result.meta.get("core_retry_scheduled") or result.meta.get("result_handler_retry_scheduled")
            )
        if retry_scheduled:
            self._last_failures[original_job_id] = result
            return

        future = self._futures.pop(original_job_id, None)
        self._last_failures.pop(original_job_id, None)
        if future is not None and not future.done():
            future.set_result(result)

    @staticmethod
    def _extract_original_job_id(result: JobResult) -> JobId:
        original = None
        if result.meta is not None:
            original = result.meta.get("original_job_id")
        if original is None:
            return result.job_id
        return JobId(str(original))
