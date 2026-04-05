"""Async queue-backed result sink."""

from __future__ import annotations

import asyncio
from typing import Literal

import structlog

from acty_core.core.types import JobResult
from acty_core.results.base import ResultSink

DropPolicy = Literal["block", "drop_newest", "drop_oldest"]

logger = structlog.get_logger(__name__)


class AsyncQueueResultSink(ResultSink):
    def __init__(
        self,
        *,
        maxsize: int = 0,
        drop_policy: DropPolicy = "block",
    ) -> None:
        self._queue: asyncio.Queue[JobResult | None] = asyncio.Queue(maxsize=maxsize)
        self._drop_policy = drop_policy
        self._dropped = 0
        self._closed = False

    @property
    def queue(self) -> asyncio.Queue[JobResult | None]:
        return self._queue

    @property
    def dropped(self) -> int:
        return self._dropped

    async def handle(self, result: JobResult) -> None:
        if self._queue.maxsize == 0 or self._drop_policy == "block":
            await self._queue.put(result)
            return

        if self._drop_policy == "drop_newest":
            if self._queue.full():
                self._dropped += 1
                logger.debug(
                    "Result dropped (drop_newest)",
                    job_id=str(result.job_id),
                    kind=result.kind,
                )
                return
            self._queue.put_nowait(result)
            return

        if self._drop_policy == "drop_oldest":
            if self._queue.full():
                try:
                    _ = self._queue.get_nowait()
                    self._queue.task_done()
                except asyncio.QueueEmpty:
                    logger.debug(
                        "Result queue empty while dropping oldest",
                        job_id=str(result.job_id),
                        kind=result.kind,
                        drop_policy=self._drop_policy,
                        queue_maxsize=self._queue.maxsize,
                        queue_size=self._queue.qsize(),
                    )
                self._dropped += 1
                logger.debug(
                    "Result dropped (drop_oldest)",
                    job_id=str(result.job_id),
                    kind=result.kind,
                )
            self._queue.put_nowait(result)
            return

        raise ValueError(f"Unknown drop_policy: {self._drop_policy}")

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        sentinel: JobResult | None = None
        if self._queue.maxsize == 0 or self._drop_policy == "block":
            await self._queue.put(sentinel)
            return
        while True:
            try:
                self._queue.put_nowait(sentinel)
                return
            except asyncio.QueueFull:
                try:
                    _ = self._queue.get_nowait()
                    self._queue.task_done()
                    logger.debug(
                        "Result queue full while closing; dropping oldest",
                        drop_policy=self._drop_policy,
                        queue_maxsize=self._queue.maxsize,
                        queue_size=self._queue.qsize(),
                    )
                except asyncio.QueueEmpty:
                    logger.debug(
                        "Result queue empty while closing; retrying",
                        drop_policy=self._drop_policy,
                        queue_maxsize=self._queue.maxsize,
                        queue_size=self._queue.qsize(),
                    )
                    await asyncio.sleep(0)
