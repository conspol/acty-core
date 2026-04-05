"""Result sink fanout with error isolation."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Iterable

import structlog

from acty_core.core.types import JobResult
from acty_core.results.base import ResultSink

logger = structlog.get_logger(__name__)


@dataclass
class ResultFanoutStats:
    """Aggregate stats for fanout delivery."""

    results: int = 0
    sink_errors: int = 0


class ResultFanout(ResultSink):
    """Send results to multiple sinks without letting failures propagate."""

    def __init__(self, sinks: Iterable[ResultSink] | None = None, *, error_limit: int = 100) -> None:
        self._sinks = list(sinks) if sinks is not None else []
        self._stats = ResultFanoutStats()
        self._errors = deque(maxlen=error_limit)

    def add_sink(self, sink: ResultSink) -> None:
        self._sinks.append(sink)

    @property
    def stats(self) -> ResultFanoutStats:
        return self._stats

    @property
    def errors(self) -> list[str]:
        return list(self._errors)

    async def handle(self, result: JobResult) -> None:
        self._stats.results += 1
        for sink in list(self._sinks):
            try:
                await sink.handle(result)
            except Exception as exc:
                self._stats.sink_errors += 1
                self._errors.append(str(exc))
                logger.exception(
                    "Result sink error",
                    job_id=str(result.job_id),
                    kind=result.kind,
                    group_id=str(result.group_id) if result.group_id is not None else None,
                    follower_id=str(result.follower_id) if result.follower_id is not None else None,
                    sink=type(sink).__name__,
                )
                continue
