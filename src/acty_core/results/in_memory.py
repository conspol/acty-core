"""In-memory result sink for tests/dev."""

from __future__ import annotations

from acty_core.core.types import JobResult
from acty_core.results.base import ResultSink


class InMemoryResultSink(ResultSink):
    def __init__(self) -> None:
        self.results: list[JobResult] = []

    async def handle(self, result: JobResult) -> None:
        self.results.append(result)
