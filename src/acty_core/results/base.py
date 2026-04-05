"""Result sink protocol."""

from __future__ import annotations

from typing import Protocol

from acty_core.core.types import JobResult


class ResultSink(Protocol):
    async def handle(self, result: JobResult) -> None: ...
