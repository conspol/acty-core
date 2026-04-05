"""Execution context propagation helpers."""

from __future__ import annotations

import asyncio
import contextvars
from typing import Any, Awaitable, Protocol, TypeVar

T = TypeVar("T")


class ContextPropagator(Protocol):
    """Capture and run work under a propagated context."""

    def capture(self) -> Any: ...

    async def run(self, context: Any, coro: Awaitable[T]) -> T: ...


class ContextVarsPropagator:
    """Propagate Python contextvars across worker tasks."""

    def capture(self) -> contextvars.Context:
        return contextvars.copy_context()

    async def run(self, context: contextvars.Context | None, coro: Awaitable[T]) -> T:
        if context is None:
            return await coro
        task = context.run(asyncio.create_task, coro)
        return await task

