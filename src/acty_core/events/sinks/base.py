"""Event sink protocol."""

from __future__ import annotations

from typing import Protocol

from acty_core.events.types import Event


class EventSink(Protocol):
    async def handle(self, event: Event) -> None: ...
