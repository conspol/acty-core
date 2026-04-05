"""JSONL event sink with async-safe writes."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

from acty_core.events.sinks.base import EventSink
from acty_core.events.types import Event, event_dict


class JsonlEventSink(EventSink):
    def __init__(self, path: Path) -> None:
        self._path = path
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = self._path.open("w", encoding="utf-8")
        self._lock = asyncio.Lock()

    async def handle(self, event: Event) -> None:
        line = json.dumps(event_dict(event), ensure_ascii=True)
        async with self._lock:
            self._fh.write(line + "\n")
            self._fh.flush()

    def close(self) -> None:
        self._fh.close()
