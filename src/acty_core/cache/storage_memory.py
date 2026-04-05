"""In-memory cache storage (dev/test)."""

from __future__ import annotations

import asyncio
import time
import uuid
from typing import Callable

from acty_core.cache.handle import CacheHandle


class InMemoryLock:
    def __init__(self, store: "InMemoryStorage", group_id: str, token: str) -> None:
        self._store = store
        self._group_id = group_id
        self._token = token

    async def release(self) -> None:
        async with self._store._lock:
            current = self._store._locks.get(self._group_id)
            if current and current[0] == self._token:
                self._store._locks.pop(self._group_id, None)


class InMemoryStorage:
    """Simple in-memory storage with optional lock support."""

    def __init__(self, *, time_fn: Callable[[], float] = time.time) -> None:
        self._items: dict[str, CacheHandle] = {}
        self._locks: dict[str, tuple[str, float]] = {}
        self._lock = asyncio.Lock()
        self._time_fn = time_fn

    async def save(self, handle: CacheHandle) -> None:
        async with self._lock:
            self._items[handle.group_id] = handle

    async def load(self, group_id: str) -> CacheHandle | None:
        async with self._lock:
            return self._items.get(group_id)

    async def delete(self, group_id: str) -> None:
        async with self._lock:
            self._items.pop(group_id, None)

    async def list_all(self) -> list[CacheHandle]:
        async with self._lock:
            return list(self._items.values())

    async def acquire_lock(self, group_id: str, ttl_s: float):
        async with self._lock:
            now = self._time_fn()
            existing = self._locks.get(group_id)
            if existing and existing[1] > now:
                return None
            token = uuid.uuid4().hex
            self._locks[group_id] = (token, now + ttl_s)
            return InMemoryLock(self, group_id, token)
