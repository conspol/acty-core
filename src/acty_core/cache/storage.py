"""Cache storage protocol."""

from __future__ import annotations

from typing import Protocol

from acty_core.cache.handle import CacheHandle


class CacheLock(Protocol):
    async def release(self) -> None: ...


class CacheStorage(Protocol):
    async def save(self, handle: CacheHandle) -> None: ...

    async def load(self, group_id: str) -> CacheHandle | None: ...

    async def delete(self, group_id: str) -> None: ...

    async def list_all(self) -> list[CacheHandle]: ...

    async def acquire_lock(self, group_id: str, ttl_s: float) -> CacheLock | None: ...
