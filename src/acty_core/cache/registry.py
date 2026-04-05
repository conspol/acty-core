"""Cache registry with TTL, fingerprint validation, and single-flight."""

from __future__ import annotations

import asyncio
import math
import time
from collections import OrderedDict
from dataclasses import replace as dc_replace
from typing import Any, Callable, Mapping

import structlog

from acty_core.cache.handle import CacheHandle, CacheMode
from acty_core.cache.provider import CacheProvider
from acty_core.cache.storage import CacheLock, CacheStorage
from acty_core.core.errors import CacheExpired

logger = structlog.get_logger(__name__)

class CacheRegistry:
    """Manage cache handles for a provider with optional persistence."""

    def __init__(
        self,
        provider: CacheProvider,
        *,
        storage: CacheStorage | None = None,
        max_locks: int = 1024,
        lock_ttl_s: float = 30.0,
        backoff_initial_s: float = 0.1,
        backoff_max_s: float = 1.0,
        created_at_tolerance_s: float = 1e-3,
        time_fn: Callable[[], float] = time.time,
    ) -> None:
        self._provider = provider
        self._storage = storage
        self._local: dict[str, CacheHandle] = {}
        self._locks: OrderedDict[str, asyncio.Lock] = OrderedDict()
        self._max_locks = max_locks
        self._lock_ttl_s = lock_ttl_s
        self._backoff_initial_s = backoff_initial_s
        self._backoff_max_s = backoff_max_s
        if created_at_tolerance_s < 0:
            raise ValueError("created_at_tolerance_s must be >= 0")
        self._created_at_tolerance_s = created_at_tolerance_s
        self._time_fn = time_fn
        self._invalidation_errors = 0

    async def get_or_create(
        self,
        group_id: str,
        primer: Any,
        context: Mapping[str, Any] | None = None,
        *,
        meta: Mapping[str, Any] | None = None,
        handle_ttl_s: float | None = None,
        wait_ready_timeout_s: float | None = None,
    ) -> CacheHandle:
        handle, _ = await self.get_or_create_with_status(
            group_id,
            primer,
            context,
            meta=meta,
            handle_ttl_s=handle_ttl_s,
            wait_ready_timeout_s=wait_ready_timeout_s,
        )
        return handle

    async def get_or_create_with_status(
        self,
        group_id: str,
        primer: Any,
        context: Mapping[str, Any] | None = None,
        *,
        meta: Mapping[str, Any] | None = None,
        handle_ttl_s: float | None = None,
        wait_ready_timeout_s: float | None = None,
    ) -> tuple[CacheHandle, bool]:
        created = False
        fingerprint = self._provider.fingerprint(primer, context)
        meta_payload = self._normalize_meta(meta)

        lock = self._get_lock(group_id)
        async with lock:
            ext_lock = await self._acquire_external_lock(group_id)
            try:
                handle = await self.get(group_id)
                if handle is not None:
                    if handle.fingerprint != fingerprint:
                        logger.debug(
                            "Cache fingerprint mismatch; invalidating",
                            group_id=group_id,
                            provider=self._provider.name,
                        )
                        await self._invalidate(handle)
                    elif self._is_expired(handle):
                        logger.debug(
                            "Cache handle expired; invalidating",
                            group_id=group_id,
                            provider=self._provider.name,
                        )
                        await self._invalidate(handle)
                    else:
                        handle = await self._maybe_update_meta(handle, meta_payload)
                        if handle.provider_ref is not None:
                            await self._wait_ready(handle.provider_ref, wait_ready_timeout_s)
                        logger.debug(
                            "Cache hit",
                            group_id=group_id,
                            provider=self._provider.name,
                            mode=handle.mode.value,
                        )
                        return handle, created

                provider_ref = await self._provider.create(primer, context)
                mode = CacheMode.EXPLICIT if provider_ref is not None else CacheMode.IMPLICIT_PREFIX
                new_handle = CacheHandle(
                    group_id=group_id,
                    provider=self._provider.name,
                    mode=mode,
                    fingerprint=fingerprint,
                    provider_ref=provider_ref,
                    created_at=self._time_fn(),
                    handle_ttl_s=handle_ttl_s,
                    meta=meta_payload,
                )
                await self._save(new_handle)
                if provider_ref is not None:
                    await self._wait_ready(provider_ref, wait_ready_timeout_s)
                created = True
                logger.debug(
                    "Cache created",
                    group_id=group_id,
                    provider=self._provider.name,
                    mode=mode.value,
                )
                return new_handle, created
            finally:
                if ext_lock is not None:
                    await ext_lock.release()

    async def get(self, group_id: str) -> CacheHandle | None:
        if self._storage is None:
            return self._local.get(group_id)
        return await self._storage.load(group_id)

    async def touch(self, group_id: str) -> CacheHandle | None:
        handle = await self.get(group_id)
        if handle is None:
            return None
        updated = dc_replace(handle, created_at=self._time_fn())
        await self._save(updated)
        return updated

    async def close(self, group_id: str) -> None:
        if self._storage is None:
            self._local.pop(group_id, None)
            return
        await self._storage.delete(group_id)

    async def attach_provider_ref(
        self,
        group_id: str,
        provider_ref: str,
        expected_fingerprint: str,
        expected_created_at: float,
        *,
        replace: bool = False,
    ) -> bool:
        """Attach provider_ref to an existing handle if it still matches expectations."""

        lock = self._get_lock(group_id)
        async with lock:
            ext_lock = await self._acquire_external_lock(group_id)
            try:
                handle = await self.get(group_id)
                if handle is None:
                    return False
                if handle.fingerprint != expected_fingerprint:
                    return False
                if not self._created_at_matches(handle.created_at, expected_created_at):
                    return False
                if self._is_expired(handle):
                    return False
                if handle.provider_ref == provider_ref:
                    return True
                if handle.provider_ref is not None and not replace:
                    return False
                updated = dc_replace(handle, provider_ref=provider_ref)
                await self._save(updated)
                return True
            finally:
                if ext_lock is not None:
                    await ext_lock.release()

    @property
    def invalidation_errors(self) -> int:
        return self._invalidation_errors

    def _get_lock(self, group_id: str) -> asyncio.Lock:
        lock = self._locks.get(group_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[group_id] = lock
        self._locks.move_to_end(group_id)
        self._trim_locks()
        return lock

    def _trim_locks(self) -> None:
        if len(self._locks) <= self._max_locks:
            return
        for key in list(self._locks.keys()):
            lock = self._locks[key]
            if lock.locked():
                continue
            self._locks.pop(key, None)
            if len(self._locks) <= self._max_locks:
                break

    async def _acquire_external_lock(self, group_id: str) -> CacheLock | None:
        if self._storage is None:
            return None
        acquire = getattr(self._storage, "acquire_lock", None)
        if acquire is None:
            return None
        return await acquire(group_id, self._lock_ttl_s)

    async def _save(self, handle: CacheHandle) -> None:
        if self._storage is None:
            self._local[handle.group_id] = handle
            return
        await self._storage.save(handle)

    async def _maybe_update_meta(
        self,
        handle: CacheHandle,
        updates: Mapping[str, Any] | None,
    ) -> CacheHandle:
        if not updates:
            return handle
        existing = dict(handle.meta) if handle.meta else {}
        changed = False
        for key, value in updates.items():
            if key in existing:
                continue
            existing[key] = value
            changed = True
        if not changed:
            return handle
        updated = dc_replace(handle, meta=existing)
        await self._save(updated)
        return updated

    @staticmethod
    def _normalize_meta(meta: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
        if not meta:
            return None
        return dict(meta)

    async def _invalidate(self, handle: CacheHandle) -> None:
        if handle.provider_ref is not None:
            try:
                await self._provider.invalidate(handle.provider_ref)
            except Exception:
                self._invalidation_errors += 1
                logger.exception(
                    "Cache provider invalidation failed",
                    group_id=handle.group_id,
                    provider=self._provider.name,
                    provider_ref=handle.provider_ref,
                )
        if self._storage is None:
            self._local.pop(handle.group_id, None)
            return
        await self._storage.delete(handle.group_id)

    def _is_expired(self, handle: CacheHandle) -> bool:
        if handle.handle_ttl_s is None:
            return False
        return (self._time_fn() - handle.created_at) > handle.handle_ttl_s

    def _created_at_matches(self, actual: float, expected: float) -> bool:
        return math.isclose(actual, expected, rel_tol=0.0, abs_tol=self._created_at_tolerance_s)

    async def _wait_ready(self, provider_ref: str, timeout_s: float | None) -> None:
        if timeout_s is None:
            await self._provider.wait_ready(provider_ref, timeout_s=None)
            return
        start = self._time_fn()
        delay = self._backoff_initial_s
        while True:
            remaining = timeout_s - (self._time_fn() - start)
            if remaining <= 0:
                raise CacheExpired(f"cache not ready within {timeout_s}s")
            try:
                await self._provider.wait_ready(provider_ref, timeout_s=min(remaining, delay))
                return
            except TimeoutError:
                logger.debug(
                    "Cache provider wait_ready timed out; backing off",
                    provider_ref=provider_ref,
                    remaining=remaining,
                    delay=delay,
                    timeout_s=timeout_s,
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, self._backoff_max_s)
