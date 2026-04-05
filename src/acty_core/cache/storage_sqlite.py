"""SQLite cache storage backend."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
import time
import uuid
from typing import Any, Callable

from acty_core.cache.handle import CacheHandle, CacheMode


class SQLiteLock:
    def __init__(self, storage: "SQLiteStorage", group_id: str, token: str) -> None:
        self._storage = storage
        self._group_id = group_id
        self._token = token

    async def release(self) -> None:
        await self._storage._release_lock(self._group_id, self._token)


class SQLiteStorage:
    """SQLite-backed CacheStorage implementation."""

    def __init__(self, path: str, *, time_fn: Callable[[], float] = time.time) -> None:
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        self._time_fn = time_fn
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS cache_handles (
                    group_id TEXT PRIMARY KEY,
                    provider TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    fingerprint TEXT NOT NULL,
                    provider_ref TEXT,
                    created_at REAL NOT NULL,
                    handle_ttl_s REAL,
                    meta_json TEXT
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS cache_locks (
                    group_id TEXT PRIMARY KEY,
                    token TEXT NOT NULL,
                    expires_at REAL NOT NULL
                )
                """
            )
            self._conn.commit()

    async def close(self) -> None:
        await asyncio.to_thread(self._close_sync)

    async def save(self, handle: CacheHandle) -> None:
        await asyncio.to_thread(self._save_sync, handle)

    async def load(self, group_id: str) -> CacheHandle | None:
        return await asyncio.to_thread(self._load_sync, group_id)

    async def delete(self, group_id: str) -> None:
        await asyncio.to_thread(self._delete_sync, group_id)

    async def list_all(self) -> list[CacheHandle]:
        return await asyncio.to_thread(self._list_all_sync)

    async def acquire_lock(self, group_id: str, ttl_s: float):
        return await asyncio.to_thread(self._acquire_lock_sync, group_id, ttl_s)

    async def _release_lock(self, group_id: str, token: str) -> None:
        await asyncio.to_thread(self._release_lock_sync, group_id, token)

    def _close_sync(self) -> None:
        with self._lock:
            self._conn.close()

    def _save_sync(self, handle: CacheHandle) -> None:
        meta_json = json.dumps(handle.meta) if handle.meta is not None else None
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO cache_handles (
                    group_id, provider, mode, fingerprint, provider_ref,
                    created_at, handle_ttl_s, meta_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(group_id) DO UPDATE SET
                    provider=excluded.provider,
                    mode=excluded.mode,
                    fingerprint=excluded.fingerprint,
                    provider_ref=excluded.provider_ref,
                    created_at=excluded.created_at,
                    handle_ttl_s=excluded.handle_ttl_s,
                    meta_json=excluded.meta_json
                """,
                (
                    handle.group_id,
                    handle.provider,
                    handle.mode.value,
                    handle.fingerprint,
                    handle.provider_ref,
                    handle.created_at,
                    handle.handle_ttl_s,
                    meta_json,
                ),
            )
            self._conn.commit()

    def _load_sync(self, group_id: str) -> CacheHandle | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM cache_handles WHERE group_id = ?",
                (group_id,),
            ).fetchone()
        if row is None:
            return None
        return self._row_to_handle(row)

    def _delete_sync(self, group_id: str) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM cache_handles WHERE group_id = ?", (group_id,))
            self._conn.commit()

    def _list_all_sync(self) -> list[CacheHandle]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM cache_handles").fetchall()
        return [self._row_to_handle(row) for row in rows]

    def _row_to_handle(self, row: sqlite3.Row) -> CacheHandle:
        meta: dict[str, Any] | None = None
        if row["meta_json"]:
            meta = json.loads(row["meta_json"])
        return CacheHandle(
            group_id=row["group_id"],
            provider=row["provider"],
            mode=CacheMode(row["mode"]),
            fingerprint=row["fingerprint"],
            provider_ref=row["provider_ref"],
            created_at=row["created_at"],
            handle_ttl_s=row["handle_ttl_s"],
            meta=meta,
        )

    def _acquire_lock_sync(self, group_id: str, ttl_s: float) -> SQLiteLock | None:
        now = self._time_fn()
        token = uuid.uuid4().hex
        expires_at = now + ttl_s
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            row = self._conn.execute(
                "SELECT token, expires_at FROM cache_locks WHERE group_id = ?",
                (group_id,),
            ).fetchone()
            if row and row["expires_at"] > now:
                self._conn.execute("ROLLBACK")
                return None
            self._conn.execute(
                """
                INSERT INTO cache_locks (group_id, token, expires_at)
                VALUES (?, ?, ?)
                ON CONFLICT(group_id) DO UPDATE SET
                    token=excluded.token,
                    expires_at=excluded.expires_at
                """,
                (group_id, token, expires_at),
            )
            self._conn.commit()
        return SQLiteLock(self, group_id, token)

    def _release_lock_sync(self, group_id: str, token: str) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM cache_locks WHERE group_id = ? AND token = ?",
                (group_id, token),
            )
            self._conn.commit()
