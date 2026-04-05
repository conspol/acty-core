import asyncio

import pytest

from acty_core.cache import CacheHandle, CacheMode, InMemoryStorage, SQLiteStorage


@pytest.mark.asyncio
async def test_inmemory_storage_crud_and_locks() -> None:
    now = {"t": 0.0}
    storage = InMemoryStorage(time_fn=lambda: now["t"])
    handle = CacheHandle(
        group_id="g1",
        provider="p",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp",
        provider_ref="ref",
        created_at=0.0,
    )

    await storage.save(handle)
    assert await storage.load("g1") == handle
    assert await storage.list_all() == [handle]

    lock = await storage.acquire_lock("g1", ttl_s=10.0)
    assert lock is not None
    assert await storage.acquire_lock("g1", ttl_s=10.0) is None

    await lock.release()
    assert await storage.acquire_lock("g1", ttl_s=10.0) is not None

    await storage.delete("g1")
    assert await storage.load("g1") is None


@pytest.mark.asyncio
async def test_inmemory_lock_expires() -> None:
    now = {"t": 0.0}
    storage = InMemoryStorage(time_fn=lambda: now["t"])

    lock = await storage.acquire_lock("g1", ttl_s=1.0)
    assert lock is not None
    now["t"] = 2.0
    assert await storage.acquire_lock("g1", ttl_s=1.0) is not None


@pytest.mark.asyncio
async def test_sqlite_storage_crud_and_lock(tmp_path) -> None:
    path = tmp_path / "cache.db"
    storage = SQLiteStorage(str(path))

    handle = CacheHandle(
        group_id="g1",
        provider="p",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp",
        provider_ref="ref",
        created_at=1.0,
        meta={"x": 1},
    )
    await storage.save(handle)
    assert await storage.load("g1") == handle
    assert await storage.list_all() == [handle]

    lock = await storage.acquire_lock("g1", ttl_s=10.0)
    assert lock is not None
    assert await storage.acquire_lock("g1", ttl_s=10.0) is None
    await lock.release()
    assert await storage.acquire_lock("g1", ttl_s=10.0) is not None

    await storage.delete("g1")
    assert await storage.load("g1") is None
    await storage.close()


@pytest.mark.asyncio
async def test_sqlite_storage_persists_between_instances(tmp_path) -> None:
    path = tmp_path / "cache2.db"
    storage = SQLiteStorage(str(path))
    handle = CacheHandle(
        group_id="g2",
        provider="p",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp2",
        provider_ref="ref2",
        created_at=2.0,
    )
    await storage.save(handle)
    await storage.close()

    storage2 = SQLiteStorage(str(path))
    assert await storage2.load("g2") == handle
    await storage2.close()
