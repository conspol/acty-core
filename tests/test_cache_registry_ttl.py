import pytest

from acty_core.cache import CacheRegistry, InMemoryStorage, SQLiteStorage
from acty_core.cache.handle import CacheHandle, CacheMode
from acty_core.core.errors import CacheExpired


class DummyProvider:
    def __init__(self) -> None:
        self.name = "dummy"
        self.create_calls = 0
        self.invalidate_calls: list[str] = []

    def fingerprint(self, primer, context=None) -> str:
        return f"fp:{primer}"

    async def create(self, primer, context=None):
        self.create_calls += 1
        return f"ref:{primer}"

    async def wait_ready(self, provider_ref, timeout_s=None) -> None:
        return None

    async def invalidate(self, provider_ref):
        self.invalidate_calls.append(provider_ref)


class SlowReadyProvider(DummyProvider):
    def __init__(self) -> None:
        super().__init__()
        self._ready_after = 0

    async def wait_ready(self, provider_ref, timeout_s=None) -> None:
        if self._ready_after > 0:
            self._ready_after -= 1
            raise TimeoutError("not ready yet")


@pytest.mark.asyncio
async def test_registry_ttl_expiry_with_inmemory_storage(fake_clock_factory) -> None:
    clock = fake_clock_factory(start=0.0)
    provider = DummyProvider()
    storage = InMemoryStorage(time_fn=clock.time)

    registry = CacheRegistry(provider, storage=storage, time_fn=clock.time)
    handle1, created1 = await registry.get_or_create_with_status(
        "g1",
        primer="p1",
        handle_ttl_s=5.0,
    )
    assert created1 is True
    assert handle1.created_at == 0.0
    assert provider.create_calls == 1

    clock.advance(10.0)
    registry2 = CacheRegistry(provider, storage=storage, time_fn=clock.time)
    handle2, created2 = await registry2.get_or_create_with_status(
        "g1",
        primer="p1",
        handle_ttl_s=5.0,
    )

    assert created2 is True
    assert provider.create_calls == 2
    assert provider.invalidate_calls == ["ref:p1"]
    assert handle2.created_at == 10.0
    assert await storage.load("g1") == handle2


@pytest.mark.asyncio
async def test_registry_ttl_expiry_with_sqlite_storage(tmp_path, fake_clock_factory) -> None:
    clock = fake_clock_factory(start=0.0)
    provider = DummyProvider()
    storage = SQLiteStorage(str(tmp_path / "cache.db"), time_fn=clock.time)
    statements: list[str] = []
    storage._conn.set_trace_callback(statements.append)

    registry = CacheRegistry(provider, storage=storage, time_fn=clock.time)
    handle1, created1 = await registry.get_or_create_with_status(
        "g1",
        primer="p1",
        handle_ttl_s=5.0,
    )
    assert created1 is True
    assert handle1.created_at == 0.0

    clock.advance(10.0)
    statements.clear()
    registry2 = CacheRegistry(provider, storage=storage, time_fn=clock.time)
    handle2, created2 = await registry2.get_or_create_with_status(
        "g1",
        primer="p1",
        handle_ttl_s=5.0,
    )

    assert created2 is True
    assert provider.create_calls == 2
    assert provider.invalidate_calls == ["ref:p1"]
    assert any("DELETE FROM cache_handles" in statement for statement in statements)
    delete_idx = next(
        idx for idx, statement in enumerate(statements) if "DELETE FROM cache_handles" in statement
    )
    insert_idx = next(
        idx for idx, statement in enumerate(statements) if "INSERT INTO cache_handles" in statement
    )
    assert delete_idx < insert_idx
    assert handle2.created_at == 10.0
    await storage.close()


@pytest.mark.asyncio
async def test_registry_ttl_no_access_does_not_cleanup_sqlite(tmp_path, fake_clock_factory) -> None:
    clock = fake_clock_factory(start=0.0)
    provider = DummyProvider()
    storage = SQLiteStorage(str(tmp_path / "cache.db"), time_fn=clock.time)
    handle = CacheHandle(
        group_id="g-expired",
        provider="dummy",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp:payload",
        provider_ref="ref:payload",
        created_at=0.0,
        handle_ttl_s=5.0,
    )
    await storage.save(handle)
    await storage.close()

    clock.advance(10.0)
    storage2 = SQLiteStorage(str(tmp_path / "cache.db"), time_fn=clock.time)
    stored = await storage2.load("g-expired")
    assert stored == handle
    await storage2.close()


@pytest.mark.asyncio
async def test_registry_ttl_no_delete_when_not_expired_sqlite(tmp_path, fake_clock_factory) -> None:
    clock = fake_clock_factory(start=0.0)
    provider = DummyProvider()
    storage = SQLiteStorage(str(tmp_path / "cache.db"), time_fn=clock.time)
    statements: list[str] = []
    storage._conn.set_trace_callback(statements.append)

    registry = CacheRegistry(provider, storage=storage, time_fn=clock.time)
    handle1, created1 = await registry.get_or_create_with_status(
        "g1",
        primer="p1",
        handle_ttl_s=10.0,
    )
    assert created1 is True
    assert handle1.created_at == 0.0

    clock.advance(5.0)
    statements.clear()
    registry2 = CacheRegistry(provider, storage=storage, time_fn=clock.time)
    handle2, created2 = await registry2.get_or_create_with_status(
        "g1",
        primer="p1",
        handle_ttl_s=10.0,
    )

    assert created2 is False
    assert handle2 == handle1
    assert provider.invalidate_calls == []
    assert not any("DELETE FROM cache_handles" in statement for statement in statements)
    await storage.close()


@pytest.mark.asyncio
async def test_registry_ttl_touch_resets_expiry(fake_clock_factory) -> None:
    clock = fake_clock_factory(start=0.0)
    provider = DummyProvider()
    storage = InMemoryStorage(time_fn=clock.time)
    handle = CacheHandle(
        group_id="g-touch",
        provider="dummy",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp:payload",
        provider_ref="ref:payload",
        created_at=0.0,
        handle_ttl_s=5.0,
    )
    await storage.save(handle)
    registry = CacheRegistry(provider, storage=storage, time_fn=clock.time)

    clock.advance(3.0)
    touched = await registry.touch("g-touch")
    assert touched is not None
    assert touched.created_at == 3.0

    clock.advance(4.0)
    handle2, created2 = await registry.get_or_create_with_status(
        "g-touch",
        primer="payload",
        handle_ttl_s=5.0,
    )
    assert created2 is False
    assert handle2.created_at == 3.0
    assert provider.invalidate_calls == []


@pytest.mark.asyncio
async def test_registry_ttl_expiry_wait_ready_timeout(fake_clock_factory) -> None:
    clock = fake_clock_factory(start=0.0)
    provider = SlowReadyProvider()
    storage = InMemoryStorage(time_fn=clock.time)
    registry = CacheRegistry(provider, storage=storage, time_fn=clock.time, backoff_initial_s=0.0)

    handle1, created1 = await registry.get_or_create_with_status(
        "g-wait",
        primer="payload",
        handle_ttl_s=5.0,
    )
    assert created1 is True
    assert handle1.created_at == 0.0

    clock.advance(10.0)
    provider._ready_after = 5
    with pytest.raises(CacheExpired):
        await registry.get_or_create_with_status(
            "g-wait",
            primer="payload",
            handle_ttl_s=5.0,
            wait_ready_timeout_s=0.0,
        )
    assert provider.invalidate_calls == ["ref:payload"]
