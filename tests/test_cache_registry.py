import asyncio
from dataclasses import replace as dc_replace

import pytest

from acty_core.cache import CacheHandle, CacheMode, CacheRegistry
from acty_core.core.errors import CacheExpired


class DummyProvider:
    def __init__(self) -> None:
        self.name = "dummy"
        self.create_calls = 0
        self.invalidate_calls: list[str] = []
        self.wait_ready_calls = 0
        self.fingerprint_calls = 0
        self._ready_after = 0

    def fingerprint(self, primer, context=None) -> str:
        self.fingerprint_calls += 1
        return f"fp:{primer}"

    async def create(self, primer, context=None):
        self.create_calls += 1
        return f"ref:{primer}"

    async def wait_ready(self, provider_ref, timeout_s=None):
        self.wait_ready_calls += 1
        if self._ready_after > 0:
            self._ready_after -= 1
            raise TimeoutError("not ready yet")

    async def invalidate(self, provider_ref):
        self.invalidate_calls.append(provider_ref)


class FailingInvalidateProvider(DummyProvider):
    async def invalidate(self, provider_ref):
        self.invalidate_calls.append(provider_ref)
        raise RuntimeError("invalidate failed")


class DummyLock:
    def __init__(self) -> None:
        self.released = False

    async def release(self) -> None:
        self.released = True


class InMemoryStorage:
    def __init__(self) -> None:
        self.items: dict[str, CacheHandle] = {}
        self.lock = DummyLock()
        self.acquire_calls = 0

    async def save(self, handle: CacheHandle) -> None:
        self.items[handle.group_id] = handle

    async def load(self, group_id: str) -> CacheHandle | None:
        return self.items.get(group_id)

    async def delete(self, group_id: str) -> None:
        self.items.pop(group_id, None)

    async def list_all(self) -> list[CacheHandle]:
        return list(self.items.values())

    async def acquire_lock(self, group_id: str, ttl_s: float):
        self.acquire_calls += 1
        return self.lock


class RoundingStorage:
    """Storage that rounds created_at on load to simulate float drift."""

    def __init__(self) -> None:
        self.items: dict[str, CacheHandle] = {}
        self.lock = DummyLock()

    async def save(self, handle: CacheHandle) -> None:
        self.items[handle.group_id] = handle

    async def load(self, group_id: str) -> CacheHandle | None:
        handle = self.items.get(group_id)
        if handle is None:
            return None
        rounded = round(handle.created_at, 3)
        if rounded == handle.created_at:
            return handle
        return dc_replace(handle, created_at=rounded)

    async def delete(self, group_id: str) -> None:
        self.items.pop(group_id, None)

    async def list_all(self) -> list[CacheHandle]:
        return list(self.items.values())

    async def acquire_lock(self, group_id: str, ttl_s: float):
        return self.lock


@pytest.mark.asyncio
async def test_registry_creates_and_reuses_handle() -> None:
    provider = DummyProvider()
    storage = InMemoryStorage()
    registry = CacheRegistry(provider, storage=storage, time_fn=lambda: 10.0)

    handle, created = await registry.get_or_create_with_status("g1", primer="p1")
    assert handle.mode is CacheMode.EXPLICIT
    assert handle.provider_ref == "ref:p1"
    assert provider.create_calls == 1
    assert created is True

    second, created_second = await registry.get_or_create_with_status("g1", primer="p1")
    assert second == handle
    assert provider.create_calls == 1
    assert created_second is False


@pytest.mark.asyncio
async def test_registry_invalidates_on_fingerprint_mismatch() -> None:
    provider = DummyProvider()
    storage = InMemoryStorage()
    existing = CacheHandle(
        group_id="g2",
        provider="dummy",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp:old",
        provider_ref="ref:old",
        created_at=0.0,
    )
    await storage.save(existing)
    registry = CacheRegistry(provider, storage=storage, time_fn=lambda: 0.0)

    handle = await registry.get_or_create("g2", primer="new")

    assert provider.invalidate_calls == ["ref:old"]
    assert handle.fingerprint == "fp:new"


@pytest.mark.asyncio
async def test_registry_invalidates_on_expiration() -> None:
    provider = DummyProvider()
    storage = InMemoryStorage()
    existing = CacheHandle(
        group_id="g3",
        provider="dummy",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp:p3",
        provider_ref="ref:p3",
        created_at=0.0,
        handle_ttl_s=5.0,
    )
    await storage.save(existing)
    registry = CacheRegistry(provider, storage=storage, time_fn=lambda: 10.0)

    handle = await registry.get_or_create("g3", primer="p3")
    assert provider.invalidate_calls == ["ref:p3"]
    assert handle.created_at == 10.0


@pytest.mark.asyncio
async def test_registry_wait_ready_with_backoff() -> None:
    provider = DummyProvider()
    provider._ready_after = 2
    registry = CacheRegistry(provider, time_fn=lambda: 0.0, backoff_initial_s=0.0)

    handle = await registry.get_or_create("g4", primer="p4", wait_ready_timeout_s=1.0)
    assert handle.provider_ref == "ref:p4"
    assert provider.wait_ready_calls >= 3


@pytest.mark.asyncio
async def test_registry_wait_ready_timeout_raises() -> None:
    provider = DummyProvider()
    provider._ready_after = 100
    registry = CacheRegistry(provider, time_fn=lambda: 0.0, backoff_initial_s=0.0)

    with pytest.raises(CacheExpired):
        await registry.get_or_create("g5", primer="p5", wait_ready_timeout_s=0.0)


@pytest.mark.asyncio
async def test_registry_single_flight_create() -> None:
    provider = DummyProvider()
    created = asyncio.Event()

    async def slow_create(primer, context=None):
        provider.create_calls += 1
        if not created.is_set():
            created.set()
            # Brief pause allows a concurrent waiter to enter the single-flight path.
            await asyncio.sleep(0.01)
        return f"ref:{primer}"

    provider.create = slow_create  # type: ignore[assignment]
    registry = CacheRegistry(provider)

    async def run():
        return await registry.get_or_create("g6", primer="p6")

    handle1, handle2 = await asyncio.gather(run(), run())
    assert handle1.provider_ref == "ref:p6"
    assert handle2.provider_ref == "ref:p6"
    assert provider.create_calls == 1


@pytest.mark.asyncio
async def test_registry_external_lock_released() -> None:
    provider = DummyProvider()
    storage = InMemoryStorage()
    registry = CacheRegistry(provider, storage=storage)

    await registry.get_or_create("g7", primer="p7")
    assert storage.acquire_calls == 1
    assert storage.lock.released is True


@pytest.mark.asyncio
async def test_registry_touch_updates_timestamp() -> None:
    provider = DummyProvider()
    storage = InMemoryStorage()
    handle = CacheHandle(
        group_id="g8",
        provider="dummy",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp:p8",
        provider_ref="ref:p8",
        created_at=0.0,
    )
    await storage.save(handle)
    current = {"t": 5.0}
    registry = CacheRegistry(provider, storage=storage, time_fn=lambda: current["t"])

    updated = await registry.touch("g8")
    assert updated is not None
    assert updated.created_at == 5.0


@pytest.mark.asyncio
async def test_registry_invalidation_errors_recorded() -> None:
    provider = FailingInvalidateProvider()
    storage = InMemoryStorage()
    existing = CacheHandle(
        group_id="g9",
        provider="dummy",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp:old",
        provider_ref="ref:old",
        created_at=0.0,
    )
    await storage.save(existing)
    registry = CacheRegistry(provider, storage=storage, time_fn=lambda: 0.0)

    await registry.get_or_create("g9", primer="new")

    assert registry.invalidation_errors == 1


@pytest.mark.asyncio
async def test_attach_provider_ref_tolerates_created_at_roundtrip() -> None:
    class NoRefProvider(DummyProvider):
        async def create(self, primer, context=None):
            self.create_calls += 1
            return None

    provider = NoRefProvider()
    storage = RoundingStorage()
    registry = CacheRegistry(provider, storage=storage, time_fn=lambda: 0.123456)

    handle, created = await registry.get_or_create_with_status("g-round", primer="p-round")
    assert created is True

    updated = await registry.attach_provider_ref(
        "g-round",
        "ref-round",
        expected_fingerprint=handle.fingerprint,
        expected_created_at=handle.created_at,
    )
    assert updated is True
