import dataclasses

import pytest

from acty_core.cache import CacheHandle, CacheMode


def test_cache_mode_values() -> None:
    assert CacheMode.IMPLICIT_PREFIX.value == "implicit_prefix"
    assert CacheMode.EXPLICIT.value == "explicit"


def test_cache_handle_fields() -> None:
    handle = CacheHandle(
        group_id="g1",
        provider="fake",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp",
        provider_ref="ref-1",
        created_at=0.0,
        handle_ttl_s=60.0,
        meta={"x": 1},
    )

    assert handle.group_id == "g1"
    assert handle.mode is CacheMode.EXPLICIT
    assert handle.provider_ref == "ref-1"


def test_cache_handle_defaults_and_frozen() -> None:
    handle = CacheHandle(
        group_id="g2",
        provider="fake",
        mode=CacheMode.IMPLICIT_PREFIX,
        fingerprint="fp",
        provider_ref=None,
        created_at=1.0,
    )

    assert handle.handle_ttl_s is None
    assert handle.meta is None
    with pytest.raises(dataclasses.FrozenInstanceError):
        handle.provider = "other"


@pytest.mark.asyncio
async def test_cache_provider_protocol_contract() -> None:
    calls: list[tuple[str, str]] = []

    class DummyProvider:
        name = "dummy"

        def fingerprint(self, primer, context=None):
            calls.append(("fingerprint", str(primer)))
            return "fp"

        async def create(self, primer, context=None):
            calls.append(("create", str(primer)))
            return "ref-1"

        async def wait_ready(self, provider_ref, timeout_s=None):
            calls.append(("wait_ready", provider_ref))

        async def invalidate(self, provider_ref):
            calls.append(("invalidate", provider_ref))

    provider = DummyProvider()
    fp = provider.fingerprint("p1", {"x": 1})
    assert fp == "fp"
    ref = await provider.create("p1")
    assert ref == "ref-1"
    await provider.wait_ready(ref, timeout_s=0.01)
    await provider.invalidate(ref)

    assert calls == [
        ("fingerprint", "p1"),
        ("create", "p1"),
        ("wait_ready", "ref-1"),
        ("invalidate", "ref-1"),
    ]


@pytest.mark.asyncio
async def test_cache_storage_protocol_contract() -> None:
    class DummyLock:
        def __init__(self) -> None:
            self.released = False

        async def release(self) -> None:
            self.released = True

    class DummyStorage:
        def __init__(self) -> None:
            self._items: dict[str, CacheHandle] = {}
            self._lock = DummyLock()

        async def save(self, handle: CacheHandle) -> None:
            self._items[handle.group_id] = handle

        async def load(self, group_id: str) -> CacheHandle | None:
            return self._items.get(group_id)

        async def delete(self, group_id: str) -> None:
            self._items.pop(group_id, None)

        async def list_all(self) -> list[CacheHandle]:
            return list(self._items.values())

        async def acquire_lock(self, group_id: str, ttl_s: float):
            return self._lock

    storage = DummyStorage()
    handle = CacheHandle(
        group_id="g1",
        provider="dummy",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp",
        provider_ref="ref",
        created_at=0.0,
    )
    await storage.save(handle)
    loaded = await storage.load("g1")
    assert loaded == handle
    assert await storage.list_all() == [handle]

    lock = await storage.acquire_lock("g1", ttl_s=1.0)
    assert lock is not None
    await lock.release()
    assert lock.released is True

    await storage.delete("g1")
    assert await storage.load("g1") is None
