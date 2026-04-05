import asyncio

import pytest

from acty_core.cache import CacheHandle, CacheMode, CacheRegistry, InMemoryStorage
from acty_core.lifecycle import GroupLifecycleController, GroupSpec, GroupTaskKind


class DummyProvider:
    def __init__(self) -> None:
        self.name = "dummy"
        self.create_calls = 0
        self.fingerprint_calls: list[tuple[object, object | None]] = []

    def fingerprint(self, primer, context=None) -> str:
        self.fingerprint_calls.append((primer, context))
        return f"fp:{primer}"

    async def create(self, primer, context=None):
        self.create_calls += 1
        return f"ref:{primer}"

    async def wait_ready(self, provider_ref, timeout_s=None):
        return None

    async def invalidate(self, provider_ref):
        return None


async def _next_job(controller: GroupLifecycleController, timeout: float = 0.1):
    return await asyncio.wait_for(controller.stream_jobs().__anext__(), timeout=timeout)


@pytest.mark.asyncio
async def test_cache_hit_enqueues_primer_and_followers() -> None:
    provider = DummyProvider()
    storage = InMemoryStorage()
    existing = CacheHandle(
        group_id="cache-g1",
        provider="dummy",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp:primer",
        provider_ref="ref:primer",
        created_at=0.0,
    )
    await storage.save(existing)
    registry = CacheRegistry(provider, storage=storage)

    controller = GroupLifecycleController(cache_registry=registry)
    spec = GroupSpec(
        group_id="g1",
        followers_total=1,
        warm_delay_s=0.0,
        cache_group_id="cache-g1",
        primer_content="primer",
    )
    await controller.add_group(spec)
    await asyncio.sleep(0)

    primer = await _next_job(controller)
    assert primer.kind == GroupTaskKind.PRIMER.value
    assert provider.create_calls == 0
    assert primer.cache_handle == existing

    handle = await controller.get_cache_handle("g1")
    assert handle is not None
    assert handle.group_id == "cache-g1"

    await controller.mark_primer_started("g1")
    await controller.mark_primer_done("g1")
    await asyncio.sleep(0)

    follower = await _next_job(controller)
    assert follower.kind == GroupTaskKind.FOLLOWER.value
    assert follower.cache_handle == existing
    await controller.mark_follower_done("g1")
    await controller.close()


@pytest.mark.asyncio
async def test_cache_miss_enqueues_primer() -> None:
    provider = DummyProvider()
    storage = InMemoryStorage()
    registry = CacheRegistry(provider, storage=storage)

    controller = GroupLifecycleController(cache_registry=registry)
    spec = GroupSpec(
        group_id="g2",
        followers_total=1,
        warm_delay_s=0.0,
        primer_content="primer",
    )
    await controller.add_group(spec)

    primer = await _next_job(controller)
    assert primer.kind == GroupTaskKind.PRIMER.value
    assert provider.create_calls == 1

    await controller.mark_primer_started("g2")
    await controller.mark_primer_done("g2")
    await asyncio.sleep(0)

    dep = await _next_job(controller)
    assert dep.kind == GroupTaskKind.FOLLOWER.value
    await controller.mark_follower_done("g2")
    await controller.close()


@pytest.mark.asyncio
async def test_cache_hit_open_group_add_followers() -> None:
    provider = DummyProvider()
    storage = InMemoryStorage()
    existing = CacheHandle(
        group_id="cache-g3",
        provider="dummy",
        mode=CacheMode.EXPLICIT,
        fingerprint="fp:primer",
        provider_ref="ref:primer",
        created_at=0.0,
    )
    await storage.save(existing)
    registry = CacheRegistry(provider, storage=storage)

    controller = GroupLifecycleController(cache_registry=registry)
    spec = GroupSpec(
        group_id="g3",
        followers_total=None,
        warm_delay_s=0.0,
        cache_group_id="cache-g3",
        primer_content="primer",
    )
    await controller.add_group(spec)
    await controller.add_followers("g3", [{"x": 1}])
    await asyncio.sleep(0)

    primer = await _next_job(controller)
    assert primer.kind == GroupTaskKind.PRIMER.value
    await controller.mark_primer_started("g3")
    await controller.mark_primer_done("g3")
    await asyncio.sleep(0)

    dep = await _next_job(controller)
    assert dep.kind == GroupTaskKind.FOLLOWER.value
    assert dep.payload == {"x": 1}
    await controller.mark_follower_done("g3")
    await controller.close_group("g3")
    await controller.close()


@pytest.mark.asyncio
async def test_primer_content_callable_used_for_fingerprint() -> None:
    provider = DummyProvider()
    registry = CacheRegistry(provider)
    controller = GroupLifecycleController(cache_registry=registry)

    spec = GroupSpec(
        group_id="g4",
        followers_total=0,
        warm_delay_s=0.0,
        payload={"primer": "payload"},
        primer_content=lambda: "callable-primer",
    )
    await controller.add_group(spec)
    await asyncio.sleep(0)

    assert provider.fingerprint_calls[0][0] == "callable-primer"
    await controller.close()
