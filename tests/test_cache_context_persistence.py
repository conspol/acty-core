import asyncio

import pytest

from acty_core.cache import CacheRegistry, InMemoryStorage
from acty_core.cache.handle import CacheHandle, CacheMode
from acty_core.lifecycle import GroupLifecycleController, GroupSpec, GroupTaskKind


class DummyProvider:
    def __init__(self, *, explicit_ref: bool = True) -> None:
        self.name = "dummy"
        self.create_calls = 0
        self.invalidate_calls: list[str] = []
        self._explicit_ref = explicit_ref

    def fingerprint(self, primer, context=None) -> str:
        return f"fp:{primer}"

    async def create(self, primer, context=None):
        self.create_calls += 1
        if self._explicit_ref:
            return f"ref:{primer}"
        return None

    async def wait_ready(self, provider_ref, timeout_s=None):
        return None

    async def invalidate(self, provider_ref):
        self.invalidate_calls.append(provider_ref)


async def _next_job(controller: GroupLifecycleController, timeout: float = 0.1):
    return await asyncio.wait_for(controller.stream_jobs().__anext__(), timeout=timeout)


@pytest.mark.asyncio
async def test_group_context_persists_and_hydrates_on_cache_hit() -> None:
    provider = DummyProvider()
    storage = InMemoryStorage()
    registry = CacheRegistry(provider, storage=storage, time_fn=lambda: 0.0)

    controller = GroupLifecycleController(cache_registry=registry)
    context = {"tenant": "acme"}
    spec = GroupSpec(
        group_id="g1",
        followers_total=0,
        warm_delay_s=0.0,
        payload={"p": 1},
        primer_content="primer",
        group_context=context,
    )
    await controller.add_group(spec)
    primer = await _next_job(controller)
    assert primer.kind == GroupTaskKind.PRIMER.value
    assert primer.context is not None
    assert primer.context["group_context"] == context

    handle = await registry.get("g1")
    assert handle is not None
    assert handle.meta is not None
    assert handle.meta["group_context"] == context
    await controller.close()

    controller2 = GroupLifecycleController(cache_registry=registry)
    spec2 = GroupSpec(
        group_id="g1",
        followers_total=0,
        warm_delay_s=0.0,
        payload={"p": 1},
        primer_content="primer",
    )
    await controller2.add_group(spec2)
    primer2 = await _next_job(controller2)
    assert primer2.context is not None
    assert primer2.context["group_context"] == context
    await controller2.close()


@pytest.mark.asyncio
async def test_group_context_cache_hit_does_not_override_run_context() -> None:
    provider = DummyProvider()
    storage = InMemoryStorage()
    cached_context = {"tenant": "cached"}
    handle = CacheHandle(
        group_id="g2",
        provider=provider.name,
        mode=CacheMode.EXPLICIT,
        fingerprint="fp:primer",
        provider_ref="ref:primer",
        created_at=0.0,
        meta={"group_context": cached_context},
    )
    await storage.save(handle)
    registry = CacheRegistry(provider, storage=storage, time_fn=lambda: 0.0)

    controller = GroupLifecycleController(cache_registry=registry)
    run_context = {"tenant": "run"}
    spec = GroupSpec(
        group_id="g2",
        followers_total=0,
        warm_delay_s=0.0,
        payload={"p": 2},
        primer_content="primer",
        group_context=run_context,
    )
    await controller.add_group(spec)
    primer = await _next_job(controller)
    assert primer.context is not None
    assert primer.context["group_context"] == run_context

    stored = await registry.get("g2")
    assert stored is not None
    assert stored.meta is not None
    assert stored.meta["group_context"] == cached_context
    await controller.close()


@pytest.mark.asyncio
async def test_group_context_evicted_on_cache_ttl_expiry() -> None:
    now = {"t": 0.0}
    provider = DummyProvider()
    storage = InMemoryStorage(time_fn=lambda: now["t"])
    cached_context = {"tenant": "cached"}
    handle = CacheHandle(
        group_id="g3",
        provider=provider.name,
        mode=CacheMode.EXPLICIT,
        fingerprint="fp:primer",
        provider_ref="ref:primer",
        created_at=0.0,
        handle_ttl_s=5.0,
        meta={"group_context": cached_context},
    )
    await storage.save(handle)

    now["t"] = 10.0
    registry = CacheRegistry(provider, storage=storage, time_fn=lambda: now["t"])
    controller = GroupLifecycleController(cache_registry=registry)
    spec = GroupSpec(
        group_id="g3",
        followers_total=0,
        warm_delay_s=0.0,
        payload={"p": 3},
        primer_content="primer",
    )
    await controller.add_group(spec)
    primer = await _next_job(controller)
    assert primer.context is not None
    assert primer.context["group_context"] is None
    assert provider.invalidate_calls == ["ref:primer"]

    refreshed = await registry.get("g3")
    assert refreshed is not None
    assert refreshed.meta is None or "group_context" not in refreshed.meta
    await controller.close()


@pytest.mark.asyncio
async def test_attach_provider_ref_updates_followers_context() -> None:
    provider = DummyProvider(explicit_ref=False)
    registry = CacheRegistry(provider)
    controller = GroupLifecycleController(cache_registry=registry)
    spec = GroupSpec(
        group_id="g4",
        followers_total=None,
        warm_delay_s=0.0,
        payload={"p": 4},
        primer_content="primer",
    )
    await controller.add_group(spec)
    primer = await _next_job(controller)
    assert primer.cache_handle is not None
    assert primer.cache_handle.provider_ref is None

    updated = await controller.attach_cache_provider_ref(
        "g4",
        "session-123",
        expected_fingerprint=primer.cache_handle.fingerprint,
        expected_created_at=primer.cache_handle.created_at,
    )
    assert updated is True

    await controller.mark_primer_started("g4")
    await controller.mark_primer_done("g4")
    await asyncio.sleep(0)
    await controller.add_followers("g4", [{"f": 1}])

    follower = await _next_job(controller)
    assert follower.context is not None
    assert follower.context["cache"]["provider_ref"] == "session-123"
    assert follower.cache_handle is not None
    assert follower.cache_handle.provider_ref == "session-123"
    await controller.close()
