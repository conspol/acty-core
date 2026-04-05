import asyncio
from typing import Mapping

import pytest

from acty_core.cache import CacheRegistry, InMemoryStorage
from acty_core.lifecycle import GroupLifecycleController, GroupSpec


class DummyProvider:
    def __init__(self) -> None:
        self.name = "dummy"

    def fingerprint(self, primer, context=None) -> str:
        _ = context
        return f"fp:{primer}"

    async def create(self, primer, context=None):
        _ = context
        return f"ref:{primer}"

    async def wait_ready(self, provider_ref, timeout_s=None):
        _ = provider_ref
        _ = timeout_s
        return None

    async def invalidate(self, provider_ref):
        _ = provider_ref
        return None


async def _next_job(controller: GroupLifecycleController, timeout: float = 0.1):
    return await asyncio.wait_for(controller.stream_jobs().__anext__(), timeout=timeout)


async def _resubmit_job(
    *,
    context_policy: str | None,
    context_override: Mapping[str, object] | None = None,
):
    provider = DummyProvider()
    storage = InMemoryStorage()
    registry = CacheRegistry(provider, storage=storage)
    controller = GroupLifecycleController(cache_registry=registry)
    spec = GroupSpec(
        group_id="g-policy",
        followers_total=0,
        warm_delay_s=0.0,
        group_context={"g": "ctx"},
        primer_content="primer",
    )
    await controller.add_group(spec)
    primer = await _next_job(controller)
    await controller.mark_primer_started("g-policy")
    await controller.schedule_primer_resubmit(
        "g-policy",
        {"value": "retry"},
        job_id=primer.id,
        original_job_id=primer.id,
        attempt=1,
        result_handler_attempt=1,
        context_policy=context_policy,
        context_override=context_override,
        defer_enqueue=False,
    )
    resubmitted = await _next_job(controller)
    await controller.close()
    return resubmitted


@pytest.mark.asyncio
async def test_resubmit_context_policy_inherit_includes_group_and_cache() -> None:
    job = await _resubmit_job(context_policy=None)
    assert job.cache_handle is not None
    assert job.context is not None
    assert job.context.get("group_context") == {"g": "ctx"}
    cache = job.context.get("cache")
    assert isinstance(cache, Mapping)
    assert cache.get("provider_ref") == "ref:primer"


@pytest.mark.asyncio
async def test_resubmit_context_policy_drop_cache_keeps_group_only() -> None:
    job = await _resubmit_job(context_policy="drop_cache")
    assert job.cache_handle is None
    assert job.context is not None
    assert job.context.get("group_context") == {"g": "ctx"}
    assert "cache" not in job.context


@pytest.mark.asyncio
async def test_resubmit_context_policy_drop_group_keeps_cache_only() -> None:
    job = await _resubmit_job(context_policy="drop_group")
    assert job.cache_handle is not None
    assert job.context is not None
    assert "group_context" not in job.context
    cache = job.context.get("cache")
    assert isinstance(cache, Mapping)
    assert cache.get("provider_ref") == "ref:primer"


@pytest.mark.asyncio
async def test_resubmit_context_policy_drop_all_omits_context() -> None:
    job = await _resubmit_job(context_policy="drop_all")
    assert job.cache_handle is None
    assert job.context is None


@pytest.mark.asyncio
async def test_resubmit_context_policy_override_uses_custom_context() -> None:
    override = {"custom": {"a": 1}}
    job = await _resubmit_job(context_policy="override", context_override=override)
    assert job.cache_handle is None
    assert job.context == override
    assert job.context is override
