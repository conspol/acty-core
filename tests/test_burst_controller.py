import asyncio

import pytest

from acty_core.events import EventBus
from acty_core.lifecycle import (
    BurstController,
    FollowerDispatchPolicy,
    GroupLifecycleController,
    GroupSpec,
    GroupTaskKind,
)

from .utils import RecordingSink


async def _next_job(controller: GroupLifecycleController, timeout: float = 0.1):
    return await asyncio.wait_for(controller.stream_jobs().__anext__(), timeout=timeout)


@pytest.mark.asyncio
async def test_burst_controller_emits_events() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = BurstController(streams=2, low_watermark_factor=2, burst_allowance=3, event_bus=bus)

    await controller.update(runnable=10, base_cap=2)
    await controller.update(runnable=1, base_cap=2)
    await controller.update(runnable=10, base_cap=2)

    types = [event.type for event in sink.events]
    assert "cap_changed" in types
    assert "burst_on" in types
    assert "burst_off" in types


@pytest.mark.asyncio
async def test_burst_controller_expands_on_empty_queue() -> None:
    controller = BurstController(
        streams=4,
        low_watermark_factor=2,
        burst_allowance=5,
    )

    status = await controller.update(runnable=2, base_cap=10)

    assert status.cap == 15
    assert status.burst_mode


@pytest.mark.asyncio
async def test_burst_controller_contracts_on_backlog() -> None:
    controller = BurstController(
        streams=4,
        low_watermark_factor=2,
        burst_allowance=5,
    )

    await controller.update(runnable=1, base_cap=10)
    status = await controller.update(runnable=20, base_cap=10)

    assert status.cap == 10
    assert not status.burst_mode


@pytest.mark.asyncio
async def test_burst_mode_toggles_with_runnable() -> None:
    controller = BurstController(
        streams=4,
        low_watermark_factor=2,
        burst_allowance=5,
    )

    status = await controller.update(runnable=1, base_cap=10)
    assert status.burst_mode
    assert status.cap == 15

    status = await controller.update(runnable=20, base_cap=10)
    assert not status.burst_mode
    assert status.cap == 10


@pytest.mark.asyncio
async def test_update_burst_adjusts_target_dispatch() -> None:
    burst = BurstController(streams=1, low_watermark_factor=2, burst_allowance=2)
    controller = GroupLifecycleController(
        follower_dispatch_policy=FollowerDispatchPolicy(mode="target", target_total=1),
        burst_controller=burst,
    )
    spec = GroupSpec(group_id="g1", followers_total=3, warm_delay_s=0.0, max_followers_inflight=3)
    await controller.add_group(spec)

    primer = await _next_job(controller)
    assert primer.kind == GroupTaskKind.PRIMER.value
    await controller.mark_primer_started("g1")
    await controller.mark_primer_done("g1")
    await asyncio.sleep(0)

    dep1 = await _next_job(controller)
    assert dep1.kind == GroupTaskKind.FOLLOWER.value

    await controller.update_burst(runnable=0, base_cap=1)

    dep2 = await _next_job(controller)
    dep3 = await _next_job(controller)
    assert dep2.kind == GroupTaskKind.FOLLOWER.value
    assert dep3.kind == GroupTaskKind.FOLLOWER.value

    await controller.mark_follower_done("g1")
    await controller.mark_follower_done("g1")
    await controller.mark_follower_done("g1")
    await controller.close()
