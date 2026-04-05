import asyncio

import pytest

from acty_core.events import EventBus
from acty_core.lifecycle import (
    FollowerDispatchPolicy,
    FollowersStartMode,
    GroupLifecycleController,
    GroupSpec,
    GroupState,
    GroupTaskKind,
)

from tests.support.asyncio_tools import wait_until_async

from .utils import RecordingSink, wait_for_group_absent, wait_for_group_state


async def _warm_tasks_cleared(controller: GroupLifecycleController) -> bool:
    stats = await controller.get_stats()
    return stats.warm_tasks == 0


@pytest.mark.asyncio
async def test_warm_delay_tasks_are_cleaned_up() -> None:
    recorder = RecordingSink()
    bus = EventBus([recorder])
    controller = GroupLifecycleController(event_bus=bus)

    spec = GroupSpec(group_id="g1", followers_total=0, warm_delay_s=0.0)
    await controller.add_group(spec)

    # Drain primer job
    job = await controller.stream_jobs().__anext__()
    assert job.kind == GroupTaskKind.PRIMER.value

    await controller.mark_primer_started("g1")
    await controller.mark_primer_done("g1")

    await recorder.wait_for("warm_delay_end", count=1)
    await wait_until_async(
        lambda: _warm_tasks_cleared(controller),
        timeout=1.0,
        message="warm tasks still present",
    )

    stats = await controller.get_stats()
    assert stats.warm_tasks == 0
    await controller.close()


@pytest.mark.asyncio
async def test_group_is_removed_after_completion(controller) -> None:

    spec = GroupSpec(group_id="g2", followers_total=1, warm_delay_s=0.0)
    await controller.add_group(spec)

    # Drain primer job
    job = await controller.stream_jobs().__anext__()
    assert job.kind == GroupTaskKind.PRIMER.value

    await controller.mark_primer_started("g2")
    await controller.mark_primer_done("g2")

    # Drain follower job
    dep = await controller.stream_jobs().__anext__()
    assert dep.kind == GroupTaskKind.FOLLOWER.value

    await controller.mark_follower_done("g2")

    assert "g2" not in await controller.list_group_ids()
    await controller.close()


@pytest.mark.asyncio
async def test_close_group_after_completion_emits_action_ignored() -> None:
    recorder = RecordingSink()
    bus = EventBus([recorder])
    controller = GroupLifecycleController(event_bus=bus)

    spec = GroupSpec(group_id="g_close_done", followers_total=None, warm_delay_s=0.0)
    await controller.add_group(spec)
    await controller._finalize_group("g_close_done", ok=True, reason=None)

    await controller.close_group("g_close_done")

    ignored = [
        event
        for event in recorder.events
        if event.type == "group_action_ignored"
        and event.payload
        and event.payload.get("action") == "close_group"
    ]
    assert ignored
    await controller.close()


@pytest.mark.asyncio
async def test_followers_enqueue_round_robin_not_all_at_once() -> None:
    recorder = RecordingSink()
    bus = EventBus([recorder])
    controller = GroupLifecycleController(event_bus=bus)

    spec = GroupSpec(group_id="g3", followers_total=3, warm_delay_s=0.0)
    await controller.add_group(spec)

    # Drain primer job
    _ = await controller.stream_jobs().__anext__()
    await controller.mark_primer_started("g3")
    await controller.mark_primer_done("g3")

    await recorder.wait_for("followers_ready", count=1)

    # Only one follower should be enqueued initially
    dep = await asyncio.wait_for(controller.stream_jobs().__anext__(), timeout=0.1)
    assert dep.kind == GroupTaskKind.FOLLOWER.value

    await controller.close()


@pytest.mark.asyncio
async def test_eager_enqueues_all_followers_after_warm_delay() -> None:
    controller = GroupLifecycleController(
        follower_dispatch_policy=FollowerDispatchPolicy.eager()
    )
    spec = GroupSpec(group_id="g_eager", followers_total=3, warm_delay_s=0.0)
    await controller.add_group(spec)

    _ = await controller.stream_jobs().__anext__()
    await controller.mark_primer_started("g_eager")
    await controller.mark_primer_done("g_eager")

    jobs = [
        await asyncio.wait_for(controller.stream_jobs().__anext__(), timeout=0.1)
        for _ in range(3)
    ]
    assert all(job.kind == GroupTaskKind.FOLLOWER.value for job in jobs)

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(controller.stream_jobs().__anext__(), timeout=0.02)

    for _ in jobs:
        await controller.mark_follower_done("g_eager")
    await controller.close()


@pytest.mark.asyncio
async def test_group_state_progression(controller) -> None:
    spec = GroupSpec(group_id="g4", followers_total=0, warm_delay_s=0.0)
    await controller.add_group(spec)

    await controller.mark_primer_started("g4")
    # No public per-group state accessor exists; use helper for private state checks.
    await wait_for_group_state(controller, "g4", GroupState.PRIMER_INFLIGHT, timeout=1.0)

    await controller.mark_primer_done("g4")
    await wait_for_group_absent(controller, "g4", timeout=1.0)

    # Group should be finalized because followers_total == 0
    assert "g4" not in await controller.list_group_ids()
    await controller.close()


@pytest.mark.asyncio
async def test_warm_delay_starts_on_primer_start() -> None:
    recorder = RecordingSink()
    bus = EventBus([recorder])
    controller = GroupLifecycleController(event_bus=bus)

    spec = GroupSpec(group_id="g_start", followers_total=0, warm_delay_s=0.05, payload={})
    await controller.add_group(spec)

    _ = await controller.stream_jobs().__anext__()
    await controller.mark_primer_started("g_start")

    await recorder.wait_for("warm_delay_start", count=1, timeout=0.2)

    await controller.mark_primer_done("g_start")
    await recorder.wait_for("warm_delay_end", count=1, timeout=1.0)

    await controller.close()


@pytest.mark.asyncio
async def test_followers_start_after_primer_without_warmup() -> None:
    recorder = RecordingSink()
    bus = EventBus([recorder])
    controller = GroupLifecycleController(event_bus=bus)

    spec = GroupSpec(
        group_id="g_no_warmup",
        followers_total=1,
        warm_delay_s=0.2,
        followers_start_mode=FollowersStartMode.AFTER_PRIMER,
        payload={},
    )
    await controller.add_group(spec)

    _ = await controller.stream_jobs().__anext__()
    await controller.mark_primer_started("g_no_warmup")
    await controller.mark_primer_done("g_no_warmup")

    await recorder.wait_for("followers_ready", count=1, timeout=0.2)
    assert not any(event.type == "warm_delay_start" for event in recorder.events)

    follower = await asyncio.wait_for(controller.stream_jobs().__anext__(), timeout=0.2)
    assert follower.kind == GroupTaskKind.FOLLOWER.value
    await controller.mark_follower_done("g_no_warmup")

    await controller.close()


@pytest.mark.asyncio
async def test_deferred_primer_submit_enqueues_primer() -> None:
    controller = GroupLifecycleController()
    spec = GroupSpec(group_id="g_defer", followers_total=None, warm_delay_s=0.0, defer_primer=True)
    await controller.add_group(spec)

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(controller.stream_jobs().__anext__(), timeout=0.01)

    await controller.submit_primer("g_defer", {"p": 1})
    job = await asyncio.wait_for(controller.stream_jobs().__anext__(), timeout=0.1)
    assert job.kind == GroupTaskKind.PRIMER.value
    assert job.payload == {"p": 1}

    await controller.mark_primer_started("g_defer")
    await controller.mark_primer_done("g_defer")
    await wait_until_async(
        lambda: _warm_tasks_cleared(controller),
        timeout=1.0,
        message="warm tasks still present",
    )
    await controller.close_group("g_defer")
    await controller.close()


@pytest.mark.asyncio
async def test_group_stats_reflect_state_transitions(controller) -> None:
    spec = GroupSpec(group_id="g_stats", followers_total=0, warm_delay_s=0.0)
    await controller.add_group(spec)

    stats = await controller.get_stats()
    assert stats.groups_by_state.get("PRIMER_READY") == 1

    await controller.mark_primer_started("g_stats")
    stats = await controller.get_stats()
    assert stats.groups_by_state.get("PRIMER_INFLIGHT") == 1

    await controller.mark_primer_done("g_stats")
    await controller.wait_group_done("g_stats")

    stats = await controller.get_stats()
    assert stats.groups_by_state.get("DONE") == 1
    await controller.close()
