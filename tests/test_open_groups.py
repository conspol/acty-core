import asyncio

import pytest

from acty_core.lifecycle import (
    FollowerDispatchPolicy,
    GroupLifecycleController,
    GroupSpec,
    GroupState,
    GroupTaskKind,
)

from .utils import wait_for_group_absent, wait_for_group_state

async def _next_job(controller: GroupLifecycleController, timeout: float = 0.05):
    return await asyncio.wait_for(controller.stream_jobs().__anext__(), timeout=timeout)


@pytest.mark.asyncio
async def test_open_group_add_followers_and_close() -> None:
    controller = GroupLifecycleController()
    spec = GroupSpec(group_id="g_open", followers_total=None, warm_delay_s=0.0)
    await controller.add_group(spec)

    job = await controller.stream_jobs().__anext__()
    assert job.kind == GroupTaskKind.PRIMER.value

    await controller.mark_primer_started("g_open")
    await controller.mark_primer_done("g_open")
    await wait_for_group_state(controller, "g_open", GroupState.FOLLOWERS_READY, timeout=1.0)

    await controller.add_followers("g_open", [{"x": 1}, {"x": 2}])

    dep1 = await controller.stream_jobs().__anext__()
    assert dep1.kind == GroupTaskKind.FOLLOWER.value
    assert dep1.payload == {"x": 1}
    await controller.mark_follower_done("g_open")

    dep2 = await controller.stream_jobs().__anext__()
    assert dep2.kind == GroupTaskKind.FOLLOWER.value
    assert dep2.payload == {"x": 2}
    await controller.mark_follower_done("g_open")

    # Group is still open until explicitly closed.
    assert "g_open" in await controller.list_group_ids()
    await controller.close_group("g_open")
    assert "g_open" not in await controller.list_group_ids()
    await controller.close()


@pytest.mark.asyncio
async def test_open_group_add_followers_before_ready() -> None:
    controller = GroupLifecycleController()
    spec = GroupSpec(group_id="g_pending", followers_total=None, warm_delay_s=0.0)
    await controller.add_group(spec)

    await controller.add_followers("g_pending", [{"p": 1}])

    primer = await controller.stream_jobs().__anext__()
    assert primer.kind == GroupTaskKind.PRIMER.value

    await controller.mark_primer_started("g_pending")
    await controller.mark_primer_done("g_pending")
    await wait_for_group_state(controller, "g_pending", GroupState.FOLLOWERS_READY, timeout=1.0)

    dep = await controller.stream_jobs().__anext__()
    assert dep.kind == GroupTaskKind.FOLLOWER.value
    assert dep.payload == {"p": 1}
    await controller.mark_follower_done("g_pending")

    await controller.close_group("g_pending")
    assert "g_pending" not in await controller.list_group_ids()
    await controller.close()


@pytest.mark.asyncio
async def test_open_group_close_before_ready() -> None:
    controller = GroupLifecycleController()
    spec = GroupSpec(group_id="g_closed", followers_total=None, warm_delay_s=0.0)
    await controller.add_group(spec)

    await controller.close_group("g_closed")

    primer = await controller.stream_jobs().__anext__()
    assert primer.kind == GroupTaskKind.PRIMER.value

    await controller.mark_primer_started("g_closed")
    await controller.mark_primer_done("g_closed")
    await wait_for_group_absent(controller, "g_closed", timeout=1.0)

    assert "g_closed" not in await controller.list_group_ids()
    await controller.close()


@pytest.mark.asyncio
async def test_open_group_target_policy_limits_enqueued() -> None:
    controller = GroupLifecycleController(
        follower_dispatch_policy=FollowerDispatchPolicy(mode="target", target_total=2)
    )
    spec = GroupSpec(
        group_id="g_target",
        followers_total=None,
        warm_delay_s=0.0,
        max_followers_inflight=2,
    )
    await controller.add_group(spec)

    _ = await _next_job(controller)
    await controller.mark_primer_started("g_target")
    await controller.mark_primer_done("g_target")
    await wait_for_group_state(controller, "g_target", GroupState.FOLLOWERS_READY, timeout=1.0)

    await controller.add_followers("g_target", [{"n": 1}, {"n": 2}, {"n": 3}])

    dep1 = await _next_job(controller)
    dep2 = await _next_job(controller)
    assert [dep1.payload, dep2.payload] == [{"n": 1}, {"n": 2}]

    with pytest.raises(asyncio.TimeoutError):
        await _next_job(controller, timeout=0.02)

    await controller.mark_follower_done("g_target")
    dep3 = await _next_job(controller)
    assert dep3.payload == {"n": 3}
    await controller.mark_follower_done("g_target")
    await controller.mark_follower_done("g_target")

    await controller.close_group("g_target")
    assert "g_target" not in await controller.list_group_ids()
    await controller.close()


@pytest.mark.asyncio
async def test_open_group_target_policy_respects_max_inflight() -> None:
    controller = GroupLifecycleController(
        follower_dispatch_policy=FollowerDispatchPolicy(mode="target", target_total=3)
    )
    spec = GroupSpec(
        group_id="g_inflight",
        followers_total=None,
        warm_delay_s=0.0,
        max_followers_inflight=1,
    )
    await controller.add_group(spec)

    _ = await _next_job(controller)
    await controller.mark_primer_started("g_inflight")
    await controller.mark_primer_done("g_inflight")
    await wait_for_group_state(controller, "g_inflight", GroupState.FOLLOWERS_READY, timeout=1.0)

    await controller.add_followers("g_inflight", [{"n": 1}, {"n": 2}, {"n": 3}])

    dep1 = await _next_job(controller)
    assert dep1.payload == {"n": 1}
    with pytest.raises(asyncio.TimeoutError):
        await _next_job(controller, timeout=0.02)

    await controller.mark_follower_done("g_inflight")
    dep2 = await _next_job(controller)
    assert dep2.payload == {"n": 2}

    await controller.mark_follower_done("g_inflight")
    dep3 = await _next_job(controller)
    assert dep3.payload == {"n": 3}
    await controller.mark_follower_done("g_inflight")

    await controller.close_group("g_inflight")
    assert "g_inflight" not in await controller.list_group_ids()
    await controller.close()


@pytest.mark.asyncio
async def test_open_group_eager_policy_enqueues_all_followers() -> None:
    controller = GroupLifecycleController(
        follower_dispatch_policy=FollowerDispatchPolicy.eager()
    )
    spec = GroupSpec(
        group_id="g_eager_open",
        followers_total=None,
        warm_delay_s=0.0,
        max_followers_inflight=1,
    )
    await controller.add_group(spec)

    _ = await _next_job(controller)
    await controller.mark_primer_started("g_eager_open")
    await controller.mark_primer_done("g_eager_open")
    await wait_for_group_state(controller, "g_eager_open", GroupState.FOLLOWERS_READY, timeout=1.0)

    await controller.add_followers(
        "g_eager_open",
        [{"n": 1}, {"n": 2}, {"n": 3}],
    )

    jobs = [await _next_job(controller) for _ in range(3)]
    assert [job.payload for job in jobs] == [{"n": 1}, {"n": 2}, {"n": 3}]

    with pytest.raises(asyncio.TimeoutError):
        await _next_job(controller, timeout=0.02)

    for _ in jobs:
        await controller.mark_follower_done("g_eager_open")
    await controller.close_group("g_eager_open")
    assert "g_eager_open" not in await controller.list_group_ids()
    await controller.close()


@pytest.mark.asyncio
async def test_open_group_close_waits_for_pending() -> None:
    controller = GroupLifecycleController()
    spec = GroupSpec(group_id="g_pending_close", followers_total=None, warm_delay_s=0.0)
    await controller.add_group(spec)

    _ = await _next_job(controller)
    await controller.mark_primer_started("g_pending_close")
    await controller.mark_primer_done("g_pending_close")
    await wait_for_group_state(controller, "g_pending_close", GroupState.FOLLOWERS_READY, timeout=1.0)

    await controller.add_followers("g_pending_close", [{"n": 1}, {"n": 2}])
    await controller.close_group("g_pending_close")

    dep1 = await _next_job(controller)
    await controller.mark_follower_done("g_pending_close")
    dep2 = await _next_job(controller)
    await controller.mark_follower_done("g_pending_close")

    assert "g_pending_close" not in await controller.list_group_ids()
    await controller.close()


@pytest.mark.asyncio
async def test_add_followers_rejects_finite_and_closed_group() -> None:
    controller = GroupLifecycleController()

    finite = GroupSpec(group_id="g_finite", followers_total=1, warm_delay_s=0.0)
    await controller.add_group(finite)

    with pytest.raises(ValueError, match="finite group"):
        await controller.add_followers("g_finite", [{"x": 1}])

    open_spec = GroupSpec(group_id="g_closed_add", followers_total=None, warm_delay_s=0.0)
    await controller.add_group(open_spec)
    await controller.close_group("g_closed_add")
    with pytest.raises(ValueError, match="group is closed"):
        await controller.add_followers("g_closed_add", [{"x": 2}])

    await controller.close()
