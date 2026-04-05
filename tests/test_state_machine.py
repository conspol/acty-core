import asyncio

import pytest

from acty_core.events import EventBus
from acty_core.lifecycle import GroupAdmissionScheduler, GroupLifecycleController, GroupSpec, GroupTaskKind

from .utils import RecordingSink, wait_for_group_absent, wait_until


@pytest.mark.asyncio
async def test_group_state_full_lifecycle(event_bus_runner) -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    async with event_bus_runner(bus):
        controller = GroupLifecycleController(event_bus=bus)

        spec = GroupSpec(group_id="g1", followers_total=2, warm_delay_s=0.01, payload={})
        await controller.add_group(spec)

        job = await anext(controller.stream_jobs())
        assert job.kind == GroupTaskKind.PRIMER.value
        await controller.mark_primer_started("g1")
        await controller.mark_primer_done("g1")

        await sink.wait_for("followers_ready", count=1, timeout=1.0)

        for _ in range(2):
            follower = await asyncio.wait_for(anext(controller.stream_jobs()), timeout=1.0)
            assert follower.kind == GroupTaskKind.FOLLOWER.value
            await controller.mark_follower_done("g1")

        await wait_for_group_absent(controller, "g1", timeout=1.0)

        event_types = {e.type for e in sink.events}
        assert {"group_activated", "warm_delay_start", "warm_delay_end", "followers_ready", "group_done"}.issubset(
            event_types
        )

        await controller.close()


@pytest.mark.asyncio
async def test_invalid_state_transitions_rejected() -> None:
    controller = GroupLifecycleController()
    spec = GroupSpec(group_id="g1", followers_total=5, payload={})
    await controller.add_group(spec)

    with pytest.raises(ValueError, match="expected GroupState.PRIMER_INFLIGHT"):
        await controller.mark_primer_done("g1")

    with pytest.raises(ValueError, match="followers not ready"):
        await controller.mark_follower_done("g1")

    await controller.close()


@pytest.mark.asyncio
async def test_double_primer_start_rejected() -> None:
    controller = GroupLifecycleController()
    spec = GroupSpec(group_id="g1", followers_total=5, payload={})
    await controller.add_group(spec)

    job = await anext(controller.stream_jobs())
    assert job.kind == GroupTaskKind.PRIMER.value
    await controller.mark_primer_started("g1")

    with pytest.raises(ValueError, match="expected GroupState.PRIMER_READY"):
        await controller.mark_primer_started("g1")

    await controller.close()


@pytest.mark.asyncio
async def test_admission_pending_to_active_transition() -> None:
    class MockController:
        def __init__(self) -> None:
            self.added = []
            self._done = {}

        async def add_group(self, spec, **kwargs):
            self.added.append(spec.group_id)
            self._done.setdefault(spec.group_id, asyncio.Event())
            return None

        async def wait_group_done(self, group_id):
            await self._done[group_id].wait()

        async def close_group(self, group_id):
            self._done.setdefault(group_id, asyncio.Event()).set()

    controller = MockController()
    admission = GroupAdmissionScheduler(
        controller=controller,
        max_active_groups=2,
        tick_interval_s=0.01,
    )

    await admission.start()

    specs = [GroupSpec(group_id=f"g{i}", followers_total=1, payload={}) for i in range(5)]
    for spec in specs:
        await admission.submit_group(spec)

    await wait_until(
        lambda: admission.active_count == 2,
        timeout=1.0,
        on_timeout=lambda: f"expected active_count=2, got {admission.active_count}",
    )

    pending, active = await admission.list_group_ids()
    assert len(active) <= 2
    assert len(pending) == 5 - len(active)

    await admission.close_all_groups()
    await admission.close()
