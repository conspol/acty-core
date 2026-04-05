import asyncio

import pytest

from acty_core.core.types import JobId
from acty_core.lifecycle import GroupSpec, GroupState, GroupTaskKind

from .utils import wait_for_group_state


@pytest.mark.asyncio
async def test_primer_job_id_factory_used(controller) -> None:
    spec = GroupSpec(group_id="g1", followers_total=None, warm_delay_s=0.0)
    expected = JobId("primer-1")

    job_id = await controller.add_group(spec, primer_job_id_factory=lambda: expected)
    assert job_id == expected

    job = await controller.stream_jobs().__anext__()
    assert job.kind == GroupTaskKind.PRIMER.value
    assert job.id == expected

    await controller.mark_primer_started("g1")
    await controller.mark_primer_done("g1")
    await wait_for_group_state(controller, "g1", GroupState.FOLLOWERS_READY, timeout=1.0)
    await controller.close()


@pytest.mark.asyncio
async def test_add_followers_preserves_job_ids(controller) -> None:
    spec = GroupSpec(group_id="g2", followers_total=None, warm_delay_s=0.0)
    await controller.add_group(spec)

    primer = await controller.stream_jobs().__anext__()
    assert primer.kind == GroupTaskKind.PRIMER.value
    await controller.mark_primer_started("g2")
    await controller.mark_primer_done("g2")
    await wait_for_group_state(controller, "g2", GroupState.FOLLOWERS_READY, timeout=1.0)

    job_ids = [JobId("f-1"), JobId("f-2")]
    await controller.add_followers("g2", [{"x": 1}, {"x": 2}], job_ids=job_ids)

    follower1 = await controller.stream_jobs().__anext__()
    assert follower1.id == job_ids[0]
    await controller.mark_follower_done("g2")
    follower2 = await controller.stream_jobs().__anext__()
    assert follower2.id == job_ids[1]
    await controller.mark_follower_done("g2")
    await controller.close_group("g2")
    await controller.close()
