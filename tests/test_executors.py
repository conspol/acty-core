import asyncio

import pytest

from acty_core.core.types import GroupId, Job, JobId
from acty_core.executors import EchoExecutor, NoopExecutor, SimulatedExecutor
from acty_core.lifecycle import GroupLifecycleController, GroupSpec, GroupTaskKind


@pytest.mark.asyncio
async def test_noop_executor_marks_group_done() -> None:
    controller = GroupLifecycleController()
    executor = NoopExecutor(controller)
    spec = GroupSpec(group_id="g1", followers_total=1, warm_delay_s=0.0)
    await controller.add_group(spec)

    primer = await controller.stream_jobs().__anext__()
    await executor.execute(primer, pool="primer")

    follower = await controller.stream_jobs().__anext__()
    await executor.execute(follower, pool="follower")

    await asyncio.sleep(0)
    assert "g1" not in await controller.list_group_ids()
    await controller.close()


@pytest.mark.asyncio
async def test_echo_executor_outputs_payload() -> None:
    controller = GroupLifecycleController()
    executor = EchoExecutor(controller)
    spec = GroupSpec(group_id="g2", followers_total=1, warm_delay_s=0.0)
    await controller.add_group(spec)

    primer = await controller.stream_jobs().__anext__()
    result = await executor.execute(primer, pool="primer")
    assert result.output == {"payload": primer.payload}

    follower = await controller.stream_jobs().__anext__()
    result = await executor.execute(follower, pool="follower")
    assert result.output == {"payload": follower.payload}

    await controller.close()


@pytest.mark.asyncio
async def test_simulated_executor_delays_and_outputs() -> None:
    controller = GroupLifecycleController()
    executor = SimulatedExecutor(controller, min_delay_s=0.001, max_delay_s=0.001, seed=1)
    spec = GroupSpec(group_id="g3", followers_total=1, warm_delay_s=0.0)
    await controller.add_group(spec)

    primer = await controller.stream_jobs().__anext__()
    result = await executor.execute(primer, pool="primer")
    assert result.output is not None
    assert result.output["payload"] == primer.payload
    assert result.output["delay_s"] == pytest.approx(0.001, rel=0.0, abs=1e-6)

    follower = await controller.stream_jobs().__anext__()
    result = await executor.execute(follower, pool="follower")
    assert result.output["payload"] == follower.payload
    assert result.output["delay_s"] == pytest.approx(0.001, rel=0.0, abs=1e-6)

    await controller.close()


@pytest.mark.asyncio
async def test_executor_requires_controller() -> None:
    executor = NoopExecutor()
    job = Job(id=JobId("j1"), kind=GroupTaskKind.PRIMER.value, group_id=GroupId("g1"), payload={})
    with pytest.raises(RuntimeError, match="not bound"):
        await executor.execute(job, pool="primer")


def test_simulated_executor_rejects_invalid_delays() -> None:
    with pytest.raises(ValueError, match="min_delay"):
        SimulatedExecutor(min_delay_s=1.0, max_delay_s=0.5)
