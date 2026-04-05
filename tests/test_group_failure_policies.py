import asyncio

import pytest

from acty_core.events import EventBus
from acty_core.lifecycle import (
    FollowerFailurePolicy,
    FollowerRetryDecision,
    GroupLifecycleController,
    GroupSpec,
    GroupState,
    GroupTaskKind,
    PrimerFailurePolicy,
    PrimerRetryDecision,
)

from .utils import RecordingSink, wait_for_group_absent

@pytest.mark.asyncio
async def test_primer_retry_requeues_with_payload() -> None:
    calls = []

    async def on_retry(group_id, attempt, error, payload, meta):
        calls.append((group_id, attempt, str(error), meta))
        return PrimerRetryDecision(payload={"retry": attempt}, delay_s=0.0)

    controller = GroupLifecycleController(
        primer_failure_policy=PrimerFailurePolicy.RETRY,
        primer_retry_callback=on_retry,
    )
    spec = GroupSpec(group_id="g_retry_primer", followers_total=0, warm_delay_s=0.0)
    await controller.add_group(spec)

    job = await controller.stream_jobs().__anext__()
    assert job.kind == GroupTaskKind.PRIMER.value

    await controller.mark_primer_started("g_retry_primer")
    await controller.mark_primer_failed("g_retry_primer", RuntimeError("boom"))

    # No public per-group state accessor exists; use private state for this assertion.
    assert controller._groups["g_retry_primer"].state == GroupState.PRIMER_READY

    retry_job = await controller.stream_jobs().__anext__()
    assert retry_job.kind == GroupTaskKind.PRIMER.value
    assert retry_job.payload == {"retry": 1}

    await controller.mark_primer_started("g_retry_primer")
    await controller.mark_primer_done("g_retry_primer")
    await wait_for_group_absent(controller, "g_retry_primer", timeout=1.0)
    await controller.close()

    assert len(calls) == 1
    group_id, attempt, error, meta = calls[0]
    assert (group_id, attempt, error) == ("g_retry_primer", 1, "boom")
    assert meta is not None
    assert meta.get("kind") == GroupTaskKind.PRIMER.value


@pytest.mark.asyncio
async def test_primer_failure_runs_followers_without_primer() -> None:
    controller = GroupLifecycleController(
        primer_failure_policy=PrimerFailurePolicy.RUN_FOLLOWERS_WITHOUT_PRIMER
    )
    spec = GroupSpec(group_id="g_run_followers", followers_total=1, warm_delay_s=0.0)
    await controller.add_group(spec)

    _ = await controller.stream_jobs().__anext__()
    await controller.mark_primer_started("g_run_followers")
    await controller.mark_primer_failed("g_run_followers", RuntimeError("cache-fail"))

    dep = await controller.stream_jobs().__anext__()
    assert dep.kind == GroupTaskKind.FOLLOWER.value

    await controller.mark_follower_done("g_run_followers")
    assert "g_run_followers" not in await controller.list_group_ids()
    await controller.close()


@pytest.mark.asyncio
async def test_primer_failure_skips_followers() -> None:
    controller = GroupLifecycleController(
        primer_failure_policy=PrimerFailurePolicy.SKIP_FOLLOWERS
    )
    spec = GroupSpec(group_id="g_skip_followers", followers_total=3, warm_delay_s=0.0)
    await controller.add_group(spec)

    stream = controller.stream_jobs()
    job = await stream.__anext__()
    assert job.kind == GroupTaskKind.PRIMER.value

    await controller.mark_primer_started("g_skip_followers")
    await controller.mark_primer_failed("g_skip_followers", RuntimeError("boom"))
    await wait_for_group_absent(controller, "g_skip_followers", timeout=1.0)

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(stream.__anext__(), timeout=0.05)

    await stream.aclose()
    await controller.close()


@pytest.mark.asyncio
async def test_follower_retry_requeues_with_payload() -> None:
    calls = []

    async def on_retry(group_id, attempt, error, payload, meta, follower_id=None):
        calls.append((group_id, attempt, str(error), meta, follower_id))
        return FollowerRetryDecision(payload={"retry": attempt}, delay_s=0.0)

    controller = GroupLifecycleController(
        follower_failure_policy=FollowerFailurePolicy.RETRY,
        follower_retry_callback=on_retry,
    )
    spec = GroupSpec(group_id="g_retry_follower", followers_total=1, warm_delay_s=0.0)
    await controller.add_group(spec)

    _ = await controller.stream_jobs().__anext__()
    await controller.mark_primer_started("g_retry_follower")
    await controller.mark_primer_done("g_retry_follower")

    dep = await controller.stream_jobs().__anext__()
    assert dep.kind == GroupTaskKind.FOLLOWER.value

    await controller.mark_follower_failed("g_retry_follower", RuntimeError("boom"), follower_id="d1")

    retry = await controller.stream_jobs().__anext__()
    assert retry.kind == GroupTaskKind.FOLLOWER.value
    assert retry.payload == {"retry": 1}

    await controller.mark_follower_done("g_retry_follower")
    assert "g_retry_follower" not in await controller.list_group_ids()
    await controller.close()

    assert len(calls) == 1
    group_id, attempt, error, meta, follower_id = calls[0]
    assert (group_id, attempt, error, follower_id) == ("g_retry_follower", 1, "boom", "d1")
    assert meta is not None
    assert meta.get("kind") == GroupTaskKind.FOLLOWER.value


@pytest.mark.asyncio
async def test_follower_failure_counted_as_done() -> None:
    controller = GroupLifecycleController(
        follower_failure_policy=FollowerFailurePolicy.COUNT_AS_DONE_WITH_ERROR
    )
    spec = GroupSpec(group_id="g_done_on_fail", followers_total=1, warm_delay_s=0.0)
    await controller.add_group(spec)

    _ = await controller.stream_jobs().__anext__()
    await controller.mark_primer_started("g_done_on_fail")
    await controller.mark_primer_done("g_done_on_fail")

    dep = await controller.stream_jobs().__anext__()
    assert dep.kind == GroupTaskKind.FOLLOWER.value

    await controller.mark_follower_failed("g_done_on_fail", RuntimeError("oops"))
    assert "g_done_on_fail" not in await controller.list_group_ids()
    await controller.close()


@pytest.mark.asyncio
async def test_group_failed_payload_includes_error_info() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)
    await controller.add_group(GroupSpec(group_id="g-fail", followers_total=0, warm_delay_s=0.0))

    await controller.mark_group_failed("g-fail", reason="manual_fail")

    await sink.wait_for("group_failed", count=1, timeout=1.0)
    event = next(event for event in sink.events if event.type == "group_failed")
    payload = event.payload or {}
    error_info = payload.get("error_info")
    assert error_info is not None
    assert error_info.get("message") == "manual_fail"
    assert error_info.get("type") == "manual_fail"
    assert payload.get("error") == "manual_fail"
    await controller.close()


@pytest.mark.asyncio
async def test_group_failed_payload_includes_failed_job_details() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)
    await controller.add_group(GroupSpec(group_id="g-fail-details", followers_total=0, warm_delay_s=0.0))

    job = await controller.stream_jobs().__anext__()
    await controller.mark_primer_started("g-fail-details")
    await controller.mark_primer_failed("g-fail-details", RuntimeError("boom"), job_id=job.id)

    await sink.wait_for("group_failed", count=1, timeout=1.0)
    event = next(event for event in sink.events if event.type == "group_failed")
    payload = event.payload or {}
    assert payload.get("failed_job_id") == str(job.id)
    assert payload.get("failed_kind") == GroupTaskKind.PRIMER.value
    assert payload.get("failed_follower_id") is None
    assert payload.get("error") == "primer_failed"
    await controller.close()


@pytest.mark.asyncio
async def test_group_failed_payload_includes_error_for_follower_failure() -> None:
    sink = RecordingSink()
    bus = EventBus([sink])
    controller = GroupLifecycleController(event_bus=bus)
    await controller.add_group(GroupSpec(group_id="g-fail-follower", followers_total=1, warm_delay_s=0.0))

    job = await controller.stream_jobs().__anext__()
    await controller.mark_primer_started("g-fail-follower")
    await controller.mark_primer_done("g-fail-follower")

    follower_job = await controller.stream_jobs().__anext__()
    await controller.mark_follower_failed("g-fail-follower", RuntimeError("boom"), job_id=follower_job.id)

    await sink.wait_for("group_failed", count=1, timeout=1.0)
    event = next(event for event in sink.events if event.type == "group_failed")
    payload = event.payload or {}
    assert payload.get("error") == "follower_failed"
    await controller.close()
