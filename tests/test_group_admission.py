import asyncio

import pytest

from acty_core.core.types import JobId
from acty_core.events import EventBus
from acty_core.events.types import Event
from acty_core.lifecycle import BurstController, GroupAdmissionScheduler, GroupSpec


class StubController:
    def __init__(self) -> None:
        self.added: list[str] = []
        self.followers: list[tuple[str, list[dict], list[JobId] | None]] = []
        self.closed: list[str] = []
        self._done: dict[str, asyncio.Event] = {}

    async def add_group(
        self,
        spec: GroupSpec,
        *,
        primer_job_id: JobId | None = None,
        primer_job_id_factory=None,
    ) -> JobId | None:
        if primer_job_id is None and primer_job_id_factory is not None:
            primer_job_id = primer_job_id_factory()
        self.added.append(spec.group_id)
        self._done[spec.group_id] = asyncio.Event()
        return primer_job_id

    async def add_followers(
        self,
        group_id: str,
        items,
        *,
        job_ids=None,
        follower_ids=None,
        attempts=None,
        original_job_ids=None,
    ) -> list[JobId]:
        payloads = list(items)
        ids = list(job_ids) if job_ids is not None else None
        self.followers.append((group_id, payloads, ids))
        return ids or []

    async def close_group(self, group_id: str) -> None:
        self.closed.append(group_id)

    async def wait_group_done(self, group_id: str) -> None:
        await self._done[group_id].wait()

    def finish(self, group_id: str) -> None:
        self._done[group_id].set()


class EventRecorder:
    def __init__(self) -> None:
        self.events: list[Event] = []
        self._cond = asyncio.Condition()

    async def handle(self, event: Event) -> None:
        async with self._cond:
            self.events.append(event)
            self._cond.notify_all()

    def count(self, event_type: str) -> int:
        return sum(1 for event in self.events if event.type == event_type)

    def last_payload(self, event_type: str) -> dict | None:
        for event in reversed(self.events):
            if event.type == event_type:
                return dict(event.payload or {})
        return None

    async def wait_for(self, event_type: str, count: int, timeout: float = 1.0) -> None:
        async with self._cond:
            await asyncio.wait_for(
                self._cond.wait_for(lambda: self.count(event_type) >= count),
                timeout=timeout,
            )


async def _wait_for(predicate, timeout: float = 1.0) -> None:
    async def _poll():
        while not predicate():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(_poll(), timeout=timeout)


@pytest.mark.asyncio
async def test_admission_respects_max_active_groups() -> None:
    controller = StubController()
    scheduler = GroupAdmissionScheduler(controller=controller, max_active_groups=1, tick_interval_s=0.01)
    await scheduler.start()

    await scheduler.submit_group(GroupSpec(group_id="g1", followers_total=None))
    await scheduler.submit_group(GroupSpec(group_id="g2", followers_total=None))

    await _wait_for(lambda: len(controller.added) == 1)
    assert controller.added == ["g1"]

    controller.finish("g1")
    await _wait_for(lambda: len(controller.added) == 2)
    assert controller.added == ["g1", "g2"]

    controller.finish("g2")
    await scheduler.close()


@pytest.mark.asyncio
async def test_burst_allows_extra_admission() -> None:
    controller = StubController()
    burst = BurstController(streams=1, low_watermark_factor=1, burst_allowance=1)
    scheduler = GroupAdmissionScheduler(
        controller=controller,
        max_active_groups=1,
        burst_controller=burst,
        runnable_provider=lambda: 0,
        tick_interval_s=0.01,
    )
    await scheduler.start()

    await scheduler.submit_group(GroupSpec(group_id="g1", followers_total=None))
    await scheduler.submit_group(GroupSpec(group_id="g2", followers_total=None))

    await _wait_for(lambda: len(controller.added) == 2)
    assert set(controller.added) == {"g1", "g2"}

    controller.finish("g1")
    controller.finish("g2")
    await scheduler.close()


@pytest.mark.asyncio
async def test_pending_followers_buffered_until_admission() -> None:
    controller = StubController()
    scheduler = GroupAdmissionScheduler(controller=controller, max_active_groups=1, tick_interval_s=0.01)
    await scheduler.start()

    await scheduler.submit_group(GroupSpec(group_id="g1", followers_total=None))
    await scheduler.submit_group(GroupSpec(group_id="g2", followers_total=None))
    await _wait_for(lambda: controller.added == ["g1"])

    follower_job_ids = [JobId("f1"), JobId("f2")]
    await scheduler.submit_followers(
        "g2",
        [{"x": 1}, {"x": 2}],
        job_ids=follower_job_ids,
    )
    await scheduler.close_group("g2")

    assert controller.followers == []

    controller.finish("g1")
    await _wait_for(lambda: len(controller.added) == 2)
    await _wait_for(lambda: len(controller.followers) == 1)
    assert controller.followers[0][0] == "g2"
    assert controller.followers[0][1] == [{"x": 1}, {"x": 2}]
    assert controller.followers[0][2] == follower_job_ids
    assert "g2" in controller.closed

    controller.finish("g2")
    await scheduler.close()


@pytest.mark.asyncio
async def test_close_pending_group_before_admit() -> None:
    controller = StubController()
    scheduler = GroupAdmissionScheduler(controller=controller, max_active_groups=1, tick_interval_s=0.01)
    await scheduler.start()

    await scheduler.submit_group(GroupSpec(group_id="g1", followers_total=None))
    await scheduler.submit_group(GroupSpec(group_id="g2", followers_total=None))
    await scheduler.close_group("g2")

    await _wait_for(lambda: controller.added == ["g1"])
    controller.finish("g1")
    await _wait_for(lambda: "g2" in controller.added)
    assert "g2" in controller.closed

    controller.finish("g2")
    await scheduler.close()


@pytest.mark.asyncio
async def test_groups_pending_events_reflect_queue() -> None:
    controller = StubController()
    recorder = EventRecorder()
    bus = EventBus([recorder])
    scheduler = GroupAdmissionScheduler(
        controller=controller,
        max_active_groups=1,
        event_bus=bus,
        tick_interval_s=0.01,
    )
    await scheduler.start()

    await scheduler.submit_group(GroupSpec(group_id="g1", followers_total=None))
    await scheduler.submit_group(GroupSpec(group_id="g2", followers_total=None))

    await recorder.wait_for("group_admitted", count=1)
    payload = recorder.last_payload("groups_pending") or {}
    assert payload.get("pending", 0) >= 1

    controller.finish("g1")
    await recorder.wait_for("group_admitted", count=2)
    controller.finish("g2")
    await scheduler.close()

    payload = recorder.last_payload("groups_pending") or {}
    assert payload.get("pending", 0) == 0
