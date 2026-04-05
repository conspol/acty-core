import asyncio

import pytest

from acty_core.core.types import GroupId, Job, JobId, JobResult
from acty_core.events.collector import RuntimeStatsCollector, RuntimeStatsConfig
from acty_core.events import EventBus
from acty_core.events.types import Event
from acty_core.scheduler import PoolConfig, WorkStealingScheduler

from .utils import ListSource, wait_until


def make_event(seq: int, type: str, ts: float, **kwargs) -> Event:
    return Event(
        schema_version=1,
        run_id="run",
        seq=seq,
        ts=ts,
        type=type,
        **kwargs,
    )


class BlockingExecutor:
    def __init__(self) -> None:
        self._release = asyncio.Event()

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        await self._release.wait()
        return JobResult(
            job_id=job.id,
            kind=job.kind,
            ok=True,
            group_id=job.group_id,
            follower_id=job.follower_id,
        )

    def release(self) -> None:
        self._release.set()


@pytest.mark.asyncio
async def test_stats_collector_basic_counts() -> None:
    now = 5.0
    collector = RuntimeStatsCollector(
        config=RuntimeStatsConfig(window_s=10.0),
        time_provider=lambda: now,
        dropped_events_provider=lambda: 2,
    )

    await collector.handle(make_event(1, "job_queued", 0.0, kind="seed"))
    await collector.handle(make_event(2, "job_started", 0.0, kind="seed"))
    await collector.handle(make_event(3, "job_succeeded", 5.0, kind="seed"))

    snap = collector.snapshot()

    assert snap.queued == 1
    assert snap.started == 1
    assert snap.finished == 1
    assert snap.failed == 0
    assert snap.rejected == 0
    assert snap.queue_depth == 0
    assert snap.inflight_workers == 0
    assert snap.runnable_by_kind["seed"] == 0
    assert snap.calls_rate == pytest.approx(0.1)  # 1 call in 10s window
    assert snap.dropped_events == 2


@pytest.mark.asyncio
async def test_pool_stats_from_run_started_and_job_started() -> None:
    collector = RuntimeStatsCollector()

    await collector.handle(
        make_event(
            1,
            "run_started",
            0.0,
            payload={
                "pool_configs": [
                    {"name": "seed", "workers": 2, "preferred_kinds": ["seed"]},
                ]
            },
        )
    )

    await collector.handle(
        make_event(
            2,
            "job_started",
            0.0,
            kind="seed",
            pool="seed",
            job_id="job-1",
            payload={"worker": "seed-0", "stolen": False},
        )
    )

    snap = collector.snapshot()
    pool = snap.pool_stats["seed"]
    assert pool.total_workers == 2
    assert pool.working_workers == 1
    assert pool.idle_workers == 1


@pytest.mark.asyncio
async def test_collector_prefers_payload_lane_over_job_context() -> None:
    collector = RuntimeStatsCollector()
    await collector.handle(
        make_event(
            1,
            "job_queued",
            0.0,
            kind="seed",
            job_id="job-1",
            payload={"lane": "resolved", "job_context": {"lane": "context"}},
        )
    )

    snap = collector.snapshot()
    assert snap.pending_by_lane == {"resolved": 1}


@pytest.mark.asyncio
async def test_group_lifecycle_counts() -> None:
    collector = RuntimeStatsCollector()

    await collector.handle(make_event(1, "group_activated", 0.0, group_id="g1"))
    await collector.handle(make_event(1, "groups_pending", 0.0, payload={"pending": 2}))
    await collector.handle(make_event(2, "job_started", 0.0, kind="primer", group_id="g1"))
    await collector.handle(make_event(3, "warm_delay_start", 1.0, group_id="g1"))
    await collector.handle(make_event(4, "followers_ready", 2.0, group_id="g1"))
    await collector.handle(make_event(5, "group_done", 3.0, group_id="g1"))

    snap = collector.snapshot()
    assert snap.groups_done == 1
    assert snap.groups_primer_ready == 0
    assert snap.groups_primer_inflight == 0
    assert snap.groups_warm_delay == 0
    assert snap.groups_followers_ready == 0
    assert snap.groups_pending == 2


@pytest.mark.asyncio
async def test_dependency_blocked_stats() -> None:
    collector = RuntimeStatsCollector(config=RuntimeStatsConfig(dependency_stats=True))

    await collector.handle(
        make_event(1, "group_blocked", 0.0, group_id="g1", payload={"dependency_id": "dep-a"})
    )
    await collector.handle(
        make_event(2, "group_blocked", 0.1, group_id="g1", payload={"dependency_id": "dep-b"})
    )
    await collector.handle(
        make_event(3, "group_blocked", 0.1, group_id="g2", payload={"dependency_id": "dep-a"})
    )

    snap = collector.snapshot()
    assert snap.groups_blocked == 2
    assert snap.blocked_by_dependency == {"dep-a": 2, "dep-b": 1}

    await collector.handle(
        make_event(4, "group_dependency_failed", 0.2, group_id="g1", payload={"dependency_id": "dep-a"})
    )
    snap = collector.snapshot()
    assert snap.groups_blocked == 2
    assert snap.blocked_by_dependency == {"dep-a": 1, "dep-b": 1}

    await collector.handle(
        make_event(5, "group_unblocked", 0.3, group_id="g1", payload={"dependency_id": "dep-b"})
    )
    snap = collector.snapshot()
    assert snap.groups_blocked == 1
    assert snap.blocked_by_dependency == {"dep-a": 1}

    await collector.handle(make_event(6, "group_failed", 0.4, group_id="g2"))
    snap = collector.snapshot()
    assert snap.groups_blocked == 0
    assert snap.blocked_by_dependency == {}


@pytest.mark.asyncio
async def test_followers_by_group_tracking() -> None:
    collector = RuntimeStatsCollector()

    await collector.handle(make_event(1, "job_queued", 0.0, kind="follower", group_id="g1", job_id="j1"))
    await collector.handle(make_event(2, "job_started", 0.1, kind="follower", group_id="g1", job_id="j1"))
    await collector.handle(make_event(3, "job_succeeded", 0.2, kind="follower", group_id="g1", job_id="j1"))

    snap = collector.snapshot()
    stats = snap.followers_by_group["g1"]
    assert stats["enqueued"] == 0
    assert stats["inflight"] == 0
    assert stats["done"] == 1


@pytest.mark.asyncio
async def test_inflight_accounts_for_cancelled_and_ignored() -> None:
    collector = RuntimeStatsCollector()

    await collector.handle(make_event(1, "job_started", 0.0, kind="seed", job_id="j1"))
    await collector.handle(make_event(2, "job_started", 0.0, kind="seed", job_id="j2"))
    await collector.handle(make_event(3, "job_cancelled", 0.1, kind="seed", job_id="j1"))
    await collector.handle(make_event(4, "job_ignored", 0.2, kind="seed", job_id="j2"))

    snap = collector.snapshot()
    assert snap.inflight == 0
    assert snap.inflight_workers == 0
    assert snap.inflight_by_kind.get("seed") == 0


@pytest.mark.asyncio
async def test_resubmitted_failure_not_counted_as_failed() -> None:
    collector = RuntimeStatsCollector()

    await collector.handle(make_event(1, "job_started", 0.0, kind="seed", job_id="j1"))
    await collector.handle(
        make_event(2, "job_failed", 0.1, kind="seed", job_id="j1", payload={"error": "result_handler_resubmit"})
    )

    snap = collector.snapshot()
    assert snap.failed == 0
    assert snap.resubmitted == 1
    assert snap.inflight == 0


@pytest.mark.asyncio
async def test_lane_configs_updated_refreshes_lane_targets() -> None:
    collector = RuntimeStatsCollector()

    await collector.handle(
        make_event(
            1,
            "run_started",
            0.0,
            payload={
                "pool_configs": [
                    {"name": "seed", "workers": 4, "preferred_kinds": ["seed"]},
                ],
                "lane_configs": [
                    {"lane": "lane-a", "weight": 1, "max_inflight": None},
                    {"lane": "lane-b", "weight": 1, "max_inflight": None},
                ],
                "lane_default": {"weight": 1, "max_inflight": None},
            },
        )
    )

    await collector.handle(
        make_event(
            2,
            "job_queued",
            0.1,
            kind="seed",
            job_id="a1",
            payload={"job_context": {"lane": "lane-a"}},
        )
    )
    await collector.handle(
        make_event(
            3,
            "job_queued",
            0.1,
            kind="seed",
            job_id="b1",
            payload={"job_context": {"lane": "lane-b"}},
        )
    )

    snap_initial = collector.snapshot()
    assert snap_initial.pending_by_lane == {"lane-a": 1, "lane-b": 1}
    assert snap_initial.lane_targets == {"lane-a": 2, "lane-b": 2}

    await collector.handle(
        make_event(
            4,
            "lane_configs_updated",
            0.2,
            payload={
                "lane_configs": [
                    {"lane": "lane-a", "weight": 3, "max_inflight": None},
                    {"lane": "lane-b", "weight": 1, "max_inflight": None},
                ],
                "default_config": {"weight": 1, "max_inflight": None},
            },
        )
    )

    snap_updated = collector.snapshot()
    assert snap_updated.pending_by_lane == {"lane-a": 1, "lane-b": 1}
    assert snap_updated.lane_targets == {"lane-a": 3, "lane-b": 1}


@pytest.mark.asyncio
async def test_collector_preserves_float_lane_weights() -> None:
    collector = RuntimeStatsCollector()

    await collector.handle(
        make_event(
            1,
            "run_started",
            0.0,
            payload={
                "pool_configs": [
                    {"name": "seed", "workers": 4, "preferred_kinds": ["seed"]},
                ],
                "lane_configs": [
                    {"lane": "lane-a", "weight": 1.5, "max_inflight": None},
                    {"lane": "lane-b", "weight": 2.5, "max_inflight": None},
                ],
                "lane_default": {"weight": 1.0, "max_inflight": None},
            },
        )
    )

    await collector.handle(
        make_event(
            2,
            "job_queued",
            0.1,
            kind="seed",
            job_id="a1",
            payload={"lane": "lane-a"},
        )
    )
    await collector.handle(
        make_event(
            3,
            "job_queued",
            0.1,
            kind="seed",
            job_id="b1",
            payload={"lane": "lane-b"},
        )
    )

    snap = collector.snapshot()
    assert snap.pending_by_lane == {"lane-a": 1, "lane-b": 1}
    assert snap.lane_targets == {"lane-a": 2, "lane-b": 2}


@pytest.mark.asyncio
async def test_collector_non_finite_weights_default_to_one() -> None:
    collector = RuntimeStatsCollector()

    await collector.handle(
        make_event(
            1,
            "run_started",
            0.0,
            payload={
                "pool_configs": [
                    {"name": "seed", "workers": 2, "preferred_kinds": ["seed"]},
                ],
                "lane_configs": [
                    {"lane": "lane-a", "weight": float("nan"), "max_inflight": None},
                    {"lane": "lane-b", "weight": float("inf"), "max_inflight": None},
                ],
                "lane_default": {"weight": 1.0, "max_inflight": None},
            },
        )
    )

    await collector.handle(
        make_event(
            2,
            "job_queued",
            0.1,
            kind="seed",
            job_id="a1",
            payload={"lane": "lane-a"},
        )
    )
    await collector.handle(
        make_event(
            3,
            "job_queued",
            0.1,
            kind="seed",
            job_id="b1",
            payload={"lane": "lane-b"},
        )
    )

    snap = collector.snapshot()
    assert snap.lane_targets == {"lane-a": 1, "lane-b": 1}


@pytest.mark.asyncio
async def test_lane_resolver_payload_used_in_collector() -> None:
    collector = RuntimeStatsCollector()
    bus = EventBus([collector])
    executor = BlockingExecutor()
    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="seed", preferred_kinds=["seed"], workers=1)],
        event_bus=bus,
        lane_resolver=lambda job: "resolved",
    )
    job = Job(
        id=JobId("job-1"),
        kind="seed",
        group_id=GroupId("g1"),
        context={"group_context": {"lane": "context"}},
    )
    task = asyncio.create_task(scheduler.run(ListSource([job]), executor))
    try:
        await wait_until(
            lambda: collector.snapshot().inflight_by_lane.get("resolved") == 1,
            timeout=1.0,
            message="resolved lane not observed in inflight stats",
        )
        assert "context" not in collector.snapshot().inflight_by_lane
    finally:
        executor.release()
        await asyncio.wait_for(task, timeout=2.0)
