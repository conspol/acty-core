import asyncio

import pytest

from acty_core.core.types import Job, JobId
from acty_core.events import EventBus
from acty_core.events.collector import RuntimeStatsCollector
from acty_core.events.types import Event
from acty_core.scheduler import LaneConfig, PoolConfig, WorkStealingScheduler

from .utils import ListSource, RecordingSink, wait_until


def _make_event(seq: int, type: str, ts: float, **kwargs) -> Event:
    return Event(
        schema_version=1,
        run_id="run",
        seq=seq,
        ts=ts,
        type=type,
        **kwargs,
    )


class HoldingExecutor:
    def __init__(self) -> None:
        self._release_event = asyncio.Event()

    async def execute(self, job: Job, *, pool: str):
        await self._release_event.wait()
        return None

    def release(self) -> None:
        self._release_event.set()


def _lane_job(job_id: str, lane: str) -> Job:
    return Job(
        id=JobId(job_id),
        kind="seed",
        context={"group_context": {"lane": lane}},
    )


@pytest.mark.asyncio
async def test_collector_targets_match_example() -> None:
    collector = RuntimeStatsCollector()

    await collector.handle(
        _make_event(
            1,
            "run_started",
            0.0,
            payload={
                "pool_configs": [{"name": "p", "workers": 10, "preferred_kinds": ["seed"]}],
                "lane_configs": [
                    {"lane": "alpha", "weight": 0.10, "max_inflight": None},
                    {"lane": "beta", "weight": 0.30, "max_inflight": None},
                    {"lane": "gamma", "weight": 0.77, "max_inflight": None},
                ],
                "lane_default": {"weight": 1.0, "max_inflight": None},
            },
        )
    )

    for idx, lane in enumerate(["alpha", "beta", "gamma"], start=2):
        await collector.handle(
            _make_event(
                idx,
                "job_queued",
                0.1,
                kind="seed",
                job_id=f"{lane}-1",
                payload={"lane": lane},
            )
        )

    snap = collector.snapshot()
    assert snap.lane_targets == {"alpha": 1, "beta": 2, "gamma": 7}


@pytest.mark.asyncio
async def test_collector_tie_breaker_is_lexicographic() -> None:
    collector = RuntimeStatsCollector()

    await collector.handle(
        _make_event(
            1,
            "run_started",
            0.0,
            payload={
                "pool_configs": [{"name": "p", "workers": 3, "preferred_kinds": ["seed"]}],
                "lane_configs": [
                    {"lane": "lane-a", "weight": 1.0, "max_inflight": None},
                    {"lane": "lane-b", "weight": 1.0, "max_inflight": None},
                ],
                "lane_default": {"weight": 1.0, "max_inflight": None},
            },
        )
    )

    await collector.handle(
        _make_event(
            2,
            "job_queued",
            0.1,
            kind="seed",
            job_id="a1",
            payload={"lane": "lane-a"},
        )
    )
    await collector.handle(
        _make_event(
            3,
            "job_queued",
            0.1,
            kind="seed",
            job_id="b1",
            payload={"lane": "lane-b"},
        )
    )

    snap = collector.snapshot()
    assert snap.lane_targets == {"lane-a": 2, "lane-b": 1}


@pytest.mark.asyncio
async def test_collector_applies_max_inflight_caps() -> None:
    collector = RuntimeStatsCollector()

    await collector.handle(
        _make_event(
            1,
            "run_started",
            0.0,
            payload={
                "pool_configs": [{"name": "p", "workers": 4, "preferred_kinds": ["seed"]}],
                "lane_configs": [
                    {"lane": "lane-a", "weight": 4.0, "max_inflight": 1},
                    {"lane": "lane-b", "weight": 1.0, "max_inflight": None},
                ],
                "lane_default": {"weight": 1.0, "max_inflight": None},
            },
        )
    )

    await collector.handle(
        _make_event(
            2,
            "job_queued",
            0.1,
            kind="seed",
            job_id="a1",
            payload={"lane": "lane-a"},
        )
    )
    await collector.handle(
        _make_event(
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
async def test_collector_recomputes_when_active_lanes_change() -> None:
    collector = RuntimeStatsCollector()

    await collector.handle(
        _make_event(
            1,
            "run_started",
            0.0,
            payload={
                "pool_configs": [{"name": "p", "workers": 2, "preferred_kinds": ["seed"]}],
                "lane_configs": [
                    {"lane": "lane-a", "weight": 1.0, "max_inflight": None},
                    {"lane": "lane-b", "weight": 1.0, "max_inflight": None},
                ],
                "lane_default": {"weight": 1.0, "max_inflight": None},
            },
        )
    )

    await collector.handle(
        _make_event(
            2,
            "job_queued",
            0.1,
            kind="seed",
            job_id="a1",
            payload={"lane": "lane-a"},
        )
    )

    snap_single = collector.snapshot()
    assert snap_single.lane_targets == {"lane-a": 2}

    await collector.handle(
        _make_event(
            3,
            "job_queued",
            0.2,
            kind="seed",
            job_id="b1",
            payload={"lane": "lane-b"},
        )
    )

    snap_two = collector.snapshot()
    assert snap_two.lane_targets == {"lane-a": 1, "lane-b": 1}


@pytest.mark.asyncio
async def test_collector_aligns_with_scheduler_lane_targets() -> None:
    collector = RuntimeStatsCollector()
    sink = RecordingSink()
    bus = EventBus([collector, sink])
    executor = HoldingExecutor()

    scheduler = WorkStealingScheduler(
        pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=3)],
        event_bus=bus,
        lane_configs={
            "lane-a": LaneConfig(weight=0.5),
            "lane-b": LaneConfig(weight=0.5),
        },
    )

    async with scheduler.session(executor) as session:
        await session.submit(_lane_job("a1", "lane-a"))
        await session.submit(_lane_job("a2", "lane-a"))
        await session.submit(_lane_job("a3", "lane-a"))
        await session.submit(_lane_job("b1", "lane-b"))
        await session.submit(_lane_job("b2", "lane-b"))

        await wait_until(
            lambda: any(
                event.type == "job_requeued"
                and (event.payload or {}).get("reason") == "lane_balance_deferral"
                and (event.payload or {}).get("lane") == "lane-a"
                for event in sink.events
            ),
            timeout=1.0,
            message="expected lane-a deferral event",
        )

        requeued = next(
            event
            for event in sink.events
            if event.type == "job_requeued"
            and (event.payload or {}).get("reason") == "lane_balance_deferral"
            and (event.payload or {}).get("lane") == "lane-a"
        )
        payload = requeued.payload or {}
        assert payload.get("lane_target") == 2

        await wait_until(
            lambda: collector.snapshot().lane_targets == {"lane-a": 2, "lane-b": 1},
            timeout=1.0,
            message="collector lane targets not aligned with scheduler",
        )

        executor.release()
