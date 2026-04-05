"""Group-only scheduler example that writes JSONL events."""

from __future__ import annotations

import argparse
import asyncio
import random
import time
from dataclasses import dataclass
from pathlib import Path

import structlog

from acty_core.core.types import Job, JobResult
from acty_core.events import EventBus, JsonlEventSink
from acty_core.lifecycle import GroupLifecycleController, GroupSpec, GroupTaskKind
from acty_core.results import AsyncQueueResultSink
from acty_core.scheduler import PoolConfig, WorkStealingScheduler

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class DemoConfig:
    groups: int = 3
    followers_per_group: int = 4
    primer_workers: int = 1
    follower_workers: int = 2
    min_delay_s: float = 0.01
    max_delay_s: float = 0.05
    seed: int = 0
    event_jsonl: str = "events.jsonl"


class DemoExecutor:
    def __init__(
        self,
        controller: GroupLifecycleController,
        *,
        rng: random.Random,
        min_delay_s: float,
        max_delay_s: float,
    ) -> None:
        self._controller = controller
        self._rng = rng
        self._min_delay_s = min_delay_s
        self._max_delay_s = max_delay_s

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        group_id = str(job.group_id) if job.group_id is not None else ""
        delay = self._rng.uniform(self._min_delay_s, self._max_delay_s)
        if job.kind == GroupTaskKind.PRIMER.value:
            await self._controller.mark_primer_started(group_id)
            await asyncio.sleep(delay)
            await self._controller.mark_primer_done(group_id)
        elif job.kind == GroupTaskKind.FOLLOWER.value:
            await asyncio.sleep(delay)
            await self._controller.mark_follower_done(group_id)
        else:
            await asyncio.sleep(delay)
        return JobResult(job_id=job.id, kind=job.kind, ok=True, output={"payload": job.payload})


async def _drain_results(
    queue: asyncio.Queue[JobResult],
    done_event: asyncio.Event,
) -> tuple[int, int]:
    ok = 0
    failed = 0
    last_timeout_log = 0.0
    log_interval_s = 2.0
    while True:
        if done_event.is_set() and queue.empty():
            break
        try:
            result = await asyncio.wait_for(queue.get(), timeout=0.1)
        except asyncio.TimeoutError:
            now = time.monotonic()
            if now - last_timeout_log >= log_interval_s:
                last_timeout_log = now
                logger.debug(
                    "Result queue wait timed out; continuing",
                    done_event_set=done_event.is_set(),
                    queue_size=queue.qsize(),
                )
            continue
        if result.ok:
            ok += 1
        else:
            failed += 1
        queue.task_done()
    return ok, failed


async def run_demo(config: DemoConfig) -> None:
    jsonl_sink = JsonlEventSink(Path(config.event_jsonl))
    event_bus = EventBus([jsonl_sink])
    controller = GroupLifecycleController(event_bus=event_bus)
    result_sink = AsyncQueueResultSink()

    scheduler = WorkStealingScheduler(
        pools=[
            PoolConfig(name="primer", preferred_kinds=[GroupTaskKind.PRIMER.value], workers=config.primer_workers),
            PoolConfig(
                name="follower",
                preferred_kinds=[GroupTaskKind.FOLLOWER.value],
                workers=config.follower_workers,
            ),
        ],
        event_bus=event_bus,
        result_sink=result_sink,
    )

    rng = random.Random(config.seed)
    executor = DemoExecutor(
        controller,
        rng=rng,
        min_delay_s=config.min_delay_s,
        max_delay_s=config.max_delay_s,
    )

    group_ids = []
    for idx in range(config.groups):
        group_id = f"group-{idx + 1}"
        await controller.add_group(
            GroupSpec(
                group_id=group_id,
                followers_total=config.followers_per_group,
                payload={"group_id": group_id},
            )
        )
        group_ids.append(group_id)

    scheduler_task = asyncio.create_task(scheduler.run(controller, executor))
    done_event = asyncio.Event()
    results_task = asyncio.create_task(_drain_results(result_sink.queue, done_event))

    await asyncio.gather(*(controller.wait_group_done(gid) for gid in group_ids))
    await controller.close()
    report = await scheduler_task
    done_event.set()
    ok, failed = await results_task

    jsonl_sink.close()

    print("Run complete.")
    print(f"Queued: {report.queued}")
    print(f"Finished: {report.finished}")
    print(f"Failed: {report.failed}")
    print(f"Results OK: {ok} Failed: {failed}")
    print(f"Events written: {config.event_jsonl}")
    print("Attach TUI: acty-tui follow " + config.event_jsonl)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run a group-only scheduler demo with JSONL events.")
    parser.add_argument("--groups", type=int, default=3)
    parser.add_argument("--followers-per-group", type=int, default=4)
    parser.add_argument("--primer-workers", type=int, default=1)
    parser.add_argument("--follower-workers", type=int, default=2)
    parser.add_argument("--min-delay-s", type=float, default=0.01)
    parser.add_argument("--max-delay-s", type=float, default=0.05)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--event-jsonl", type=str, default="events.jsonl")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    config = DemoConfig(
        groups=args.groups,
        followers_per_group=args.followers_per_group,
        primer_workers=args.primer_workers,
        follower_workers=args.follower_workers,
        min_delay_s=args.min_delay_s,
        max_delay_s=args.max_delay_s,
        seed=args.seed,
        event_jsonl=args.event_jsonl,
    )
    asyncio.run(run_demo(config))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
