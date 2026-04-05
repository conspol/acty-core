"""Group-only example using CacheRegistry with SQLite storage."""

from __future__ import annotations

import argparse
import asyncio
import random
from dataclasses import dataclass

from acty_core.cache import CacheRegistry
from acty_core.cache.storage_sqlite import SQLiteStorage
from acty_core.core.types import Job, JobResult
from acty_core.lifecycle import GroupLifecycleController, GroupSpec, GroupTaskKind
from acty_core.scheduler import PoolConfig, WorkStealingScheduler


class DemoCacheProvider:
    name = "demo"

    def fingerprint(self, primer, context=None) -> str:
        return f"{primer}:{context}"

    async def create(self, primer, context=None) -> str | None:
        return f"ref:{primer}"

    async def wait_ready(self, provider_ref, timeout_s=None) -> None:
        return None

    async def invalidate(self, provider_ref) -> None:
        return None


@dataclass
class DemoCounters:
    primer_jobs: int = 0
    follower_jobs: int = 0


@dataclass(frozen=True)
class DemoConfig:
    followers_per_group: int = 3
    primer_workers: int = 1
    follower_workers: int = 2
    min_delay_s: float = 0.01
    max_delay_s: float = 0.05
    seed: int = 0
    cache_path: str = "cache.sqlite"


class DemoExecutor:
    def __init__(
        self,
        controller: GroupLifecycleController,
        counters: DemoCounters,
        *,
        rng: random.Random,
        min_delay_s: float,
        max_delay_s: float,
    ) -> None:
        self._controller = controller
        self._counters = counters
        self._rng = rng
        self._min_delay_s = min_delay_s
        self._max_delay_s = max_delay_s

    async def execute(self, job: Job, *, pool: str) -> JobResult:
        group_id = str(job.group_id) if job.group_id is not None else ""
        delay = self._rng.uniform(self._min_delay_s, self._max_delay_s)
        if job.kind == GroupTaskKind.PRIMER.value:
            self._counters.primer_jobs += 1
            await self._controller.mark_primer_started(group_id)
            await asyncio.sleep(delay)
            await self._controller.mark_primer_done(group_id)
        elif job.kind == GroupTaskKind.FOLLOWER.value:
            self._counters.follower_jobs += 1
            await asyncio.sleep(delay)
            await self._controller.mark_follower_done(group_id)
        else:
            await asyncio.sleep(delay)
        return JobResult(job_id=job.id, kind=job.kind, ok=True, output={"payload": job.payload})


async def run_pass(label: str, registry: CacheRegistry, config: DemoConfig) -> None:
    controller = GroupLifecycleController(cache_registry=registry)
    scheduler = WorkStealingScheduler(
        pools=[
            PoolConfig(name="primer", preferred_kinds=[GroupTaskKind.PRIMER.value], workers=config.primer_workers),
            PoolConfig(
                name="follower",
                preferred_kinds=[GroupTaskKind.FOLLOWER.value],
                workers=config.follower_workers,
            ),
        ],
    )

    counters = DemoCounters()
    rng = random.Random(config.seed)
    executor = DemoExecutor(
        controller,
        counters,
        rng=rng,
        min_delay_s=config.min_delay_s,
        max_delay_s=config.max_delay_s,
    )

    group_id = f"{label}-group"
    await controller.add_group(
        GroupSpec(
            group_id=group_id,
            followers_total=config.followers_per_group,
            payload={"group_id": group_id},
            cache_group_id="shared-cache",
            primer_content="primer-v1",
        )
    )

    await scheduler.run(controller, executor)
    await controller.wait_group_done(group_id)
    await controller.close()

    print(f"{label}: primer_jobs={counters.primer_jobs} follower_jobs={counters.follower_jobs}")


async def run_demo(config: DemoConfig) -> None:
    storage = SQLiteStorage(config.cache_path)
    provider = DemoCacheProvider()

    registry = CacheRegistry(provider, storage=storage)
    await run_pass("first", registry, config)
    await storage.close()

    # New registry + storage simulates a new process using the same SQLite cache.
    storage = SQLiteStorage(config.cache_path)
    registry2 = CacheRegistry(DemoCacheProvider(), storage=storage)
    await run_pass("second", registry2, config)
    await storage.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run group-only demo with CacheRegistry + SQLite.")
    parser.add_argument("--followers-per-group", type=int, default=3)
    parser.add_argument("--primer-workers", type=int, default=1)
    parser.add_argument("--follower-workers", type=int, default=2)
    parser.add_argument("--min-delay-s", type=float, default=0.01)
    parser.add_argument("--max-delay-s", type=float, default=0.05)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--cache-path", type=str, default="cache.sqlite")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    config = DemoConfig(
        followers_per_group=args.followers_per_group,
        primer_workers=args.primer_workers,
        follower_workers=args.follower_workers,
        min_delay_s=args.min_delay_s,
        max_delay_s=args.max_delay_s,
        seed=args.seed,
        cache_path=args.cache_path,
    )
    asyncio.run(run_demo(config))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
