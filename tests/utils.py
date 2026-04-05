from __future__ import annotations

from collections.abc import AsyncIterator, Iterable
from typing import Any

from tests.support.asyncio_tools import wait_until, wait_until_async
from tests.support.event_bus_harness import RecordingEventSink as RecordingSink


class ListSource:
    def __init__(self, jobs: Iterable[Any]) -> None:
        self._jobs = list(jobs)

    async def stream_jobs(self) -> AsyncIterator[Any]:
        for job in self._jobs:
            yield job


class AsyncIterSource:
    def __init__(self, gen: AsyncIterator[Any]) -> None:
        self._gen = gen

    async def stream_jobs(self) -> AsyncIterator[Any]:
        async for job in self._gen:
            yield job


async def wait_for_group_absent(controller, group_id: str, *, timeout: float = 1.0) -> None:
    async def _missing() -> bool:
        return group_id not in await controller.list_group_ids()

    await wait_until_async(
        _missing,
        timeout=timeout,
        message=f"group {group_id} still present after timeout",
    )


async def wait_for_group_state(controller, group_id: str, state, *, timeout: float = 1.0) -> None:
    # No public per-group state accessor exists; use private state for test-only checks.
    await wait_until(
        lambda: controller._groups.get(group_id)
        and controller._groups[group_id].state is state,
        timeout=timeout,
        message=f"group {group_id} did not reach state {state}",
    )


async def wait_for_no_groups(controller, *, timeout: float = 1.0) -> None:
    async def _empty() -> bool:
        return not await controller.list_group_ids()

    await wait_until_async(_empty, timeout=timeout, message="expected no active groups")


__all__ = [
    "AsyncIterSource",
    "ListSource",
    "RecordingSink",
    "wait_for_group_absent",
    "wait_for_group_state",
    "wait_for_no_groups",
    "wait_until",
    "wait_until_async",
]
