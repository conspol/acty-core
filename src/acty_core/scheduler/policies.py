"""Scheduling policy interfaces and defaults."""

from __future__ import annotations

from typing import Protocol

from acty_core.core.types import Job


class SchedulingPolicy(Protocol):
    def admit(self, job: Job) -> bool: ...

    def queue_name(self, job: Job) -> str: ...

    def on_job_started(self, job: Job) -> None: ...

    def on_job_finished(self, job: Job, ok: bool) -> None: ...


class AllowAllPolicy:
    def admit(self, job: Job) -> bool:
        return True

    def queue_name(self, job: Job) -> str:
        return "default"

    def on_job_started(self, job: Job) -> None:
        return None

    def on_job_finished(self, job: Job, ok: bool) -> None:
        return None


class KindQueuePolicy(AllowAllPolicy):
    def queue_name(self, job: Job) -> str:
        return job.kind
