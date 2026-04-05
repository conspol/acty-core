"""Acty span attribute helpers."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from acty_core.core import Job


def build_acty_span_attributes(job: Job, invoke_kwargs: Mapping[str, Any]) -> dict[str, Any]:
    attributes: dict[str, Any] = {
        "acty.job_id": str(job.id),
        "acty.kind": str(job.kind),
    }
    if job.group_id is not None:
        attributes["acty.group_id"] = str(job.group_id)
    if job.follower_id is not None:
        attributes["acty.follower_id"] = str(job.follower_id)
    if job.attempt is not None:
        attributes["acty.attempt"] = int(job.attempt)
    if job.original_job_id is not None:
        attributes["acty.original_job_id"] = str(job.original_job_id)
    if job.result_handler_attempt is not None:
        attributes["acty.result_handler_attempt"] = int(job.result_handler_attempt)
    if (run_name := extract_run_name(invoke_kwargs)) is not None:
        attributes["acty.run_name"] = run_name
    return attributes


def extract_run_name(invoke_kwargs: Mapping[str, Any]) -> str | None:
    if not isinstance(invoke_kwargs, Mapping):
        return None
    config = invoke_kwargs.get("config")
    run_name: Any = None
    if isinstance(config, Mapping):
        run_name = config.get("run_name")
    elif config is not None:
        run_name = getattr(config, "run_name", None)
    if run_name is None:
        run_name = invoke_kwargs.get("run_name")
    if run_name is None:
        return None
    return str(run_name)


__all__ = ["build_acty_span_attributes", "extract_run_name"]
