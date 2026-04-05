import asyncio

import pytest

from acty_core.core.types import JobId, JobResult
from acty_core.results import (
    AsyncQueueResultSink,
    AwaitableResultSink,
    InMemoryResultSink,
    ResultFanout,
    RetryAwareAwaitableResultSink,
)


@pytest.mark.asyncio
async def test_in_memory_sink_records_results() -> None:
    sink = InMemoryResultSink()
    result = JobResult(job_id=JobId("job-1"), kind="seed", ok=True)

    await sink.handle(result)

    assert sink.results == [result]


@pytest.mark.asyncio
async def test_async_queue_sink_block() -> None:
    sink = AsyncQueueResultSink(maxsize=1, drop_policy="block")
    r1 = JobResult(job_id=JobId("job-1"), kind="seed", ok=True)
    r2 = JobResult(job_id=JobId("job-2"), kind="seed", ok=True)

    await sink.handle(r1)
    task = asyncio.create_task(sink.handle(r2))

    # Second handle should block while queue is full.
    await asyncio.sleep(0)
    assert not task.done()

    # Drain one item to unblock.
    _ = await sink.queue.get()
    sink.queue.task_done()

    await asyncio.wait_for(task, timeout=1.0)
    assert sink.queue.qsize() == 1
    assert sink.dropped == 0


@pytest.mark.asyncio
async def test_async_queue_sink_drop_newest() -> None:
    sink = AsyncQueueResultSink(maxsize=1, drop_policy="drop_newest")
    r1 = JobResult(job_id=JobId("job-1"), kind="seed", ok=True)
    r2 = JobResult(job_id=JobId("job-2"), kind="seed", ok=True)

    await sink.handle(r1)
    await sink.handle(r2)

    assert sink.queue.qsize() == 1
    assert sink.dropped == 1


@pytest.mark.asyncio
async def test_async_queue_sink_drop_oldest() -> None:
    sink = AsyncQueueResultSink(maxsize=1, drop_policy="drop_oldest")
    r1 = JobResult(job_id=JobId("job-1"), kind="seed", ok=True)
    r2 = JobResult(job_id=JobId("job-2"), kind="seed", ok=True)

    await sink.handle(r1)
    await sink.handle(r2)

    assert sink.queue.qsize() == 1
    assert sink.dropped == 1

    # Oldest should be removed; newest should remain
    got = await sink.queue.get()
    assert got.job_id == r2.job_id


@pytest.mark.asyncio
async def test_awaitable_result_sink_resolves_future() -> None:
    sink = AwaitableResultSink()
    job_id = JobId("job-1")
    future = sink.register(job_id)
    result = JobResult(job_id=job_id, kind="primer", ok=True)

    await sink.handle(result)

    got = await asyncio.wait_for(future, timeout=1.0)
    assert got == result


@pytest.mark.asyncio
async def test_awaitable_result_sink_cancel_jobs() -> None:
    sink = AwaitableResultSink()
    job_keep = JobId("job-keep")
    job_cancel = JobId("job-cancel")

    keep_future = sink.register(job_keep)
    cancel_future = sink.register(job_cancel)

    sink.cancel_jobs([job_cancel])

    assert cancel_future.cancelled()
    assert not keep_future.done()


@pytest.mark.asyncio
async def test_awaitable_result_sink_resolve() -> None:
    sink = AwaitableResultSink()
    job_id = JobId("job-resolve")
    future = sink.register(job_id)
    result = JobResult(job_id=job_id, kind="primer", ok=False, error="finalized")

    resolved = sink.resolve(job_id, result)

    assert resolved is True
    got = await asyncio.wait_for(future, timeout=1.0)
    assert got == result


@pytest.mark.asyncio
async def test_retry_aware_result_sink_resolve() -> None:
    sink = RetryAwareAwaitableResultSink()
    job_id = JobId("job-retry-resolve")
    future = sink.register(job_id)
    result = JobResult(job_id=job_id, kind="follower", ok=False, error="finalized")

    resolved = sink.resolve(job_id, result)

    assert resolved is True
    got = await asyncio.wait_for(future, timeout=1.0)
    assert got == result


@pytest.mark.asyncio
async def test_retry_aware_result_sink_defers_result_handler_retry() -> None:
    sink = RetryAwareAwaitableResultSink()
    original_job_id = JobId("job-original")
    future = sink.register(original_job_id)

    resubmit_result = JobResult(
        job_id=JobId("job-resubmit-1"),
        kind="primer",
        ok=False,
        error="result_handler_resubmit",
        meta={
            "original_job_id": str(original_job_id),
            "result_handler_retry_scheduled": True,
        },
    )
    await sink.handle(resubmit_result)

    await asyncio.sleep(0)
    assert not future.done()

    final_result = JobResult(
        job_id=JobId("job-final"),
        kind="primer",
        ok=True,
        meta={"original_job_id": str(original_job_id)},
    )
    await sink.handle(final_result)

    got = await asyncio.wait_for(future, timeout=1.0)
    assert got == final_result


@pytest.mark.asyncio
async def test_result_fanout_isolates_errors() -> None:
    class BadSink:
        async def handle(self, result: JobResult) -> None:
            raise RuntimeError("boom")

    class GoodSink:
        def __init__(self) -> None:
            self.results: list[JobResult] = []

        async def handle(self, result: JobResult) -> None:
            self.results.append(result)

    good = GoodSink()
    fanout = ResultFanout([BadSink(), good])
    result = JobResult(job_id=JobId("job-1"), kind="primer", ok=True)

    await fanout.handle(result)

    assert good.results == [result]
    assert fanout.stats.results == 1
    assert fanout.stats.sink_errors == 1
    assert fanout.errors == ["boom"]


@pytest.mark.asyncio
async def test_async_queue_sink_close_inserts_sentinel() -> None:
    sink = AsyncQueueResultSink(maxsize=1, drop_policy="drop_oldest")
    await sink.handle(JobResult(job_id=JobId("job-1"), kind="primer", ok=True))

    await sink.close()

    item = await asyncio.wait_for(sink.queue.get(), timeout=1.0)
    assert item is None
