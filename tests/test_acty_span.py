from acty_core.core import FollowerId, GroupId, Job, JobId
from acty_core.telemetry.acty_span import build_acty_span_attributes, extract_run_name


def test_build_acty_span_attributes_includes_job_fields() -> None:
    job = Job(
        id=JobId("job-1"),
        kind="llm",
        group_id=GroupId("group-1"),
        follower_id=FollowerId("follower-1"),
        attempt=2,
        original_job_id=JobId("job-0"),
        result_handler_attempt=3,
    )
    attrs = build_acty_span_attributes(job, {"config": {"run_name": "demo"}})

    assert attrs["acty.job_id"] == "job-1"
    assert attrs["acty.kind"] == "llm"
    assert attrs["acty.group_id"] == "group-1"
    assert attrs["acty.follower_id"] == "follower-1"
    assert attrs["acty.attempt"] == 2
    assert attrs["acty.original_job_id"] == "job-0"
    assert attrs["acty.result_handler_attempt"] == 3
    assert attrs["acty.run_name"] == "demo"


def test_extract_run_name_falls_back_to_top_level() -> None:
    assert extract_run_name({"run_name": "top"}) == "top"
    assert extract_run_name({}) is None
