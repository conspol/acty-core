import pytest

from acty_core.lifecycle import FollowerDispatchPolicy


def test_target_requires_explicit_total_or_min() -> None:
    with pytest.raises(ValueError, match="target mode requires target_total"):
        FollowerDispatchPolicy(mode="target")


def test_target_total_must_be_positive() -> None:
    with pytest.raises(ValueError, match="target_total must be > 0"):
        FollowerDispatchPolicy(mode="target", target_total=0)
