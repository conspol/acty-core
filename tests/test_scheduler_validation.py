import pytest

from acty_core.scheduler import PoolConfig, WorkStealingScheduler


def test_max_deferrals_negative() -> None:
    with pytest.raises(ValueError, match="max_deferrals must be >= 0"):
        WorkStealingScheduler(
            pools=[PoolConfig(name="p", preferred_kinds=["seed"], workers=1)],
            max_deferrals=-1,
        )
