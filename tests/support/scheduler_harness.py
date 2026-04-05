from __future__ import annotations

import pytest

from acty_core.lifecycle import GroupLifecycleController, GroupTaskKind
from acty_core.scheduler import PoolConfig, WorkStealingScheduler


@pytest.fixture
def controller() -> GroupLifecycleController:
    return GroupLifecycleController()


@pytest.fixture
def controller_with_bus(event_bus) -> GroupLifecycleController:
    return GroupLifecycleController(event_bus=event_bus)


@pytest.fixture
def default_pools() -> list[PoolConfig]:
    return [
        PoolConfig(name="primer", preferred_kinds=[GroupTaskKind.PRIMER.value], workers=1),
        PoolConfig(name="follower", preferred_kinds=[GroupTaskKind.FOLLOWER.value], workers=1),
    ]


@pytest.fixture
def scheduler_factory(default_pools: list[PoolConfig]):
    def _factory(**kwargs):
        pools = kwargs.pop("pools", default_pools)
        return WorkStealingScheduler(pools=pools, **kwargs)

    return _factory
