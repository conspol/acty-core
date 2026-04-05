import pytest

from acty_core.lifecycle.groups import GroupDependency, GroupDependencyPolicy, normalize_dependencies


def test_normalize_dependencies_dedupes_and_sorts() -> None:
    deps = [
        GroupDependency(group_id="b", policy=GroupDependencyPolicy.ON_DONE),
        GroupDependency(group_id="a", policy=GroupDependencyPolicy.ON_DONE),
        GroupDependency(group_id="b", policy=GroupDependencyPolicy.ON_DONE),
    ]

    normalized = normalize_dependencies(deps)

    assert normalized == (
        ("a", GroupDependencyPolicy.ON_DONE, None),
        ("b", GroupDependencyPolicy.ON_DONE, None),
    )


def test_normalize_dependencies_conflict_raises() -> None:
    deps = [
        GroupDependency(group_id="g1", policy=GroupDependencyPolicy.ON_DONE),
        GroupDependency(group_id="g1", policy=GroupDependencyPolicy.REQUIRE_SUCCESS),
    ]

    with pytest.raises(ValueError, match="conflicting dependency policies"):
        normalize_dependencies(deps)


def test_normalize_dependencies_includes_timeout() -> None:
    deps = [GroupDependency(group_id="g1", policy=GroupDependencyPolicy.REQUIRE_SUCCESS)]

    normalized = normalize_dependencies(deps, timeout_s=3.5)

    assert normalized == (("g1", GroupDependencyPolicy.REQUIRE_SUCCESS, 3.5),)


def test_normalize_dependencies_prefers_explicit_timeout() -> None:
    deps = [GroupDependency(group_id="g1", policy=GroupDependencyPolicy.ON_DONE, timeout_s=1.25)]

    normalized = normalize_dependencies(deps, timeout_s=3.5)

    assert normalized == (("g1", GroupDependencyPolicy.ON_DONE, 1.25),)


def test_normalize_dependencies_conflicting_timeouts_raise() -> None:
    deps = [
        GroupDependency(group_id="g1", policy=GroupDependencyPolicy.ON_DONE, timeout_s=1.0),
        GroupDependency(group_id="g1", policy=GroupDependencyPolicy.ON_DONE, timeout_s=2.0),
    ]

    with pytest.raises(ValueError, match="conflicting dependency timeouts"):
        normalize_dependencies(deps)


def test_normalize_dependencies_validates_entries() -> None:
    with pytest.raises(ValueError, match="GroupDependency"):
        normalize_dependencies(["not-a-dep"])  # type: ignore[list-item]
