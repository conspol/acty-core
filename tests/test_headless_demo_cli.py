from __future__ import annotations

import importlib.util
import sys
from pathlib import Path


def _load_headless_module():
    root = Path(__file__).resolve().parents[1]
    module_path = root / "examples" / "group_headless.py"
    spec = importlib.util.spec_from_file_location("acty_core_group_headless", module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError("Failed to load group_headless module spec")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_headless_target_default_derived_from_workers() -> None:
    module = _load_headless_module()
    args = module.build_parser().parse_args(["--follower-workers", "4"])
    config = module.build_demo_config(args)
    policy = config.follower_dispatch_policy
    assert policy.mode == "target"
    assert policy.target_total == 4


def test_headless_target_zero_derived_from_workers() -> None:
    module = _load_headless_module()
    args = module.build_parser().parse_args(
        ["--follower-workers", "2", "--dispatch-target-total", "0"]
    )
    config = module.build_demo_config(args)
    policy = config.follower_dispatch_policy
    assert policy.mode == "target"
    assert policy.target_total == 2


def test_headless_eager_does_not_require_target_total() -> None:
    module = _load_headless_module()
    args = module.build_parser().parse_args(
        ["--dispatch-mode", "eager", "--dispatch-target-total", "0"]
    )
    config = module.build_demo_config(args)
    policy = config.follower_dispatch_policy
    assert policy.mode == "eager"
    assert policy.target_total is None
