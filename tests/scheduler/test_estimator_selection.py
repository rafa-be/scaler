import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scaler.config.common.policy import ScalingUnion, WaterfallManagerConfig
from scaler.config.constants import NO_LIMIT
from scaler.config.section.scheduler import SchedulerConfig
from scaler.scheduler.policies.scaling.capability import CapabilityScalingPolicy
from scaler.scheduler.policies.scaling.estimators.ratio import RatioEstimator
from scaler.scheduler.policies.scaling.mixins import ScalingPolicy
from scaler.scheduler.policies.scaling.vanilla import VanillaScalingPolicy
from scaler.scheduler.policies.scaling.waterfall import WaterfallScalingPolicy
from scaler.scheduler.policies.utility import create_scaling_policy
from scaler.scheduler.types import ClusterState, WorkerManagerInfo
from scaler.utility.capability import FrozenCapabilities
from scaler.utility.identifiers import WorkerManagerID

MANAGER = WorkerManagerID.from_string("local")
GENERIC: FrozenCapabilities = frozenset()
GPU = frozenset({"gpu"})
WATERFALL = 'policy = "waterfall"\nmanagers.local.priority = 1'
CAPABILITY = 'policy = "capability"'


def _parse(settings: str, *args: str) -> ScalingUnion:
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "config.toml"
        path.write_text(
            '[scheduler]\nbind_address = "tcp://127.0.0.1:6378"\nobject_storage_address = "tcp://127.0.0.1:6379"\n'
            f"[scheduler.scaling]\n{settings}",
            encoding="utf-8",
        )
        with patch("sys.argv", ["scaler_scheduler", "--config", str(path), *args]):
            return SchedulerConfig.parse("Scaler Scheduler", "scheduler").scaling


def _requests(policy: ScalingPolicy, generic: int = 12, gpu: int = 12) -> dict[FrozenCapabilities, int]:
    manager = WorkerManagerInfo(manager_id=MANAGER, worker_count=4, max_task_concurrency=NO_LIMIT, capabilities=GPU)
    state = ClusterState(
        n_tasks=generic + gpu,
        n_workers=manager.worker_count,
        n_draining_workers=0,
        n_tasks_by_capset={GENERIC: generic, GPU: gpu} if gpu else {GENERIC: generic},
        managers={MANAGER: manager},
    )
    (command,) = policy.get_scaling_commands(MANAGER, state)
    return {frozenset(r.capabilities): r.taskConcurrency for r in command.setDesiredTaskConcurrencyRequests}


class TestEstimatorSelection(unittest.TestCase):
    def test_defaults_and_explicit_choices_on_mixed_tasks(self) -> None:
        for settings, default, expected in (
            ("", "incremental-ratio", {GENERIC: 4}),
            (CAPABILITY, "ratio", {GENERIC: 3, GPU: 3}),
            (WATERFALL, "ratio", {GENERIC: 3, GPU: 3}),
        ):
            for selector in ("", f'estimator = "{default}"'):
                with self.subTest(settings=settings, selector=selector):
                    self.assertEqual(_requests(create_scaling_policy(_parse(f"{settings}\n{selector}"))), expected)

        for settings, name, expected in (
            ("", "ratio", {GENERIC: 3}),
            ("", "target-load", {GENERIC: 5}),
            (CAPABILITY, "incremental-ratio", {GENERIC: 4}),
            (WATERFALL, "target-load", {GENERIC: 8}),
        ):
            with self.subTest(settings=settings, name=name):
                policy = create_scaling_policy(_parse(f'{settings}\nestimator = "{name}"'))
                self.assertEqual(_requests(policy, gpu=0), expected)

    def test_unsupported_capabilities_raise_on_demand(self) -> None:
        for settings in (CAPABILITY, WATERFALL):
            for name in ("incremental-ratio", "target-load", "load-average"):
                with self.subTest(settings=settings, name=name):
                    policy = create_scaling_policy(_parse(f'{settings}\nestimator = "{name}"'))
                    with self.assertRaises(NotImplementedError):
                        _requests(policy)

    def test_injected_ratio_applies_to_every_requested_group(self) -> None:
        rules = {MANAGER: WaterfallManagerConfig(1)}
        self.assertEqual(_requests(VanillaScalingPolicy({}, RatioEstimator(6))), {GENERIC: 2})
        self.assertEqual(_requests(CapabilityScalingPolicy(RatioEstimator(6))), {GENERIC: 2, GPU: 2})
        self.assertEqual(_requests(WaterfallScalingPolicy(rules, RatioEstimator(6))), {GENERIC: 2, GPU: 2})

    def test_capability_omits_idle_groups_despite_recent_load(self) -> None:
        policy = create_scaling_policy(_parse(f'{CAPABILITY}\nestimator = "load-average"'))
        with patch("scaler.scheduler.policies.scaling.estimators.load_average.monotonic", side_effect=[0, 90]):
            self.assertEqual(_requests(policy, gpu=0), {GENERIC: 4})
            self.assertEqual(_requests(policy, 0, 0), {})

    def test_waterfall_history_survives_heartbeats_but_not_policy_recreation(self) -> None:
        config = _parse(f'{WATERFALL}\nestimator = "load-average"')
        policy = create_scaling_policy(config)
        with patch("scaler.scheduler.policies.scaling.estimators.load_average.monotonic", side_effect=[0, 90, 90]):
            self.assertEqual(_requests(policy, gpu=0), {GENERIC: 4})
            self.assertEqual(_requests(policy, 0, 0), {GENERIC: 8})
            self.assertEqual(_requests(create_scaling_policy(config), 0, 0), {GENERIC: 0})

    def test_validation_uses_the_effective_policy(self) -> None:
        settings = 'policy = "static"\nestimator = "ratio"'
        config = _parse(settings, "--scaling-policy", "capability")
        self.assertEqual(_requests(create_scaling_policy(config)), {GENERIC: 3, GPU: 3})
        with self.assertRaisesRegex(ValueError, "scaling.*estimator"):
            _parse('estimator = "ratio"', "--scaling-policy", "static")
        with self.assertRaisesRegex(ValueError, "scaling.*estimator"):
            _parse(settings)
        for policy in ("", CAPABILITY, WATERFALL):
            for value in ('"unknown"', "1", "false", "[]", "{}"):
                with self.subTest(policy=policy, value=value), self.assertRaisesRegex(ValueError, "scaling.*estimator"):
                    _parse(f"{policy}\nestimator = {value}")
