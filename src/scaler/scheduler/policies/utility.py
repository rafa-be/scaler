from typing import assert_never

from scaler.config.common.policy import (
    AllocationUnion,
    CapabilityAllocationConfig,
    CapabilityScalingConfig,
    EstimatorName,
    EvenLoadAllocationConfig,
    ScalingUnion,
    StaticScalingConfig,
    VanillaScalingConfig,
    WaterfallScalingConfig,
)
from scaler.config.constants import (
    SCALING_POLICY_INCREMENTAL_LOWER_RATIO,
    SCALING_POLICY_INCREMENTAL_UPPER_RATIO,
    SCALING_POLICY_LOAD_AVERAGE_WINDOW_SECONDS,
    SCALING_POLICY_RATIO,
    SCALING_POLICY_TARGET_LOAD,
    SCALING_POLICY_TARGET_LOAD_WINDOW_SECONDS,
)
from scaler.scheduler.policies.allocation.capability import CapabilityAllocationPolicy
from scaler.scheduler.policies.allocation.even_load import EvenLoadAllocationPolicy
from scaler.scheduler.policies.allocation.mixins import TaskAllocationPolicy
from scaler.scheduler.policies.scaling.capability import CapabilityScalingPolicy
from scaler.scheduler.policies.scaling.estimators.incremental_ratio import IncrementalRatioEstimator
from scaler.scheduler.policies.scaling.estimators.load_average import LoadAverageEstimator
from scaler.scheduler.policies.scaling.estimators.mixins import ScalingEstimator
from scaler.scheduler.policies.scaling.estimators.ratio import RatioEstimator
from scaler.scheduler.policies.scaling.estimators.target_load import TargetLoadEstimator
from scaler.scheduler.policies.scaling.mixins import ScalingPolicy
from scaler.scheduler.policies.scaling.static import StaticScalingPolicy
from scaler.scheduler.policies.scaling.types import WorkerManagerBounds
from scaler.scheduler.policies.scaling.vanilla import VanillaScalingPolicy
from scaler.scheduler.policies.scaling.waterfall import WaterfallScalingPolicy
from scaler.utility.identifiers import WorkerManagerID


def create_allocation_policy(config: AllocationUnion) -> TaskAllocationPolicy:
    match config:
        case EvenLoadAllocationConfig():
            return EvenLoadAllocationPolicy()
        case CapabilityAllocationConfig():
            return CapabilityAllocationPolicy()
        case _:
            assert_never(config)


def create_scaling_policy(config: ScalingUnion) -> ScalingPolicy:
    match config:
        case StaticScalingConfig():
            targets = {
                WorkerManagerID.from_string(manager_id): manager.task_concurrency
                for manager_id, manager in (config.managers or {}).items()
            }
            return StaticScalingPolicy(config.task_concurrency, targets)
        case VanillaScalingConfig():
            bounds = {
                WorkerManagerID.from_string(manager_id): WorkerManagerBounds(
                    min_task_concurrency=manager.min_task_concurrency, max_task_concurrency=manager.max_task_concurrency
                )
                for manager_id, manager in (config.managers or {}).items()
            }
            return VanillaScalingPolicy(bounds, create_estimator(config.estimator))
        case CapabilityScalingConfig():
            return CapabilityScalingPolicy(create_estimator(config.estimator))
        case WaterfallScalingConfig():
            rules = {
                WorkerManagerID.from_string(manager_id): manager for manager_id, manager in config.managers.items()
            }
            return WaterfallScalingPolicy(rules, create_estimator(config.estimator))
        case _:
            assert_never(config)


def create_estimator(name: EstimatorName) -> ScalingEstimator:
    match name:
        case "load-average":
            return LoadAverageEstimator(window_seconds=SCALING_POLICY_LOAD_AVERAGE_WINDOW_SECONDS)
        case "target-load":
            return TargetLoadEstimator(
                window_seconds=SCALING_POLICY_TARGET_LOAD_WINDOW_SECONDS, target_load=SCALING_POLICY_TARGET_LOAD
            )
        case "incremental-ratio":
            return IncrementalRatioEstimator(
                lower_task_ratio=SCALING_POLICY_INCREMENTAL_LOWER_RATIO,
                upper_task_ratio=SCALING_POLICY_INCREMENTAL_UPPER_RATIO,
            )
        case "ratio":
            return RatioEstimator(upper_task_ratio=SCALING_POLICY_RATIO)
        case _:
            assert_never(name)
