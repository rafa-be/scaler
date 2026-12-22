from collections import deque
from math import isfinite, sqrt
from statistics import fmean
from time import monotonic
from typing import Deque, Tuple

from scaler.scheduler.policies.scaling.estimators.mixins import ScalingEstimator
from scaler.scheduler.types import ClusterState
from scaler.utility.capability import FrozenCapabilities


class TargetLoadEstimator(ScalingEstimator):
    """Estimate worker demand from the historical load of the cluster, trying to average the requested `target_load`.

    With a constant number of outstanding tasks, the load per worker tends toward `target_load`. However, when task
    counts change rapidly, the rolling average can lag and the load may significantly differ from the target.
    """

    def __init__(self, window_seconds: int = 60, target_load: float = 0.8) -> None:
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive")
        if not isfinite(target_load) or target_load <= 0:
            raise ValueError("target_load must be positive and finite")

        self._window_seconds = window_seconds
        self._target_load = target_load
        self._samples: Deque[Tuple[float, float]] = deque()
        self._desired = 0

    def update(self, cluster_state: ClusterState) -> None:
        now = monotonic()
        counts = cluster_state.n_tasks_by_capset
        n_tasks = counts.get(frozenset(), 0) if counts else cluster_state.n_tasks
        n_workers = cluster_state.n_workers

        # Adds the new sample

        if n_workers == 0:
            sample = 1.0 if n_tasks > 0 else 0.0
        else:
            sample = sqrt(n_tasks * n_workers / self._target_load)

        self._samples.append((now, sample))

        # Cleanup out of window samples

        while now - self._samples[0][0] >= self._window_seconds:
            self._samples.popleft()

        # Average the historical load-weighted task count.

        target = round(fmean(value for _, value in self._samples))

        if n_tasks > 0:
            self._desired = max(1, target)
        else:
            self._desired = target

    def estimate(self, capabilities: FrozenCapabilities = frozenset()) -> int:
        if capabilities:
            raise NotImplementedError("TargetLoadEstimator does not estimate per capability set")

        return self._desired
