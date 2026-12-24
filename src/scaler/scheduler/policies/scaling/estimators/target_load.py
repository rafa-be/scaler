from collections import deque
from math import isfinite, sqrt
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

        # Adds a new sample (only if the worker target changes)

        if n_workers == 0:
            sample = 1.0 if n_tasks > 0 else 0.0
        else:
            # The geometric mean of the current and ideal worker counts, damping abrupt scaling changes.
            sample = sqrt(n_tasks * n_workers / self._target_load)

        if self._samples and self._samples[-1][0] == now:
            self._samples.pop()
        if not self._samples or self._samples[-1][1] != sample:
            self._samples.append((now, sample))

        # Removes out of window samples

        window_start = now - self._window_seconds
        while len(self._samples) > 1 and self._samples[1][0] <= window_start:
            self._samples.popleft()

        # Weights the estimates by elapsed time, not by sampling count.

        worker_seconds = 0.0
        end = now
        for timestamp, value in reversed(self._samples):
            start = max(timestamp, window_start)
            worker_seconds += value * (end - start)
            end = start

        elapsed = now - end
        target = round(worker_seconds / elapsed if elapsed > 0 else sample)

        if n_tasks > 0:
            self._desired = max(1, target)
        else:
            self._desired = target

    def estimate(self, capabilities: FrozenCapabilities = frozenset()) -> int:
        if capabilities:
            raise NotImplementedError("TargetLoadEstimator does not estimate per capability set")

        return self._desired
