from collections import deque
from math import ceil
from time import monotonic
from typing import Deque, Tuple

from scaler.scheduler.policies.scaling.estimators.mixins import ScalingEstimator
from scaler.scheduler.types import ClusterState
from scaler.utility.capability import FrozenCapabilities


class LoadAverageEstimator(ScalingEstimator):
    """Estimate worker demand from the historical load of the cluster.

    Estimate the average load over the configured window, based on the time-weighted average number of queued and
    processing tasks.
    """

    def __init__(self, window_seconds: int = 180) -> None:
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive")

        self._window_seconds = window_seconds
        self._samples: Deque[Tuple[float, int]] = deque()
        self._desired = 0

    def update(self, cluster_state: ClusterState) -> None:
        now = monotonic()
        windows_start = now - self._window_seconds
        counts = cluster_state.n_tasks_by_capset
        n_tasks = counts.get(frozenset(), 0) if counts else cluster_state.n_tasks
        serving = cluster_state.n_workers - cluster_state.n_draining_workers

        # Adds the new sample

        if not self._samples:
            # Do not assume the first backlog existed before startup.
            self._samples.append((windows_start, min(serving, n_tasks)))
        if n_tasks != self._samples[-1][1]:
            self._samples.append((now, n_tasks))

        # Cleanup out of window samples

        while len(self._samples) > 1 and self._samples[1][0] <= windows_start:
            self._samples.popleft()

        # Sums the time-weighted task seconds.

        total_task_seconds = 0.0
        end = now
        for timestamp, task_count in reversed(self._samples):
            total_task_seconds += task_count * (end - max(timestamp, windows_start))
            end = timestamp

        target = ceil(total_task_seconds / self._window_seconds)
        if n_tasks > 0:
            self._desired = max(target, 1)
        else:
            self._desired = target

    def estimate(self, capabilities: FrozenCapabilities = frozenset()) -> int:
        if capabilities:
            raise NotImplementedError("LoadAverageEstimator does not estimate per capability set")

        return self._desired
