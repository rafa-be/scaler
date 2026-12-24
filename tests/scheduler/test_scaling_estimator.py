import unittest
from unittest.mock import patch

from typing_extensions import override

from scaler.scheduler.policies.scaling.estimators import load_average, target_load
from scaler.scheduler.policies.scaling.estimators.incremental_ratio import IncrementalRatioEstimator
from scaler.scheduler.policies.scaling.estimators.load_average import LoadAverageEstimator
from scaler.scheduler.policies.scaling.estimators.mixins import ScalingEstimator
from scaler.scheduler.policies.scaling.estimators.ratio import RatioEstimator
from scaler.scheduler.policies.scaling.estimators.target_load import TargetLoadEstimator
from scaler.scheduler.types import ClusterState, WorkerManagerInfo
from scaler.utility.identifiers import WorkerManagerID


class TestRatioEstimator(unittest.TestCase):
    """Unit tests for RatioEstimator."""

    @override
    def setUp(self) -> None:
        self.estimator = RatioEstimator(upper_task_ratio=5)

    def test_basic_ratio(self) -> None:
        """10 tasks with ratio 5 -> desired = ceil(10/5) = 2."""
        self.estimator.update(ClusterState(n_tasks=10, n_workers=0, n_draining_workers=0))

        self.assertEqual(self.estimator.estimate(), 2)

    def test_zero_tasks_returns_zero(self) -> None:
        """Zero tasks -> zero desired."""
        self.estimator.update(ClusterState(n_tasks=0, n_workers=0, n_draining_workers=0))

        self.assertEqual(self.estimator.estimate(), 0)

    def test_capset_query(self) -> None:
        """Each capset is answered from its own task count."""
        gpu_capset = frozenset({"gpu"})
        tpu_capset = frozenset({"tpu"})
        self.estimator.update(
            ClusterState(
                n_tasks=15, n_workers=0, n_draining_workers=0, n_tasks_by_capset={gpu_capset: 10, tpu_capset: 5}
            )
        )

        self.assertEqual(self.estimator.estimate(gpu_capset), 2)
        self.assertEqual(self.estimator.estimate(tpu_capset), 1)
        self.assertEqual(self.estimator.estimate(frozenset({"unknown"})), 0)

    def test_capset_with_zero_tasks_returns_zero(self) -> None:
        """A capset with zero tasks asks for zero workers."""
        gpu_capset = frozenset({"gpu"})
        tpu_capset = frozenset({"tpu"})
        self.estimator.update(
            ClusterState(
                n_tasks=10, n_workers=0, n_draining_workers=0, n_tasks_by_capset={gpu_capset: 10, tpu_capset: 0}
            )
        )

        self.assertEqual(self.estimator.estimate(tpu_capset), 0)

    def test_minimum_one_worker(self) -> None:
        """A single task still asks for one worker."""
        self.estimator.update(ClusterState(n_tasks=1, n_workers=0, n_draining_workers=0))

        self.assertEqual(self.estimator.estimate(), 1)

    def test_does_not_clamp_by_manager_max(self) -> None:
        """Manager limits are the policy's job: the estimator returns the raw demand."""
        manager_id = WorkerManagerID(b"mgr1")
        manager = WorkerManagerInfo(
            manager_id=manager_id, max_task_concurrency=3, worker_count=0, capabilities=frozenset()
        )
        self.estimator.update(
            ClusterState(n_tasks=50, n_workers=0, n_draining_workers=0, managers={manager_id: manager})
        )

        self.assertEqual(self.estimator.estimate(), 10)

    def test_before_update_returns_zero(self) -> None:
        """estimate() before any update() returns 0."""
        self.assertEqual(self.estimator.estimate(), 0)

    def test_custom_upper_task_ratio(self) -> None:
        """Custom upper_task_ratio changes the computation."""
        estimator = RatioEstimator(upper_task_ratio=2)
        estimator.update(ClusterState(n_tasks=10, n_workers=0, n_draining_workers=0))

        self.assertEqual(estimator.estimate(), 5)


class TestIncrementalRatioEstimator(unittest.TestCase):
    """Unit tests for IncrementalRatioEstimator: cluster-wide demand adjusted incrementally."""

    @override
    def setUp(self) -> None:
        self.estimator = IncrementalRatioEstimator(lower_task_ratio=1, upper_task_ratio=10)

    def test_no_workers_no_tasks_returns_zero(self) -> None:
        """No workers and no tasks: desired is 0."""
        self.estimator.update(ClusterState(n_tasks=0, n_workers=0, n_draining_workers=0))

        self.assertEqual(self.estimator.estimate(), 0)

    def test_no_workers_with_tasks_returns_one(self) -> None:
        """No workers but tasks pending: desired is 1 to bootstrap."""
        self.estimator.update(ClusterState(n_tasks=5, n_workers=0, n_draining_workers=0))

        self.assertEqual(self.estimator.estimate(), 1)

    def test_high_ratio_returns_workers_plus_one(self) -> None:
        """Task/worker ratio above upper threshold: desired is n_workers + 1."""
        self.estimator.update(ClusterState(n_tasks=20, n_workers=1, n_draining_workers=0))

        self.assertEqual(self.estimator.estimate(), 2)

    def test_low_ratio_with_tasks_returns_floor(self) -> None:
        """Task/worker ratio below lower threshold with tasks: desired is max(1, ceil(tasks/upper))."""
        self.estimator.update(ClusterState(n_tasks=5, n_workers=10, n_draining_workers=0))

        self.assertEqual(self.estimator.estimate(), 1)

    def test_low_ratio_no_tasks_returns_zero(self) -> None:
        """Task/worker ratio below lower threshold with no tasks: desired is 0."""
        self.estimator.update(ClusterState(n_tasks=0, n_workers=5, n_draining_workers=0))

        self.assertEqual(self.estimator.estimate(), 0)

    def test_ratio_in_band_returns_workers(self) -> None:
        """Task/worker ratio within [lower, upper]: desired equals n_workers."""
        self.estimator.update(ClusterState(n_tasks=15, n_workers=5, n_draining_workers=0))

        self.assertEqual(self.estimator.estimate(), 5)

    def test_draining_workers_are_not_supply(self) -> None:
        """Draining workers do not count toward the ratio: 20 tasks on 1 serving worker is ratio 20, so +1."""
        self.estimator.update(ClusterState(n_tasks=20, n_workers=2, n_draining_workers=1))

        self.assertEqual(self.estimator.estimate(), 2)

    def test_raises_on_capability_query(self) -> None:
        """Raises NotImplementedError when asked about a capability set."""
        self.estimator.update(ClusterState(n_tasks=10, n_workers=2, n_draining_workers=0))

        with self.assertRaises(NotImplementedError):
            self.estimator.estimate(frozenset({"gpu"}))

    def test_tasks_with_capabilities_are_not_generic_demand(self) -> None:
        """Only the 5 generic tasks count: a ratio of 5 on 1 worker holds, where all 20 tasks would add a worker."""
        gpu_capset = frozenset({"gpu"})
        self.estimator.update(
            ClusterState(
                n_tasks=20, n_workers=1, n_draining_workers=0, n_tasks_by_capset={frozenset(): 5, gpu_capset: 15}
            )
        )

        self.assertEqual(self.estimator.estimate(), 1)

    def test_before_update_returns_zero(self) -> None:
        """estimate() before any update() returns 0."""
        self.assertEqual(self.estimator.estimate(), 0)


class TestWindowedEstimators(unittest.TestCase):
    WINDOW_SECONDS = 60
    TARGET_SETTLING_WINDOWS = 10

    @override
    def setUp(self) -> None:
        self._second = 0
        for module in (load_average, target_load):
            clock = patch.object(module, "monotonic", lambda: self._second)
            clock.start()
            self.addCleanup(clock.stop)

        self._estimators = (
            LoadAverageEstimator(window_seconds=self.WINDOW_SECONDS),
            TargetLoadEstimator(window_seconds=self.WINDOW_SECONDS, target_load=0.8),
        )

    def _run(self, estimator: ScalingEstimator, n_tasks: int, n_workers: int, updates: int) -> int:
        for _ in range(updates):
            estimator.update(ClusterState(n_tasks=n_tasks, n_workers=n_workers, n_draining_workers=0))
            n_workers = estimator.estimate()
            self._second += 1
        return n_workers

    def test_load_average_converges_in_one_window(self) -> None:
        """Sustained demand needs one worker per task regardless of the initial worker count."""
        for tasks, starts in ((15, (0, 2, 40)), (1, (1, 2))):
            for workers in starts:
                with self.subTest(tasks=tasks, workers=workers):
                    estimator = LoadAverageEstimator(window_seconds=self.WINDOW_SECONDS)
                    self.assertEqual(self._run(estimator, tasks, workers, self.WINDOW_SECONDS + 1), tasks)

    def test_target_load_settles_and_holds(self) -> None:
        """The worker count stays at one acceptable value for a full window after settling."""
        settling_seconds = self.TARGET_SETTLING_WINDOWS * self.WINDOW_SECONDS
        for tasks, target, starts, acceptable in (
            (15, 0.8, (0, 2, 40), (18, 19)),
            (15, 0.5, (0, 2, 40), (29, 30)),
            (1, 0.8, (1, 2), (1, 2)),
        ):
            for workers in starts:
                with self.subTest(tasks=tasks, target=target, workers=workers):
                    estimator = TargetLoadEstimator(window_seconds=self.WINDOW_SECONDS, target_load=target)
                    settled = self._run(estimator, tasks, workers, settling_seconds + 1)
                    self.assertIn(settled, acceptable)
                    for _ in range(self.WINDOW_SECONDS):
                        workers = self._run(estimator, tasks, settled, updates=1)
                        self.assertEqual(workers, settled)

    def test_initial_idle_returns_zero(self) -> None:
        """No workers are requested before the first update or for an idle cluster."""
        for estimator in self._estimators:
            with self.subTest(estimator=type(estimator).__name__):
                self.assertEqual(estimator.estimate(), 0)
                self.assertEqual(self._run(estimator, n_tasks=0, n_workers=10, updates=1), 0)

    def test_cold_start_requests_one_worker(self) -> None:
        """One task requests one worker on startup and after a full idle window."""
        for estimator in self._estimators:
            with self.subTest(estimator=type(estimator).__name__):
                self.assertEqual(self._run(estimator, n_tasks=1, n_workers=0, updates=1), 1)
                self.assertEqual(self._run(estimator, n_tasks=0, n_workers=1, updates=self.WINDOW_SECONDS + 1), 0)
                self.assertEqual(self._run(estimator, n_tasks=1, n_workers=0, updates=1), 1)

    def test_idle_window_releases_worker(self) -> None:
        """Three idle seconds retain the worker, but a full idle window releases it."""
        brief_idle_seconds = 3
        for estimator in self._estimators:
            with self.subTest(estimator=type(estimator).__name__):
                workers = self._run(estimator, n_tasks=1, n_workers=1, updates=self.WINDOW_SECONDS)
                self.assertEqual(workers, 1)
                workers = self._run(estimator, n_tasks=0, n_workers=workers, updates=brief_idle_seconds + 1)
                self.assertEqual(workers, 1)
                self.assertEqual(self._run(estimator, 0, workers, self.WINDOW_SECONDS - brief_idle_seconds), 0)

    def test_load_average_weights_elapsed_time(self) -> None:
        """Extra observations do not change the average of 15 seconds at 20 tasks and 45 seconds at 4."""
        estimator = LoadAverageEstimator(window_seconds=self.WINDOW_SECONDS)
        for self._second in (0, 1, 3, 8, 14, 15, self.WINDOW_SECONDS):
            tasks = 20 if self._second < 15 else 4
            estimator.update(ClusterState(n_tasks=tasks, n_workers=0, n_draining_workers=0))

        self.assertEqual(estimator.estimate(), 8)

    def test_target_load_weights_elapsed_time(self) -> None:
        """Sparse and irregular heartbeats both give 15 seconds at 20 workers and 45 at 4."""
        high = ClusterState(n_tasks=100, n_workers=4, n_draining_workers=0)
        low = ClusterState(n_tasks=4, n_workers=4, n_draining_workers=0)
        change_second = 30
        for observations in ((0, change_second, 75), (0, 2, 11, 19, 24, 29, change_second, 37, 75)):
            with self.subTest(observations=observations):
                estimator = TargetLoadEstimator(window_seconds=self.WINDOW_SECONDS, target_load=1.0)
                for self._second in observations:
                    estimator.update(high if self._second < change_second else low)
                self.assertEqual(estimator.estimate(), 8)

    def test_target_load_startup_and_expiry(self) -> None:
        """The latest initial target holds for 10 of the first 30 seconds and expires after a full idle window."""
        estimator = TargetLoadEstimator(window_seconds=self.WINDOW_SECONDS, target_load=1.0)
        idle = ClusterState(n_tasks=0, n_workers=1, n_draining_workers=0)
        estimator.update(idle)
        estimator.update(ClusterState(n_tasks=36, n_workers=1, n_draining_workers=0))
        self.assertEqual(estimator.estimate(), 6)

        idle_start = 10
        self._second = idle_start
        estimator.update(idle)
        self.assertEqual(estimator.estimate(), 6)
        self._second = 30
        estimator.update(idle)
        self.assertEqual(estimator.estimate(), 2)
        self._second = idle_start + self.WINDOW_SECONDS
        estimator.update(idle)
        self.assertEqual(estimator.estimate(), 0)

    def test_target_load_counts_draining_workers(self) -> None:
        """The first estimate includes all four workers, even when two are draining."""
        estimator = TargetLoadEstimator(window_seconds=self.WINDOW_SECONDS, target_load=0.8)
        estimator.update(ClusterState(n_tasks=80, n_workers=4, n_draining_workers=2))

        self.assertEqual(estimator.estimate(), 20)


if __name__ == "__main__":
    unittest.main()
