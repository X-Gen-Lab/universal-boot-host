from concurrent.futures import Future, wait, FIRST_COMPLETED
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Event
import unittest

from uff_host.deployment.models import (
    Evidence, Mode, Resource, ResourceClaim, RunState, Task, TaskDependency, TaskState,
)
from uff_host.deployment.scheduler import RetryLater, Scheduler, TaskPaused, TaskResult
from uff_host.persistence.migrations import StationStoreError
from uff_host.persistence.station import StationStore

from test_deployment_domain import approval, plan, INSTANT


def graph(*tasks, policy="independent"):
    return replace(plan(), tasks=tasks, devices=(), jobs=(),
                   resources=(Resource("bus", Mode.EXCLUSIVE),), policy=policy)


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        path = Path(self.enterContext(TemporaryDirectory())) / "station.db"
        self.clock = INSTANT
        self.store = StationStore(path, "station", clock=lambda: self.clock)

    def run_graph(self, scheduler, value, key="call"):
        run = scheduler.submit(value, approval(value), key)
        scheduler.start(run.id)
        return run.id

    def advance(self, scheduler):
        if scheduler.active:
            done, _ = wait([work.future for work in scheduler.active.values()],
                           timeout=5, return_when=FIRST_COMPLETED)
            self.assertTrue(done, "worker failed to return")
        scheduler.step()

    def test_two_independent_workers_actually_overlap_then_join(self):
        pair = Barrier(2)
        calls = []

        def execute(task, attempt, pause):
            if task.id in {"a", "b"}:
                pair.wait(timeout=3)
            calls.append(task.id)
            return TaskResult(evidence=(Evidence.READY,))

        value = graph(Task("a", "read"), Task("b", "read"),
                      Task("z", "join", dependencies=(
                          TaskDependency("a", Evidence.READY), TaskDependency("b", Evidence.READY))))
        with Scheduler(self.store, execute, workers=2).open() as scheduler:
            run = self.run_graph(scheduler, value)
            scheduler.step()
            for _ in range(5):
                self.advance(scheduler)
                if self.store.run(run).state == RunState.COMPLETED:
                    break
            self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
            self.assertEqual(set(calls[:2]), {"a", "b"})
            self.assertEqual(calls[-1], "z")

    def test_conflicts_explain_wait_and_failed_branch_does_not_run(self):
        barrier = Event()
        calls = []

        def execute(task, attempt, pause):
            calls.append(task.id)
            if task.id == "a":
                if not barrier.wait(timeout=5):
                    raise AssertionError("test did not release first job")
                raise OSError("link died")
            return TaskResult()

        bus = (ResourceClaim("bus", Mode.EXCLUSIVE),)
        value = graph(Task("a", "operation", claims=bus), Task("b", "other", claims=bus),
                      Task("z", "dependent", dependencies=(TaskDependency("a"),)))
        with Scheduler(self.store, execute, workers=2).open() as scheduler:
            run = self.run_graph(scheduler, value)
            scheduler.step()
            self.assertEqual(self.store.task_states(run)["b"], TaskState.WAITING_RESOURCE)
            waits = [event for event in self.store.events(run) if event.kind == "resource_wait"]
            self.assertEqual(waits[0].payload["blockers"][0]["resource_id"], "bus")
            barrier.set()
            for _ in range(4):
                self.advance(scheduler)
            self.assertEqual(self.store.task_states(run), dict(a="failed", b="succeeded", z="skipped"))
            self.assertEqual(calls, ["a", "b"])

    def test_pause_cancel_and_resume_use_distinct_control(self):
        running, gate = Event(), Event()
        calls = []

        def execute(task, attempt, pause):
            calls.append(attempt.id)
            if len(calls) == 1:
                running.set()
                if not gate.wait(5):
                    raise AssertionError("missing test gate")
                if pause():
                    raise TaskPaused()
            return TaskResult()

        value = graph(Task("a", "first"), Task("z", "dependent", dependencies=(TaskDependency("a"),)))
        with Scheduler(self.store, execute, workers=1).open() as scheduler:
            run = self.run_graph(scheduler, value)
            scheduler.step()
            self.assertTrue(running.wait(3))
            scheduler.pause_run(run)
            scheduler.cancel_task(run, "z")
            with self.assertRaisesRegex(StationStoreError, "without attempts"):
                scheduler.cancel_task(run, "a")
            gate.set()
            self.advance(scheduler)
            self.assertEqual(self.store.run(run).state, RunState.PAUSED)
            self.assertEqual(self.store.task_states(run)["a"], TaskState.PAUSED)
            scheduler.resume_task(run, "a")
            scheduler.start(run)
            scheduler.step()
            self.advance(scheduler)
            self.assertEqual(self.store.task_states(run), dict(a="succeeded", z="cancelled"))
            self.assertEqual(len(set(calls)), 2)

    def test_retry_timers_survive_open_and_use_bounded_attempts(self):
        value = graph(Task("a", "retry"))
        with Scheduler(self.store, lambda *_: RetryLater(5), retry_limit=2).open() as scheduler:
            run = self.run_graph(scheduler, value)
            scheduler.step()
            self.advance(scheduler)
            self.assertEqual(self.store.task_states(run)["a"], TaskState.WAITING_DEVICE)
        with Scheduler(self.store, lambda *_: RetryLater(5), retry_limit=2).open() as restored:
            restored.attach(run)
            restored.step()
            self.assertEqual(self.store.task_states(run)["a"], TaskState.WAITING_DEVICE)
            self.clock += 5
            restored.step()
            self.advance(restored)
            self.assertEqual(self.store.task_states(run)["a"], TaskState.BLOCKED)
            self.assertEqual(self.store.run(run).state, RunState.BLOCKED)

    def test_fake_pool_handles_device_counts_and_holds_dependencies(self):
        class InlinePool:
            def __init__(self, max_workers):
                self.limit = max_workers

            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

            def shutdown(self, wait):
                pass

            def submit(self, fn, *args):
                result = Future()
                try:
                    result.set_result(fn(*args))
                except Exception as exc:
                    result.set_exception(exc)
                return result

        for count in (4, 8, 16, 32):
            with self.subTest(devices=count):
                specs = tuple(Task(f"read-{index}", "observe") for index in range(count))
                calls = []

                def execute(task, _attempt, _pause):
                    calls.append(task.id)
                    return TaskResult()

                finish = Task("complete", "complete", dependencies=tuple(TaskDependency(task.id) for task in specs))
                with Scheduler(self.store, execute, make_pool=InlinePool).open() as scheduler:
                    run = self.run_graph(scheduler, graph(*specs, finish), key=f"size-{count}")
                    for _ in range(count + 2):
                        scheduler.step()
                        self.assertLessEqual(len(scheduler.active), 4)
                        if self.store.run(run).state == RunState.COMPLETED:
                            break
                    self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
                    self.assertEqual(calls[-1], "complete")
                    self.assertEqual(len(calls), count + 1)

    def test_retry_recovers_original_transaction_after_observation(self):
        value = replace(plan(), tasks=(plan().tasks[0],))
        run = self.store.submit(value, approval(value), "prior-run").id
        self.store.set_run_state(run, RunState.RUNNING, reason="older coordinator")
        self.store.set_task_state(run, "prepare", TaskState.READY, reason="older coordinator")
        old = self.store.start_attempt(run, "prepare", 1)
        self.store.record_intent(old, 123, {"phase": "idle"})
        # Simulate an earlier generation whose host exited during the attempt.
        from uff_host.resources.arbiter import ResourceArbiter
        with ResourceArbiter(self.store).coordinate():
            pass

        def execute(task, attempt, pause):
            self.assertEqual(self.store.device_job(run, task.job_id).transaction, 123)
            return TaskResult()

        with Scheduler(self.store, execute).open() as scheduler:
            scheduler.attach(run)
            self.assertEqual(self.store.task_states(run)["prepare"], TaskState.RECOVERING)
            with self.assertRaisesRegex(StationStoreError, "evidence"):
                scheduler.resume_task(run, "prepare")
            scheduler.resume_task(run, "prepare", evidence="observed checkpoint matches")
            scheduler.step()
            self.advance(scheduler)
            self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
