"""Run validated deployment graphs with an injected executor.

Phase 3 exercises this interface with simulated operations. Hardware admission
and device evidence remain the responsibility of a later executor.
"""

from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
from queue import Empty, Queue
from threading import Event, get_ident

from .models import Evidence, Mode, Resource, ResourceClaim, RunState, TaskState, integer
from ..persistence.migrations import StationStoreError
from ..resources.arbiter import ResourceArbiter

END_TASK = {TaskState.SUCCEEDED, TaskState.FAILED, TaskState.SKIPPED, TaskState.CANCELLED}
BLOCKED_TASK = {TaskState.BLOCKED, TaskState.BLOCKED_SAFETY, TaskState.RECOVERING}
END_RUN = {RunState.COMPLETED, RunState.FAILED, RunState.CANCELLED, RunState.FAILED_HELD}


class TaskBlocked(Exception):
    """A task cannot safely proceed until it is reconciled."""


class TaskPaused(Exception):
    """The executor reached a safe pause checkpoint."""


@dataclass(frozen=True, slots=True)
class TaskResult:
    evidence: tuple[Evidence, ...] = ()


@dataclass(frozen=True, slots=True)
class RetryLater:
    delay_seconds: int


@dataclass(slots=True)
class ActiveTask:
    future: object
    attempt: object
    lease: object
    pause: Event


class Scheduler:
    """A single coordinator thread drives step(), while workers run operation callbacks."""

    def __init__(self, store, execute, *, workers=4, retry_limit=3, wait_seconds=120,
                 make_pool=ThreadPoolExecutor, write_scope=nullcontext, failure_held=None):
        self.store = store
        self.execute = execute
        self.workers = integer(workers, 1, 32)
        self.retry_limit = integer(retry_limit, 1, 20)
        self.wait_seconds = integer(wait_seconds, 1, 3600)
        self.arbiter = ResourceArbiter(store)
        self.make_pool = make_pool
        self.write_scope = write_scope
        self.failure_held = failure_held
        self.thread = None
        self.runs = {}
        self.active = {}
        self._journal_requests = Queue()

    @contextmanager
    def open(self):
        if self.thread is not None:
            raise StationStoreError("scheduler already open")
        with self.write_scope(), self.arbiter.coordinate(), self.make_pool(max_workers=self.workers) as pool:
            self.thread, self.pool = get_ident(), pool
            try:
                self.store.recover_interrupted(self.arbiter.generation)
                yield self
            finally:
                try:
                    for work in self.active.values():
                        work.pause.set()
                    while any(not work.future.done() for work in self.active.values()):
                        self._write_journal(timeout=0.05)
                    pool.shutdown(wait=True)
                    self._collect()
                finally:
                    self.thread = None
                    self.runs.clear()
                    self.active.clear()

    def journal(self, attempt, write):
        """Submit one durable action from the active device worker to the coordinator."""
        if self.thread is None or self.thread == get_ident():
            raise StationStoreError("journal requires an active worker")
        reply = Future()
        self._journal_requests.put((attempt, write, reply))
        return reply.result()

    def _write_journal(self, timeout=0):
        for _ in range(self.workers):
            try:
                attempt, write, reply = self._journal_requests.get(timeout=timeout)
            except Empty:
                return
            timeout = 0
            try:
                work = self.active.get((attempt.run_id, attempt.task_id))
                if work is None or work.attempt != attempt or work.lease is None:
                    raise StationStoreError("journal request has no active device lease")
                with self.store._connection(write=True) as db:
                    self.arbiter._verify_generation(db)
                    value = write(db, work.lease)
            except Exception as exc:
                reply.set_exception(exc)
            else:
                reply.set_result(value)

    def _own_thread(self):
        if self.thread != get_ident():
            raise StationStoreError("commands must run on the coordinator thread")

    def _attach(self, run_id):
        plan = self.store.plan(run_id)
        self.arbiter.register(*plan.resources,
                              *(Resource("device/" + job.device_id, Mode.EXCLUSIVE) for job in plan.jobs))
        self.runs[run_id] = plan
        return plan

    def attach(self, run_id):
        """Reopen a durable run; recovered attempts wait for explicit reconciliation."""
        self._own_thread()
        return self._attach(run_id)

    def submit(self, plan, approval, request_key):
        self._own_thread()
        # Register before recording a run, so an incompatible station topology is rejected.
        self.arbiter.register(*plan.resources,
                              *(Resource("device/" + job.device_id, Mode.EXCLUSIVE) for job in plan.jobs))
        run = self.store.submit(plan, approval, request_key)
        self.runs[run.id] = plan
        return run

    def start(self, run_id):
        self._own_thread()
        if run_id not in self.runs:
            raise StationStoreError("attach the run first")
        self.store.set_run_state(run_id, RunState.RUNNING, reason="operator start")

    def pause_run(self, run_id):
        self._own_thread()
        self.store.set_run_state(run_id, RunState.PAUSING, reason="operator pause")
        for task_id, state in self.store.task_states(run_id).items():
            if state == TaskState.WAITING_RESOURCE:
                self.arbiter.cancel_request(self._request_id(run_id, task_id), self._owner(run_id, task_id))
        for key, work in self.active.items():
            if key[0] == run_id:
                work.pause.set()

    def pause_task(self, run_id, task_id):
        self._own_thread()
        work = self.active.get((run_id, task_id))
        if work is not None:
            work.pause.set()
        else:
            if self.store.task_states(run_id)[task_id] == TaskState.WAITING_RESOURCE:
                self.arbiter.cancel_request(self._request_id(run_id, task_id), self._owner(run_id, task_id))
            self.store.set_task_state(run_id, task_id, TaskState.PAUSED, reason="operator pause")

    def resume_task(self, run_id, task_id, *, evidence=None):
        self._own_thread()
        with self.store._connection(write=True) as db:
            task = self.store._task(db, run_id, task_id)
            state = TaskState(task["state"])
            if state in {TaskState.RECOVERING, TaskState.BLOCKED} and not evidence:
                raise StationStoreError("interrupted or blocked task needs reconciliation evidence")
            if state not in {TaskState.PAUSED, TaskState.RECOVERING, TaskState.BLOCKED}:
                raise StationStoreError("task is not paused, blocked or recovering")
            waiting = db.execute("SELECT 1 FROM task_waits WHERE run=? AND task=?", (run_id, task_id)).fetchone()
            if waiting and state == TaskState.PAUSED:
                next_state = TaskState.WAITING_DEVICE
            else:
                next_state = TaskState.READY if self.store._dependencies_ready(db, run_id, task_id) else TaskState.PENDING
            self.store._move_task(db, task, next_state, evidence or "operator resume")

    def cancel_task(self, run_id, task_id):
        self._own_thread()
        with self.store._connection(write=True) as db:
            if db.execute("SELECT 1 FROM attempts WHERE run=? AND task=?", (run_id, task_id)).fetchone():
                raise StationStoreError("only tasks without attempts can be cancelled")
            task = self.store._task(db, run_id, task_id)
            self.store._move_task(db, task, TaskState.CANCELLED, "operator cancel")
            db.execute("DELETE FROM resource_requests WHERE id=?", (self._request_id(run_id, task_id),))

    def _owner(self, run_id, task_id):
        task = next(task for task in self.runs[run_id].tasks if task.id == task_id)
        return "job/" + self._request_id(run_id, task.job_id) if task.job_id else self._request_id(run_id, task_id)

    @staticmethod
    def _request_id(run_id, task_id):
        # Encoding a long client task ID into a fixed-length registry key avoids delimiter collisions.
        return sha256(f"{run_id}:{task_id}".encode()).hexdigest()

    def poll(self, timeout=0):
        """Advance the coordinator and optionally wait for a device journal request."""
        self._own_thread()
        self.step()
        if timeout:
            self._write_journal(timeout=timeout)

    def step(self):
        """Observe finished workers and dispatch up to the configured bounded capacity."""
        self._own_thread()
        self._write_journal()
        self._collect()
        for run_id, plan in tuple(self.runs.items()):
            state = self.store.run(run_id).state
            if state in END_RUN:
                continue
            if state == RunState.PAUSING:
                if not any(key[0] == run_id for key in self.active):
                    self.store.set_run_state(run_id, RunState.PAUSED, reason="workers at checkpoints")
                continue
            if state != RunState.RUNNING:
                continue
            if self.store.approval(run_id).expires_at <= self.store.now():
                if not any(key[0] == run_id for key in self.active):
                    self.store.set_run_state(run_id, RunState.BLOCKED, reason="deployment approval expired")
                continue
            self._advance(run_id, plan)
            self._settle(run_id)

    def _advance(self, run_id, plan):
        independent = plan.policy == "independent"
        states = self.store.task_states(run_id)
        failed = any(state in {TaskState.FAILED, TaskState.SKIPPED, TaskState.CANCELLED} for state in states.values())
        for task in sorted(plan.tasks, key=lambda item: item.id):
            state = states[task.id]
            if state in END_TASK | BLOCKED_TASK or state in {TaskState.RUNNING, TaskState.PAUSED}:
                continue
            if failed and not independent:
                if state == TaskState.WAITING_DEVICE:
                    self.store.set_task_state(run_id, task.id, TaskState.BLOCKED, reason="reconcile prior attempt")
                else:
                    self._skip(run_id, task.id, "deployment stopped after a failure")
                continue
            ready = self._ready(run_id, task.id)
            if ready and len(self.active) < self.workers:
                self._dispatch(run_id, task, plan)

    def _ready(self, run_id, task_id):
        with self.store._connection(write=True) as db:
            task = self.store._task(db, run_id, task_id)
            state = TaskState(task["state"])
            deps = db.execute("""SELECT state, tasks.evidence, dependencies.evidence AS required
                                 FROM dependencies JOIN tasks ON tasks.run=dependencies.run
                                 AND tasks.id=prerequisite WHERE dependencies.run=? AND dependencies.task=?""",
                              (run_id, task_id)).fetchall()
            impossible = any(dep["state"] in END_TASK and (dep["state"] != TaskState.SUCCEEDED
                             or dep["required"] not in json.loads(dep["evidence"])) for dep in deps)
            if impossible:
                self._skip_in(db, task, "required dependency did not produce evidence")
                return False
            if state == TaskState.PENDING and self.store._dependencies_ready(db, run_id, task_id):
                self.store._move_task(db, task, TaskState.READY, "dependencies satisfied")
                return True
            if state == TaskState.WAITING_DEVICE:
                row = self.store._row(db, "SELECT resume_at FROM task_waits WHERE run=? AND task=?",
                                      (run_id, task_id), "task wait")
                if self.store.now() >= row["resume_at"]:
                    self.store._move_task(db, task, TaskState.READY, "retry timer elapsed")
                    db.execute("DELETE FROM task_waits WHERE run=? AND task=?", (run_id, task_id))
                    return True
            return state in {TaskState.READY, TaskState.WAITING_RESOURCE}

    def _skip(self, run_id, task_id, reason):
        with self.store._connection(write=True) as db:
            self._skip_in(db, self.store._task(db, run_id, task_id), reason)

    def _skip_in(self, db, task, reason):
        self.store._move_task(db, task, TaskState.SKIPPED, reason)
        db.execute("DELETE FROM resource_requests WHERE id=?", (self._request_id(task["run"], task["id"]),))

    def _dispatch(self, run_id, task, plan):
        claims = {claim.resource_id: claim for claim in task.claims}
        if task.job_id is not None:
            job = next(row for row in plan.jobs if row.id == task.job_id)
            key = "device/" + job.device_id
            claims[key] = ResourceClaim(key, Mode.EXCLUSIVE)
        request = self._request_id(run_id, task.id)
        with self.store._connection(write=True) as db:
            row = self.store._task(db, run_id, task.id)
            lease = None
            if claims:
                retry = db.execute("SELECT 1 FROM attempts WHERE run=? AND task=? LIMIT 1",
                                   (run_id, task.id)).fetchone()
                grant = self.arbiter._try_acquire(db, request, self._owner(run_id, task.id),
                                                  claims.values(), int(retry is not None), self.wait_seconds)
                if grant.lease is None:
                    self._record_wait(db, row, grant)
                    return
                lease = grant.lease
            if row["state"] == TaskState.WAITING_RESOURCE:
                self.store._move_task(db, row, TaskState.READY, "resources acquired")
            attempt = self.store._start_attempt(db, run_id, task.id, self.arbiter.generation)
        pause = Event()
        try:
            future = self.pool.submit(self.execute, task, attempt, pause.is_set)
        except Exception as exc:
            self._finish(attempt, lease, TaskState.FAILED, type(exc).__name__)
        else:
            self.active[(run_id, task.id)] = ActiveTask(future, attempt, lease, pause)

    def _record_wait(self, db, task, grant):
        run_id, task_id = task["run"], task["id"]
        if task["state"] == TaskState.READY:
            self.store._move_task(db, task, TaskState.WAITING_RESOURCE, "resource conflict")
        if grant.expired:
            task = self.store._task(db, run_id, task_id)
            self.store._move_task(db, task, TaskState.BLOCKED, "resource wait expired")
            db.execute("DELETE FROM resource_requests WHERE id=?", (self._request_id(run_id, task_id),))
            return
        payload = {"blockers": [asdict(blocker) for blocker in grant.blockers]}
        latest = db.execute("""SELECT payload FROM events WHERE run=? AND task=? AND kind='resource_wait'
                               ORDER BY seq DESC LIMIT 1""", (run_id, task_id)).fetchone()
        if latest is None or json.loads(latest["payload"]) != payload:
            self.store._append(db, run_id, "resource_wait", payload, task_id, job=task["job"])

    def _collect(self):
        for key, active in tuple(self.active.items()):
            if not active.future.done():
                continue
            state, reason, delay, evidence = TaskState.SUCCEEDED, "evidence recorded", None, ()
            try:
                result = active.future.result()
                if isinstance(result, RetryLater):
                    delay = integer(result.delay_seconds, 1, 3600)
                    state, reason = TaskState.WAITING_DEVICE, "retry requested"
                elif isinstance(result, TaskResult):
                    evidence = tuple(map(Evidence, result.evidence))
                else:
                    raise ValueError("expected a task result")
            except TaskPaused:
                state, reason = TaskState.PAUSED, "safe checkpoint"
            except TaskBlocked as exc:
                state, reason = TaskState.BLOCKED, str(exc)
            except Exception as exc:
                state, reason = TaskState.FAILED, type(exc).__name__
            self._finish(active.attempt, active.lease, state, reason, evidence, delay)
            self.active.pop(key)

    def _finish(self, attempt, lease, state, reason, evidence=(), delay=None):
        with self.store._connection(write=True) as db:
            if delay is not None:
                count = db.execute("SELECT COUNT(*) FROM attempts WHERE run=? AND task=?",
                                   (attempt.run_id, attempt.task_id)).fetchone()[0]
                if count < self.retry_limit:
                    db.execute("INSERT INTO task_waits VALUES (?,?,?)",
                               (attempt.run_id, attempt.task_id, self.store.now() + delay))
                else:
                    state, reason = TaskState.BLOCKED, "retry limit reached"
            self.store._finish(db, attempt, state, reason, evidence)
            if lease is not None:
                self.arbiter._release(db, lease)

    def _settle(self, run_id):
        states = set(self.store.task_states(run_id).values())
        if states == {TaskState.SUCCEEDED}:
            self.store.set_run_state(run_id, RunState.COMPLETED, reason="all tasks succeeded")
        elif states <= END_TASK:
            held = self.failure_held is not None and self.failure_held(run_id)
            outcome = RunState.FAILED_HELD if held else RunState.FAILED
            self.store.set_run_state(run_id, outcome, reason="one or more tasks did not succeed")
        elif states & BLOCKED_TASK and not states & {TaskState.READY, TaskState.RUNNING, TaskState.WAITING_RESOURCE,
                                                     TaskState.WAITING_DEVICE}:
            self.store.set_run_state(run_id, RunState.BLOCKED, reason="no runnable tasks remain")
