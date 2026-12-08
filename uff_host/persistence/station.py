"""Persist deployment intent and state without opening device connections."""

from contextlib import closing, contextmanager
from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
from time import time
from uuid import uuid4

from filelock import FileLock

from ..deployment.models import (
    Approval, Attempt, DeploymentEvent, DeploymentPlan, DeviceJob, Evidence, RunState, TaskState,
    DeploymentRun, encode, identifier, integer,
)
from .journal import JournalQuery, read_entries
from .migrations import StationStoreError, migrate

RUN_TRANSITIONS = {
    RunState.CREATED: {RunState.RUNNING, RunState.CANCELLED},
    RunState.RUNNING: {RunState.PAUSING, RunState.PAUSED, RunState.BLOCKED, RunState.FAILED, RunState.FAILED_HELD,
                       RunState.COMPLETED},
    RunState.PAUSING: {RunState.PAUSED, RunState.BLOCKED},
    RunState.PAUSED: {RunState.RUNNING, RunState.BLOCKED, RunState.FAILED_HELD},
    RunState.BLOCKED: {RunState.RUNNING, RunState.FAILED, RunState.FAILED_HELD},
    RunState.FAILED_HELD: {RunState.BLOCKED},
}
TASK_TRANSITIONS = {
    TaskState.PENDING: {TaskState.READY, TaskState.PAUSED, TaskState.SKIPPED, TaskState.CANCELLED},
    TaskState.READY: {TaskState.RUNNING, TaskState.WAITING_RESOURCE, TaskState.BLOCKED_SAFETY,
                      TaskState.PAUSED, TaskState.CANCELLED, TaskState.SKIPPED},
    TaskState.WAITING_RESOURCE: {TaskState.READY, TaskState.PAUSED, TaskState.CANCELLED,
                                 TaskState.BLOCKED_SAFETY, TaskState.SKIPPED, TaskState.BLOCKED},
    TaskState.RUNNING: {TaskState.SUCCEEDED, TaskState.FAILED, TaskState.WAITING_DEVICE,
                        TaskState.PAUSED, TaskState.RECOVERING, TaskState.BLOCKED,
                        TaskState.BLOCKED_SAFETY},
    TaskState.WAITING_DEVICE: {TaskState.READY, TaskState.PAUSED, TaskState.BLOCKED},
    TaskState.PAUSED: {TaskState.PENDING, TaskState.READY, TaskState.WAITING_DEVICE,
                       TaskState.CANCELLED, TaskState.BLOCKED},
    TaskState.RECOVERING: {TaskState.READY, TaskState.BLOCKED, TaskState.BLOCKED_SAFETY},
    TaskState.BLOCKED: {TaskState.READY, TaskState.FAILED},
    TaskState.BLOCKED_SAFETY: {TaskState.READY, TaskState.BLOCKED},
}


@dataclass(frozen=True, slots=True)
class RunSnapshot:
    state: RunState
    expires_at: int
    release_state: str | None
    task_states: dict[str, TaskState]
    cursor: int
    events: tuple[DeploymentEvent, ...]


class StationStore:
    def __init__(self, path, station_id, *, clock=time):
        self.station_id = identifier(station_id)
        self.path = Path(path).resolve()
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.clock = clock
        self._read_only = False
        with FileLock(str(self.path) + ".schema.lock", timeout=10, mode=0o600):
            if not self.path.exists():
                self.path.touch(mode=0o600, exist_ok=False)
            with self._connection(write=True) as db:
                migrate(db, station_id)
            with self._connection() as db:
                db.execute("PRAGMA journal_mode=WAL")

    @classmethod
    def open_readonly(cls, path, station_id):
        """Open an existing station journal without initialization, migration or scheduler locks."""
        store = cls.__new__(cls)
        store.station_id = identifier(station_id)
        store.path = Path(path).resolve()
        store.clock = time
        store._read_only = True
        with store._connection() as db:
            if not db.execute("SELECT 1 FROM station WHERE id=?", (store.station_id,)).fetchone():
                raise StationStoreError("journal belongs to another station")
        return store

    @contextmanager
    def _connection(self, *, write=False):
        if self._read_only and write:
            raise StationStoreError("read-only station journal")
        path = self.path.as_uri() + "?mode=ro" if self._read_only else self.path
        with closing(sqlite3.connect(path, uri=self._read_only, timeout=10)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            if not self._read_only:
                db.execute("PRAGMA synchronous=FULL")
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db

    def now(self):
        return integer(int(self.clock()))

    @staticmethod
    def _row(db, sql, bindings, what):
        row = db.execute(sql, bindings).fetchone()
        if row is None:
            raise StationStoreError(f"unknown {what}")
        return row

    @staticmethod
    def _run(row):
        return DeploymentRun(row["id"], row["plan_digest"], RunState(row["state"]), row["created_at"])

    def _append(self, db, run_id, kind, payload, task=None, attempt=None, job=None):
        db.execute(
            """INSERT INTO events (run,seq,kind,task,job,attempt,payload,recorded_ms)
                SELECT ?, COALESCE(MAX(seq), 0) + 1, ?, ?, ?, ?, ?, ? FROM events WHERE run=?""",
            (run_id, kind, task, job, attempt, encode(payload), int(self.clock() * 1000), run_id),
        )

    def submit(self, plan: DeploymentPlan, approval: Approval, request_key: str) -> DeploymentRun:
        identifier(request_key)
        if plan.station_id != self.station_id:
            raise StationStoreError("plan belongs to another station")
        with self._connection(write=True) as db:
            existing = db.execute("SELECT * FROM runs WHERE project=? AND request_key=?",
                                  (plan.project_id, request_key)).fetchone()
            if existing is not None:
                if (existing["plan_digest"], existing["initial_approval"]) != (plan.digest, approval.canonical_bytes()):
                    raise StationStoreError("submission key already used with different input")
                return self._run(existing)
            now = self.now()
            approval.validate(plan, now)
            frozen = plan.canonical_bytes()
            run_id = uuid4().hex
            db.execute("INSERT OR IGNORE INTO plans VALUES (?,?)", (plan.digest, frozen))
            db.execute("""INSERT INTO runs (id,project,request_key,plan_digest,approval,state,created_at,initial_approval)
                         VALUES (?,?,?,?,?,?,?,?)""",
                       (run_id, plan.project_id, request_key, plan.digest,
                        approval.canonical_bytes(), RunState.CREATED, now, approval.canonical_bytes()))
            db.executemany("INSERT INTO device_jobs VALUES (?,?,?,?,?,NULL,NULL)",
                           ((run_id, job.id, job.device_id, job.artifact_digest, job.manifest_digest)
                            for job in plan.jobs))
            db.executemany("INSERT INTO tasks VALUES (?,?,?,?,NULL)",
                           ((run_id, task.id, task.job_id, TaskState.PENDING) for task in plan.tasks))
            db.executemany("INSERT INTO dependencies VALUES (?,?,?,?)",
                           ((run_id, task.id, dep.task_id, dep.evidence)
                            for task in plan.tasks for dep in task.dependencies))
            self._append(db, run_id, "run_created", {"plan_digest": plan.digest})
            return DeploymentRun(run_id, plan.digest, RunState.CREATED, now)

    def run(self, run_id):
        with self._connection() as db:
            return self._run(self._row(db, "SELECT * FROM runs WHERE id=?", (run_id,), "run"))

    def runs(self, project_id):
        identifier(project_id)
        with self._connection() as db:
            return tuple(self._run(row) for row in db.execute(
                "SELECT * FROM runs WHERE project=? ORDER BY created_at DESC, rowid DESC", (project_id,)))

    def run_for_request(self, project_id, request_key):
        """Find a submitted run by its scoped idempotency key."""
        with self._connection() as db:
            row = db.execute("SELECT * FROM runs WHERE project=? AND request_key=?",
                             (identifier(project_id), identifier(request_key))).fetchone()
            return self._run(row) if row else None

    def request_key(self, project_id, run_id):
        with self._connection() as db:
            return self._row(db, "SELECT request_key FROM runs WHERE project=? AND id=?",
                             (identifier(project_id), identifier(run_id)), "run")["request_key"]

    def journal(self, project_id, query=JournalQuery()):
        """Return a newest-first page. Cursors are scoped to this station database."""
        with self._connection() as db:
            return read_entries(db, query, identifier(project_id))

    def snapshot(self, project_id, run_id, *, after=0):
        """Read a mutually consistent run, task, safety and journal view."""
        integer(after)
        with self._connection() as db:
            db.execute("BEGIN")
            run = self._row(db, "SELECT state,approval FROM runs WHERE project=? AND id=?",
                            (identifier(project_id), identifier(run_id)), "run")
            cursor, = db.execute("SELECT COALESCE(MAX(seq),0) FROM events WHERE run=?", (run_id,)).fetchone()
            events = self._events(db, run_id, after)
            tasks = {row["id"]: TaskState(row["state"]) for row in db.execute(
                "SELECT id,state FROM tasks WHERE run=?", (run_id,)
            )}
            release = db.execute("SELECT phase FROM fleet_releases WHERE run=?", (run_id,)).fetchone()
            return RunSnapshot(RunState(run["state"]), json.loads(run["approval"])["expires_at"],
                               release["phase"] if release else None, tasks, cursor, events)

    def approval(self, run_id):
        with self._connection() as db:
            row = self._row(db, "SELECT approval FROM runs WHERE id=?", (run_id,), "run")
            fields = json.loads(row["approval"])
            fields["permissions"] = tuple(fields["permissions"])
            return Approval(**fields)

    def renew_approval(self, run_id, approval):
        plan = self.plan(run_id)
        with self._connection(write=True) as db:
            row = self._row(db, "SELECT * FROM runs WHERE id=?", (run_id,), "run")
            if row["state"] not in {RunState.RUNNING, RunState.PAUSED, RunState.BLOCKED}:
                raise StationStoreError("approval can only be renewed on an active deployment")
            if db.execute("SELECT 1 FROM attempts WHERE run=? AND outcome IS NULL", (run_id,)).fetchone():
                raise StationStoreError("pause active attempts before renewing approval")
            approval.validate(plan, self.now())
            db.execute("UPDATE runs SET approval=? WHERE id=?", (approval.canonical_bytes(), run_id))
            self._append(db, run_id, "approval_renewed",
                         {"operator": approval.operator_id, "expires_at": approval.expires_at})

    def plan(self, run_id):
        with self._connection() as db:
            row = self._row(db, """SELECT canonical, digest FROM plans JOIN runs ON digest=plan_digest
                                  WHERE runs.id=?""", (run_id,), "run")
            plan = DeploymentPlan.from_bytes(row["canonical"])
            if plan.digest != row["digest"] or plan.canonical_bytes() != row["canonical"]:
                raise StationStoreError("stored plan does not match its digest")
            return plan

    def task_states(self, run_id):
        with self._connection() as db:
            self._row(db, "SELECT id FROM runs WHERE id=?", (run_id,), "run")
            return {row["id"]: TaskState(row["state"])
                    for row in db.execute("SELECT id, state FROM tasks WHERE run=?", (run_id,))}

    def events(self, run_id, after=0):
        integer(after)
        with self._connection() as db:
            return self._events(db, run_id, after)

    @staticmethod
    def _events(db, run_id, after):
        return tuple(DeploymentEvent(row["run"], row["seq"], row["kind"], row["task"], row["job"],
                                     row["attempt"], row["payload"], row["recorded_ms"])
                     for row in db.execute("SELECT * FROM events WHERE run=? AND seq>? ORDER BY seq",
                                           (run_id, after)))

    def set_run_state(self, run_id, state, *, reason):
        state = RunState(state)
        with self._connection(write=True) as db:
            row = self._row(db, "SELECT * FROM runs WHERE id=?", (run_id,), "run")
            current = RunState(row["state"])
            if state not in RUN_TRANSITIONS.get(current, ()):
                raise StationStoreError(f"illegal run transition {current} -> {state}")
            if state == RunState.RUNNING and json.loads(row["approval"])["expires_at"] <= self.now():
                raise StationStoreError("deployment approval expired")
            if state == RunState.COMPLETED and db.execute(
                    "SELECT 1 FROM tasks WHERE run=? AND state!=?", (run_id, TaskState.SUCCEEDED)).fetchone():
                raise StationStoreError("all tasks must succeed before completing the run")
            if state not in {RunState.RUNNING, RunState.PAUSING} and db.execute(
                    "SELECT 1 FROM tasks WHERE run=? AND state=?", (run_id, TaskState.RUNNING)).fetchone():
                raise StationStoreError("a task still has an active attempt")
            db.execute("UPDATE runs SET state=? WHERE id=?", (state, run_id))
            self._append(db, run_id, "run_state", {"from": current, "to": state, "reason": reason})

    def _task(self, db, run_id, task_id):
        return self._row(db, "SELECT * FROM tasks WHERE run=? AND id=?", (run_id, task_id), "task")

    def _dependencies_ready(self, db, run_id, task_id):
        deps = db.execute("""SELECT state, tasks.evidence, dependencies.evidence AS required
                             FROM dependencies JOIN tasks ON tasks.run=dependencies.run
                             AND tasks.id=prerequisite WHERE dependencies.run=? AND dependencies.task=?""",
                          (run_id, task_id))
        return all(row["state"] == TaskState.SUCCEEDED and row["required"] in json.loads(row["evidence"])
                   for row in deps)

    def _move_task(self, db, row, state, reason, *, attempt_id=None, evidence=()):
        current = TaskState(row["state"])
        if state not in TASK_TRANSITIONS.get(current, ()):
            raise StationStoreError(f"illegal task transition {current} -> {state}")
        run_id, task_id = row["run"], row["id"]
        if state in {TaskState.READY, TaskState.RUNNING} and not self._dependencies_ready(db, run_id, task_id):
            raise StationStoreError("prerequisite evidence is missing")
        if state == TaskState.SUCCEEDED:
            evidence = sorted({Evidence.SUCCESS, *map(Evidence, evidence)})
        elif evidence:
            raise StationStoreError("only successful tasks can provide dependency evidence")
        db.execute("UPDATE tasks SET state=?, evidence=? WHERE run=? AND id=?",
                   (state, encode(evidence) if evidence else None, run_id, task_id))
        self._append(db, run_id, "task_state", {"from": current, "to": state, "reason": reason,
                                               "evidence": evidence}, task_id, attempt_id, row["job"])

    def set_task_state(self, run_id, task_id, state, *, reason):
        state = TaskState(state)
        with self._connection(write=True) as db:
            run = self._row(db, "SELECT state FROM runs WHERE id=?", (run_id,), "run")
            if not RUN_TRANSITIONS.get(RunState(run["state"])):
                raise StationStoreError("deployment is already terminal")
            row = self._task(db, run_id, task_id)
            if TaskState.RUNNING in {row["state"], state}:
                raise StationStoreError("use the attempt methods to enter or leave running")
            self._move_task(db, row, state, reason)

    def start_attempt(self, run_id, task_id, generation):
        integer(generation, 1)
        with self._connection(write=True) as db:
            return self._start_attempt(db, run_id, task_id, generation)

    def _start_attempt(self, db, run_id, task_id, generation):
        run = self._row(db, "SELECT * FROM runs WHERE id=?", (run_id,), "run")
        now = self.now()
        if run["state"] != RunState.RUNNING or json.loads(run["approval"])["expires_at"] <= now:
            raise StationStoreError("dispatch requires an approved running deployment")
        task = self._task(db, run_id, task_id)
        if task["state"] != TaskState.READY:
            raise StationStoreError("only ready tasks can start an attempt")
        attempt = Attempt(run_id, task_id, uuid4().hex, generation, now)
        db.execute("INSERT INTO attempts VALUES (?,?,?,?,?,NULL)",
                   (run_id, task_id, attempt.id, generation, now))
        self._move_task(db, task, TaskState.RUNNING, "dispatched", attempt_id=attempt.id)
        return attempt

    def finish_attempt(self, attempt, state, *, reason, evidence=()):
        state = TaskState(state)
        with self._connection(write=True) as db:
            self._finish(db, attempt, state, reason, evidence)

    def _finish(self, db, attempt, state, reason, evidence):
        key = (attempt.run_id, attempt.task_id, attempt.id, attempt.generation)
        result = db.execute(
            """UPDATE attempts SET outcome=? WHERE run=? AND task=? AND id=?
               AND generation=? AND outcome IS NULL""", (state, *key))
        if not result.rowcount:
            raise StationStoreError("attempt is no longer active")
        self._move_task(db, self._task(db, attempt.run_id, attempt.task_id), state, reason,
                        attempt_id=attempt.id, evidence=evidence)

    def recover_interrupted(self, generation):
        """Mark stale attempts after the caller has established sole coordinator ownership."""
        integer(generation, 1)
        with self._connection(write=True) as db:
            old = db.execute("SELECT * FROM attempts WHERE outcome IS NULL AND generation<?",
                             (generation,)).fetchall()
            for row in old:
                attempt = Attempt(row["run"], row["task"], row["id"], row["generation"], row["started_at"])
                self._finish(db, attempt, TaskState.RECOVERING, "coordinator interrupted", ())
            return len(old)

    def record_intent(self, attempt, transaction, before):
        """Bind a job once to the protocol's uint64 transaction and its original checkpoint."""
        with self._connection(write=True) as db:
            self._record_intent(db, attempt, transaction, before)

    def _record_intent(self, db, attempt, transaction, before):
        number = integer(transaction, 0, (1 << 64) - 1)
        tid = number.to_bytes(8, "big")
        if not isinstance(before, dict):
            raise StationStoreError("transaction intent needs a checkpoint object")
        checkpoint = encode(before)
        self._row(db, """SELECT id FROM attempts WHERE run=? AND task=? AND id=?
                         AND generation=? AND outcome IS NULL""",
                  (attempt.run_id, attempt.task_id, attempt.id, attempt.generation), "active attempt")
        task = self._task(db, attempt.run_id, attempt.task_id)
        job = self._row(db, "SELECT * FROM device_jobs WHERE run=? AND id=?",
                        (attempt.run_id, task["job"]), "device job")
        if job["transaction_id"] is not None:
            if (job["transaction_id"], job["before"]) != (tid, checkpoint):
                raise StationStoreError("device job already owns a different transaction intent")
            return
        db.execute("UPDATE device_jobs SET transaction_id=?, before=? WHERE run=? AND id=?",
                   (tid, checkpoint, attempt.run_id, task["job"]))
        self._append(db, attempt.run_id, "transaction_intent", {"transaction": number},
                     attempt.task_id, attempt.id, task["job"])

    def device_job(self, run_id, job_id):
        with self._connection() as db:
            row = self._row(db, "SELECT * FROM device_jobs WHERE run=? AND id=?", (run_id, job_id),
                            "device job")
            transaction = row["transaction_id"]
            return DeviceJob(run_id, job_id, row["device"], row["artifact"], row["manifest"],
                             int.from_bytes(transaction, "big") if transaction is not None else None, row["before"])
