"""Compile and execute signed Protected Fleet plans on the Native coordinator."""

from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from uff_release import Deployment, verify

from ..api import check_result, preflight
from .executor import NativeDeviceExecutor, STAGES, _digest
from .interlock import NativeInterlock
from .models import DeploymentPlan, Evidence, Mode, Resource, ResourceClaim, RunState, Task, TaskDependency, JobSpec
from .scheduler import RetryLater, Scheduler, TaskBlocked, TaskPaused, TaskResult

SUPERSEDE = "supersede-held-release"
FLEET_RESOURCE = Resource("protected-fleet", Mode.EXCLUSIVE)


def _mark(row, phase):
    return {"phase": phase, "run": row["run"], "manifest": row["manifest"]}


class ProtectedFleetExecutor:
    """Apply signed cohort barriers over one device engine and independent interlock."""

    def __init__(self, devices, interlock):
        if not isinstance(devices, NativeDeviceExecutor) and isinstance(interlock, NativeInterlock):
            raise TaskBlocked("file-backed hold is restricted to Native")
        self.devices, self.interlock = devices, interlock
        self.workspace, self.project_id, self.revision = devices.workspace, devices.project_id, devices.revision

    def _station(self):
        station, config, topology = self.devices._station()
        return station, _digest({"configuration": config, "interlock": self.interlock.binding}), topology

    def _bundle(self, release, station):
        with self.workspace.snapshot(release, "ufr") as path:
            return verify(path, Deployment.load(station.policy))

    @staticmethod
    def _admissible(observed):
        caps = observed["capabilities"]
        if caps["strategy"] == "DIRECT" or not caps["preserves_active_during_download"]:
            raise TaskBlocked("device cannot safely prepare a Protected Fleet release")

    def plan(self, release, *, replace_held=False):
        station, config, topology = self._station()
        bundle = self._bundle(release, station)
        devices = []
        for target in bundle.order:
            with station.session(target) as client:
                observed = self.devices.observe(client, station.endpoints[target])
                self._admissible(observed)
                preflight(observed, bundle.fields[target], len(bundle.images[target]))
            devices.append(self.devices._device_ref(station, target, observed))
        plan = self._compile(station, config, topology, release, bundle, tuple(devices), replace_held)
        self.devices.authorize(plan, "protected_fleet")
        return plan

    def _compile(self, station, config, topology, release, bundle, devices, replace_held):
        order = tuple(bundle.order)
        device_ids = {d.role: d.device_id for d in devices}
        if set(device_ids) != set(order) or len(device_ids) != len(devices):
            raise TaskBlocked("signed targets differ from the bound fleet")
        jobs, tasks, resources = [], [], [FLEET_RESOURCE]
        cohort = (ResourceClaim(FLEET_RESOURCE.id, Mode.EXCLUSIVE),)
        tasks.append(Task("hold", "hold", claims=cohort))
        all_admitted = tuple(TaskDependency(f"{name}/admit") for name in order)
        all_ready = tuple(TaskDependency(f"{name}/prepare", Evidence.READY) for name in order)
        previous = None
        for target in order:
            channels = self.devices.channels(station.endpoints[target])
            claims = tuple(ResourceClaim(item.id, item.mode) for item in channels)
            resources.extend(channels)
            jobs.append(JobSpec(target, device_ids[target], sha256(bundle.images[target]).hexdigest(),
                                bundle.fields[target]["manifest_digest"]))
            activate_after = all_ready if previous is None else (
                TaskDependency(f"{previous}/confirm", Evidence.CONFIRMED),)
            for stage, dependencies in zip(STAGES, (
                (TaskDependency("hold"),), all_admitted, activate_after,
                (TaskDependency(f"{target}/activate"),), (TaskDependency(f"{target}/reset"),),
            )):
                tasks.append(Task(f"{target}/{stage}", stage, target, dependencies, claims))
            previous = target
        tasks.append(Task("release", "release", dependencies=tuple(
            TaskDependency(f"{name}/confirm", Evidence.CONFIRMED) for name in order), claims=cohort))
        return DeploymentPlan(
            self.project_id, station.instance, self.revision, config, topology, "protected-fleet-1",
            "protected_fleet", devices, tuple(dict.fromkeys(resources)), tuple(jobs), tuple(tasks),
            permissions=(SUPERSEDE,) if replace_held else (), release_digest=release,
            release_sequence=bundle.manifest["sequence"], release_order=order,
        )

    def scheduler(self, store, **options):
        scheduler = Scheduler(store, lambda task, attempt, pause: self._execute_fleet(
            scheduler, task, attempt, pause), write_scope=lambda: self.devices._coordinator_scope(store, independent=False),
            failure_held=lambda run_id: self.release_state(store, run_id) in {"HOLD_PENDING", "HELD", "UNLOCKING"},
            **options)
        return scheduler

    @staticmethod
    def release_state(store, run_id):
        with store._connection() as db:
            row = db.execute("SELECT phase FROM fleet_releases WHERE run=?", (run_id,)).fetchone()
            return row["phase"] if row else None

    def _execute_fleet(self, scheduler, task, attempt, pause):
        try:
            return self._execute_stage(scheduler, task, attempt, pause)
        except (TimeoutError, ConnectionError, EOFError):
            return RetryLater(1)

    def _execute_stage(self, scheduler, task, attempt, pause):
        plan = scheduler.store.plan(attempt.run_id)
        station, config, topology = self._station()
        if plan.release_digest is None:
            raise TaskBlocked("Protected Fleet requires a signed release")
        bundle = self._bundle(plan.release_digest, station)
        expected = self._compile(station, config, topology, plan.release_digest, bundle, plan.devices,
                                 SUPERSEDE in plan.permissions)
        if expected.digest != plan.digest:
            raise TaskBlocked("release, configuration or signed execution graph changed")
        self.devices.authorize(plan, task.operation)
        journal = _FleetJournal(scheduler, attempt, plan, bundle, self.interlock, self.devices.channels)
        if pause():
            raise TaskPaused()
        if task.operation == "hold":
            return self._hold(station, bundle, journal)
        if task.operation == "release":
            return self._release(station, bundle, journal)
        with TemporaryDirectory(dir=self.workspace.meta) as directory:
            path = Path(directory) / "member.ufi"
            path.write_bytes(bundle.images[task.job_id])
            return self.devices._run_device(scheduler, station, plan, task, attempt, pause, path,
                                    bundle.fields[task.job_id], guard=journal.require_held)

    def _hold(self, station, bundle, journal):
        previous = journal.previous()
        observations = {}
        if previous is not None and previous["phase"] == "HELD":
            old_plan = journal.store.plan(previous["run"])
            if (SUPERSEDE not in journal.plan.permissions or not set(old_plan.release_order) <= set(bundle.order)
                    or old_plan.configuration_digest != journal.plan.configuration_digest):
                raise TaskBlocked("held release requires an authorized, compatible superset")
            for target in old_plan.release_order:
                with station.session(target) as client:
                    live = self.devices.observe(client, station.endpoints[target])
                    self._admissible(live)
                    preflight(live, bundle.fields[target], len(bundle.images[target]))
                    device = self.devices._device_ref(station, target, live)
                    if device not in old_plan.devices or live["status"]["phase"] not in {"IDLE", "RECOVERY"}:
                        raise TaskBlocked("held release member requires reconciliation before supersession")
                    observations[target] = live["status"]
        row = journal.begin_hold(previous, observations)
        desired = _mark(row, "held")
        observed = self.interlock.observe()
        if observed != desired:
            if row["phase"] != "HOLD_PENDING":
                raise TaskBlocked("Native interlock evidence was lost")
            prior = None if previous is None else _mark(previous, "held" if previous["phase"] == "HELD" else "released")
            self.interlock.hold(desired, prior)
        journal.record_hold(observations, station)
        return TaskResult()

    def _release(self, station, bundle, journal):
        journal.check_release()
        records = {}
        for target in bundle.order:
            member = journal.store.device_job(journal.plan_run, target)
            device = next(d for d in journal.plan.devices if d.role == target)
            with station.session(target) as client:
                observed = self.devices.observe(client, station.endpoints[target])
                if self.devices._device_ref(station, target, observed) != device:
                    raise TaskBlocked("final cohort identity changed")
                if member.transaction is None or check_result(client, member.transaction, bundle.fields[target]) != "success":
                    raise TaskBlocked("final cohort readback failed")
                records[target] = {"transaction": member.transaction, "manifest": member.manifest_digest,
                                   "image": bundle.fields[target]}
        self.devices.authorize(journal.plan, "release")
        row = journal.begin_release(records)
        desired, held = _mark(row, "released"), _mark(row, "held")
        if self.interlock.observe() != desired:
            self.devices.verify_release(journal.plan, station)
            self.interlock.release(desired, held)
        journal.record_release(station)
        return TaskResult()


class NativeFleetExecutor(ProtectedFleetExecutor):
    """Compatible constructor for previously qualified file-backed stations."""

    def __init__(self, project_id, workspace, station_path, native, *, revision, interlock):
        super().__init__(NativeDeviceExecutor(project_id, workspace, station_path, native,
                                              revision=revision), interlock)


class _FleetJournal:
    def __init__(self, scheduler, attempt, plan, bundle, interlock, channels):
        self.channels = channels
        self.scheduler, self.store = scheduler, scheduler.store
        self.attempt, self.plan, self.interlock = attempt, plan, interlock
        self.plan_run = attempt.run_id
        self.fleet = bundle.manifest["fleet"]
        self.manifest = bundle.digest
        self.sequence = plan.release_sequence.to_bytes(8, "big")

    def _event(self, db, kind, payload):
        self.store._append(db, self.plan_run, kind, payload, self.attempt.task_id, self.attempt.id)

    def _write(self, action):
        def apply(db, lease):
            self.scheduler.arbiter._require_claim(db, lease, FLEET_RESOURCE.id, Mode.EXCLUSIVE)
            run = self.store._row(db, "SELECT state, approval FROM runs WHERE id=?", (self.plan_run,), "run")
            if run["state"] != RunState.RUNNING:
                raise TaskPaused()
            if json.loads(run["approval"])["expires_at"] <= self.store.now():
                raise TaskBlocked("deployment approval expired")
            return action(db)
        return self.scheduler.journal(self.attempt, apply)

    @staticmethod
    def _latest(db):
        return db.execute("SELECT * FROM fleet_releases ORDER BY sequence DESC LIMIT 1").fetchone()

    def _current(self, db):
        latest = self._latest(db)
        if latest is None or latest["run"] != self.plan_run:
            raise TaskBlocked("run does not own the current Protected Fleet release")
        return latest

    def previous(self):
        def read(db):
            latest = self._latest(db)
            if latest and latest["run"] == self.plan_run:
                if latest["predecessor"] is None:
                    return None
                return db.execute("SELECT * FROM fleet_releases WHERE run=?", (latest["predecessor"],)).fetchone()
            return latest
        return self._write(read)

    def begin_hold(self, prior, observations):
        def begin(db):
            latest = self._latest(db)
            if latest and latest["run"] == self.plan_run:
                return latest
            baseline = db.execute("SELECT baseline FROM fleet_authority").fetchone()[0]
            if self.sequence <= (latest["sequence"] if latest else baseline):
                raise TaskBlocked("signed release replay or sequence reuse")
            if latest and (latest["fleet"] != self.fleet or latest["phase"] not in {"COMPLETE", "HELD"}):
                raise TaskBlocked("another release is being reconciled")
            if latest and latest["phase"] == "HELD":
                old = self.store._row(db, "SELECT state FROM runs WHERE id=?", (latest["run"],), "prior run")
                active = db.execute("SELECT 1 FROM attempts WHERE run=? AND outcome IS NULL",
                                    (latest["run"],)).fetchone()
                if (not observations or prior is None or latest["run"] != prior["run"] or active
                        or old["state"] not in {RunState.BLOCKED, RunState.FAILED_HELD}):
                    raise TaskBlocked("prior release must be quiescent before supersession")
            predecessor = latest["run"] if latest else None
            db.execute("INSERT INTO fleet_releases VALUES (?,?,?,?,?,'HOLD_PENDING',?)",
                       (self.plan_run, self.sequence, self.manifest, self.plan.release_digest,
                        self.fleet, predecessor))
            self._event(db, "fleet_hold_intent", {"manifest": self.manifest, "predecessor": predecessor,
                                                  "observations": observations})
            return self._current(db)
        return self._write(begin)

    def record_hold(self, observations, station):
        def commit(db):
            row = self._current(db)
            if self.interlock.observe() != _mark(row, "held"):
                raise TaskBlocked("Native hold cannot be verified")
            if row["phase"] == "HELD":
                return
            if row["phase"] != "HOLD_PENDING":
                raise TaskBlocked("unexpected hold phase")
            if observations and row["predecessor"]:
                self._clear_owners(db, row["predecessor"], station)
                db.execute("UPDATE fleet_releases SET phase='SUPERSEDED' WHERE run=?", (row["predecessor"],))
                self.store._append(db, row["predecessor"], "fleet_superseded",
                                   {"by_run": self.plan_run, "manifest": self.manifest})
            db.execute("UPDATE fleet_releases SET phase='HELD' WHERE run=?", (self.plan_run,))
            self._event(db, "fleet_held", {"manifest": self.manifest})
        self._write(commit)

    def require_held(self, db):
        row = self._current(db)
        if row["phase"] != "HELD" or self.interlock.observe() != _mark(row, "held"):
            raise TaskBlocked("protected operation requires a verified Native safety hold")

    def check_release(self):
        def check(db):
            row = self._current(db)
            allowed = {"HELD": ("held",), "UNLOCKING": ("held", "released"), "COMPLETE": ("released",)}
            if self.interlock.observe() not in [_mark(row, phase) for phase in allowed.get(row["phase"], ())]:
                raise TaskBlocked("Native interlock release evidence is inconsistent")
        self._write(check)

    def begin_release(self, evidence):
        def begin(db):
            row = self._current(db)
            if row["phase"] == "HELD":
                self.require_held(db)
                db.execute("UPDATE fleet_releases SET phase='UNLOCKING' WHERE run=?", (self.plan_run,))
                self._event(db, "fleet_release_intent", {"members": evidence})
            elif row["phase"] not in {"UNLOCKING", "COMPLETE"}:
                raise TaskBlocked("release was not authorized")
            return row
        return self._write(begin)

    def record_release(self, station):
        def complete(db):
            row = self._current(db)
            if self.interlock.observe() != _mark(row, "released"):
                raise TaskBlocked("interlock release cannot be verified")
            if row["phase"] == "COMPLETE":
                return
            if row["phase"] != "UNLOCKING":
                raise TaskBlocked("no committed release intent")
            self._clear_owners(db, self.plan_run, station)
            db.execute("UPDATE fleet_releases SET phase='COMPLETE' WHERE run=?", (self.plan_run,))
            self._event(db, "fleet_released", {"manifest": self.manifest})
        self._write(complete)

    def _clear_owners(self, db, run_id, station):
        for job in db.execute("SELECT * FROM device_jobs WHERE run=?", (run_id,)).fetchall():
            device = "device/" + job["device"]
            owner = "job/" + self.scheduler._request_id(run_id, job["id"])
            expected = db.execute("SELECT owner,transaction_id FROM device_owners WHERE device=?",
                                  (device,)).fetchone()
            if expected is None and job["transaction_id"] is None:
                continue
            if expected is None or tuple(expected) != (owner, job["transaction_id"]):
                raise TaskBlocked("fleet device ownership changed")
            _, power = self.channels(station.endpoints[job["id"]])
            if not db.execute("DELETE FROM hazards WHERE resource=? AND owner=?", (power.id, owner)).rowcount:
                raise TaskBlocked("fleet power reservation changed")
            db.execute("DELETE FROM device_owners WHERE device=?", (device,))
