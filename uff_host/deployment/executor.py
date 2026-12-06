"""Stage file-backed device deployments through the Host's existing UFF client."""

from contextlib import contextmanager
from hashlib import file_digest, sha256
import json
from pathlib import Path
from time import monotonic

from uff_release import Deployment
from uff_tools.api import authorize_image

from ..api import Rejected, Station, check_result, preflight, query
from ..update import TransferPaused
from .models import (
    DeploymentPlan, DeviceRef, Evidence, JobSpec, Mode, Resource, ResourceClaim,
    RunState, Task, TaskDependency, encode,
)
from .recovery import RecoveryAction, ResetObservation, reconcile, require_transaction
from .scheduler import RetryLater, Scheduler, TaskBlocked, TaskPaused, TaskResult

DIRECT = "direct-maintenance"
CHECKPOINT = ("transaction", "phase", "manifest_digest", "confirmed_manifest_digest", "last_result")
STAGES = ("admit", "prepare", "activate", "reset", "confirm")


def _file_digest(path):
    with Path(path).open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def _digest(value):
    return sha256(encode(value)).hexdigest()


def _resources(endpoint):
    address = sha256(endpoint.resource().encode("utf-8")).hexdigest()
    return Resource("native/" + address, Mode.EXCLUSIVE), Resource("power/" + address, Mode.SHARED)


class NativeDeviceExecutor:
    """A qualified execution path for file-backed devices and operator-owned inputs."""

    def __init__(self, project_id, workspace, station_path, native, *, revision):
        self.project_id = project_id
        self.workspace = workspace
        self.station_path = Path(station_path).resolve(strict=True)
        self.native = Path(native).resolve(strict=True)
        self.revision = revision

    def _station(self):
        station = Station(self.station_path, self.native)
        endpoints = list(station.endpoints.values())
        if not endpoints or any(ep.kind != "native" for ep in endpoints):
            raise TaskBlocked("staged execution requires a file-backed Native station")
        paths = [ep.resource() for ep in endpoints]
        if len(set(paths)) != len(paths):
            raise TaskBlocked("Native flash is bound to more than one target")
        for endpoint in endpoints:
            flash = Path(endpoint.address)
            if flash.exists() and (not flash.is_file() or flash.stat().st_nlink != 1):
                raise TaskBlocked("Native flash requires a dedicated regular file")
        topology = _digest({name: ep.resource() for name, ep in station.endpoints.items()})
        policy = Deployment.load(station.policy)
        def key_digests(ring):
            return {kid: sha256(policy.key(ring, int(kid))).hexdigest()
                    for kid, key in (ring or {}).items() if key["revoked"] is False}

        target_keys = {target: key_digests(info["keys"]) for target, info in policy.targets.items()}
        config = _digest({
            "station": _file_digest(self.station_path), "policy": _file_digest(station.policy),
            "native": _file_digest(self.native), "target_keys": target_keys,
            "release_keys": key_digests(policy.release_keys),
            "endpoints": {name: {"address": ep.address, "options": ep.options}
                          for name, ep in station.endpoints.items()},
            "target_policy": policy.targets,
            "endpoint_keys": {name: _file_digest(ep.options["public"])
                              for name, ep in station.endpoints.items()},
        })
        return station, config, topology

    def plan(self, images, *, direct=False):
        """Read live identities and compile an independent multi-target Native plan."""
        station, config, topology = self._station()
        devices, jobs, resources, tasks = [], [], [], []
        for target, artifact in sorted(images.items()):
            endpoint = station.endpoints[target]
            channels = _resources(endpoint)
            claims = tuple(ResourceClaim(resource.id, resource.mode) for resource in channels)
            with self.workspace.snapshot(artifact) as path, station.session(target) as client:
                fields = authorize_image(path, station.policy, target)
                observed = query(client)
                preflight(observed, fields, path.stat().st_size)
            strategy = observed["capabilities"]["strategy"]
            if strategy == "DIRECT" and not direct:
                raise TaskBlocked("Direct strategy requires explicit maintenance approval")
            devices.append(self._device_ref(station, target, observed))
            jobs.append(JobSpec(target, target, artifact, fields["manifest_digest"]))
            resources.extend(channels)
            prior = None
            for stage in STAGES:
                task_id = f"{target}/{stage}"
                deps = (TaskDependency(prior, Evidence.READY if stage == "activate" else Evidence.SUCCESS),) if prior else ()
                tasks.append(Task(task_id, stage, target, deps, claims))
                prior = task_id
        return DeploymentPlan(
            self.project_id, station.instance, self.revision, config, topology, "native-stages-1",
            "independent", tuple(devices), tuple(resources), tuple(jobs), tuple(tasks),
            permissions=(DIRECT,) if direct else (),
        )

    @staticmethod
    def _device_ref(station, target, snapshot):
        identity = snapshot["identity"]
        strategy = snapshot["capabilities"]["strategy"]
        return DeviceRef(station.instance, "native", target, target, identity["hardware_revision"],
                         _digest({"device": identity, "strategy": strategy}))

    @contextmanager
    def _write_scope(self, station_id):
        station, _, _ = self._station()
        if station.instance != station_id:
            raise TaskBlocked("Native station does not match the coordinator domain")
        with station.write_scope():
            yield

    def scheduler(self, store, **options):
        """Construct a coordinator out of the legacy write scope and staged workers."""
        scheduler = Scheduler(store, lambda task, attempt, pause: self._execute(
            scheduler, task, attempt, pause),
            write_scope=lambda: self._write_scope(store.station_id), **options)
        return scheduler

    def _execute(self, scheduler, task, attempt, pause):
        plan = scheduler.store.plan(attempt.run_id)
        station, config, topology = self._station()
        if (plan.project_id, plan.station_id, plan.station_revision, plan.configuration_digest,
            plan.topology_digest, plan.planner_version, plan.policy, plan.release_digest) != (
                self.project_id, station.instance, self.revision, config, topology,
                "native-stages-1", "independent", None):
            raise TaskBlocked("staged deployment binding changed")
        job = self._device_job(scheduler, task, attempt)
        device = next(device for device in plan.devices if device.device_id == job.device_id)
        with self.workspace.snapshot(job.artifact_digest) as path:
            fields = authorize_image(path, station.policy, device.role)
            return self._run_device(scheduler, station, plan, task, attempt, pause, path, fields)

    @staticmethod
    def _device_job(scheduler, task, attempt):
        if task.operation not in STAGES or task.job_id is None:
            raise TaskBlocked("unsupported device task")
        return scheduler.store.device_job(attempt.run_id, task.job_id)

    def _run_device(self, scheduler, station, plan, task, attempt, pause, path, fields, *, guard=None):
        job = self._device_job(scheduler, task, attempt)
        device = next(device for device in plan.devices if device.device_id == job.device_id)
        channels = _resources(station.endpoints[device.role])
        journal = _DeviceJournal(scheduler, attempt, job, channels, guard=guard)
        try:
            journal.check_lease()
            with station.session(device.role) as client:
                client.pause_requested = pause
                client.on_event = journal.progress
                observed = query(client)
                preflight(observed, fields, path.stat().st_size)
                strategy = observed["capabilities"]["strategy"]
                if (fields["manifest_digest"] != job.manifest_digest
                        or _digest({"device": observed["identity"], "strategy": strategy}) != device.identity_digest):
                    raise TaskBlocked("artifact or device identity changed")
                if guard is not None and (strategy == "DIRECT"
                                          or not observed["capabilities"]["preserves_active_during_download"]):
                    raise TaskBlocked("device cannot safely prepare a Protected Fleet release")
                if strategy == "DIRECT" and DIRECT not in plan.permissions:
                    raise TaskBlocked("Direct strategy lacks maintenance approval")
                if pause():
                    raise TaskPaused()
                live = observed["status"]
                journal.observe(task.operation, live)
                if task.operation == "admit":
                    return self._admit(journal, live, fields)
                return self._stage(task.operation, client, journal, job, path, fields, live)
        except TransferPaused as exc:
            raise TaskPaused() from exc
        except (ConnectionError, TimeoutError, EOFError):
            return RetryLater(1)
        except Rejected as exc:
            if str(exc) == "BUSY":
                return RetryLater(1)
            raise TaskBlocked(str(exc)) from exc

    @staticmethod
    def _admit(journal, live, fields):
        same_image = (live["phase"] == "IDLE" and live["last_result"] == "CONFIRMED"
                      and live["manifest_digest"] == fields["manifest_digest"])
        if journal.job.transaction is None and live["phase"] not in {"IDLE", "RECOVERY"}:
            raise TaskBlocked("unowned device transaction already active")
        before = {key: live[key] for key in CHECKPOINT}
        number = live["transaction"] if same_image else live["transaction"] + 1
        if journal.job.transaction is not None:
            number, before = journal.job.transaction, json.loads(journal.job.before)
        if number >= 1 << 64:
            raise TaskBlocked("device transaction counter exhausted")
        journal.bind(number, before)
        return TaskResult()

    @staticmethod
    def _stage(operation, client, journal, job, path, fields, live):
        if job.transaction is None:
            raise TaskBlocked("no durable device intent")
        before = json.loads(job.before)
        reset = ResetObservation.UNKNOWN if journal.has("reset_intent") else ResetObservation.NONE
        decision = reconcile(live, transaction=job.transaction, before=before,
                             manifest_digest=job.manifest_digest, size=path.stat().st_size, reset=reset)
        if decision.action in {RecoveryAction.BLOCK, RecoveryAction.FAILED}:
            raise TaskBlocked(decision.reason)
        if operation == "prepare":
            if decision.action in {RecoveryAction.BEGIN, RecoveryAction.CONTINUE_TRANSFER}:
                journal.intent("prepare")
                live = client.prepare(path, job.transaction)
                journal.observe("prepared", live)
                if live["phase"] != "READY":
                    raise TaskBlocked("device did not reach READY")
            elif decision.action not in {RecoveryAction.PREPARED, RecoveryAction.READBACK}:
                raise TaskBlocked("unexpected state before prepare")
            return TaskResult((Evidence.READY,))
        if operation == "activate":
            if decision.action == RecoveryAction.PREPARED:
                journal.intent("activate")
                client.activate(job.transaction)
                observed = require_transaction(client.status(), job.transaction, job.manifest_digest)
                journal.observe("activated", observed)
                if observed["phase"] not in {"INSTALLING", "TRIAL", "CONFIRMING", "IDLE"}:
                    raise TaskBlocked("device did not acknowledge activation in its state")
            elif decision.action not in {RecoveryAction.FIRST_RESET, RecoveryAction.WAIT_DEVICE,
                                        RecoveryAction.READBACK}:
                raise TaskBlocked("candidate is not ready for activation")
            return TaskResult()
        if operation == "reset":
            if decision.action == RecoveryAction.FIRST_RESET:
                journal.intent("reset", once=True)
                client.reboot(job.transaction)
                observed = require_transaction(client.status(), job.transaction, job.manifest_digest)
                journal.observe("reset_acknowledged", observed)
            elif decision.action not in {RecoveryAction.WAIT_DEVICE, RecoveryAction.READBACK}:
                raise TaskBlocked("candidate is not ready for first reset")
            return TaskResult()
        if decision.action == RecoveryAction.READBACK:
            if check_result(client, job.transaction, fields) != "success":
                return RetryLater(1)
            journal.verified(fields)
            return TaskResult((Evidence.CONFIRMED,))
        if decision.action == RecoveryAction.WAIT_DEVICE:
            return RetryLater(1)
        raise TaskBlocked("APP confirmation or reset requires reconciliation")


class _DeviceJournal:
    """A staged worker writes via the active coordinator before touching the device."""

    def __init__(self, scheduler, attempt, job, channels, *, guard=None):
        self.scheduler = scheduler
        self.store = scheduler.store
        self.attempt = attempt
        self.job = job
        self.device = "device/" + job.device_id
        self.transport, self.power = (resource.id for resource in channels)
        self.guard = guard
        self.last_progress = 0.0

    def progress(self, kind, data):
        if kind != "progress":
            return
        now = monotonic()
        if now - self.last_progress >= 0.15 or data["committed"] == data["total"]:
            self.last_progress = now
            self._write(lambda db, _: self._event(db, "device_progress", data))

    def _write(self, action):
        def apply(db, lease):
            arbiter = self.scheduler.arbiter
            for key, mode in ((self.device, Mode.EXCLUSIVE), (self.transport, Mode.EXCLUSIVE),
                              (self.power, Mode.SHARED)):
                arbiter._require_claim(db, lease, key, mode)
            if self.guard is not None:
                self.guard(db)
            return action(db, lease)
        return self.scheduler.journal(self.attempt, apply)

    def _event(self, db, kind, payload):
        attempt = self.attempt
        self.store._append(db, attempt.run_id, kind, payload, attempt.task_id, attempt.id, self.job.id)

    def check_lease(self):
        self._write(lambda db, _: self._check_authorized(db))

    def observe(self, stage, status):
        self._write(lambda db, _: self._event(db, "device_observation", {"stage": stage, **status}))

    def _has(self, db, kind):
        return db.execute("SELECT 1 FROM events WHERE run=? AND job=? AND kind=? LIMIT 1",
                          (self.job.run_id, self.job.id, kind)).fetchone() is not None

    def has(self, kind):
        return self._write(lambda db, _: self._has(db, kind))

    def _check_authorized(self, db):
        row = self.store._row(db, "SELECT approval, state FROM runs WHERE id=?",
                              (self.job.run_id,), "run")
        if row["state"] != RunState.RUNNING:
            raise TaskPaused()
        if json.loads(row["approval"])["expires_at"] <= self.store.now():
            raise TaskBlocked("deployment approval expired")

    def bind(self, number, before):
        def action(db, lease):
            self._check_authorized(db)
            arbiter = self.scheduler.arbiter
            self.store._record_intent(db, self.attempt, number, before)
            arbiter._hold_transaction(db, lease, self.device, number.to_bytes(8, "big"))
            arbiter._hold_hazard(db, lease, self.power, Mode.SHARED)
        self._write(action)

    def intent(self, operation, *, once=False):
        def action(db, lease):
            self._check_authorized(db)
            owner = self.store._row(db, "SELECT * FROM device_owners WHERE device=?", (self.device,), "owner")
            if (owner["owner"], owner["transaction_id"]) != (lease.owner, self.job.transaction.to_bytes(8, "big")):
                raise TaskBlocked("device intent ownership changed")
            self.store._row(db, "SELECT mode FROM hazards WHERE resource=? AND owner=? AND mode=?",
                            (self.power, lease.owner, Mode.SHARED), "power reservation")
            kind = operation + "_intent"
            if once and self._has(db, kind):
                raise TaskBlocked("reset delivery is uncertain")
            self._event(db, kind, {"transaction": self.job.transaction})
        self._write(action)

    def verified(self, fields):
        def action(db, lease):
            if self._has(db, "device_verified"):
                return
            self._event(db, "device_verified", {"transaction": self.job.transaction, **fields})
            if self.guard is not None:
                return
            arbiter = self.scheduler.arbiter
            arbiter._clear_transaction(db, lease, self.device, self.job.transaction.to_bytes(8, "big"),
                                       self.attempt.id)
            arbiter._clear_hazard(db, lease, self.power, self.attempt.id)
        self._write(action)
