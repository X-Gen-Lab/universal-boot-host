"""Stage file-backed device deployments through the Host's existing UFF client."""

from contextlib import contextmanager
from dataclasses import dataclass
import os
from hashlib import file_digest, sha256
import json
from pathlib import Path
from time import monotonic

from uff_release import Deployment
from uff_tools.api import authorize_image

from ..api import Endpoint, Rejected, Station, preflight, query
from ..update import TransferPaused
from .models import (
    DeploymentPlan, DeviceRef, Evidence, JobSpec, Mode, Resource, ResourceClaim,
    RunState, Task, TaskDependency, encode,
)
from .transaction import DeviceTransactionEngine
from .scheduler import RetryLater, Scheduler, TaskBlocked, TaskPaused, TaskResult

DIRECT = "direct-maintenance"
STAGES = ("admit", "prepare", "activate", "reset", "confirm")


def _file_digest(path):
    with Path(path).open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def _digest(value):
    return sha256(encode(value)).hexdigest()


def _resources(endpoint):
    route = getattr(endpoint, "configured_route", endpoint.address) if endpoint.kind == "serial" else endpoint.resource()
    address = sha256(route.encode("utf-8")).hexdigest()
    return Resource(endpoint.kind + "/" + address, Mode.EXCLUSIVE), Resource("power/" + address, Mode.SHARED)


class DeviceExecutor:
    """Staged plan compiler and transaction executor with a station binding."""

    planner_version = "native-stages-1"

    def __init__(self, project_id, workspace, station_path, native=None, *, revision):
        self.project_id = project_id
        self.workspace = workspace
        self.station_path = Path(station_path).resolve(strict=True)
        self.native = Path(native).resolve(strict=True) if native else None
        self.revision = revision

    channels = staticmethod(_resources)

    def authorize(self, plan, operation):
        """Site providers check qualification; Native and PTY are software fixtures."""

    def verify_release(self, plan, station):
        self.authorize(plan, "release")

    def mutation_guard(self, plan, endpoint, journal):
        return lambda command: journal.check_lease()

    def _station(self):
        raise NotImplementedError

    def observe(self, client, endpoint):
        return query(client)

    def plan(self, images, *, direct=False):
        """Read live identities and compile an independent multi-target Native plan."""
        station, config, topology = self._station()
        devices, jobs = [], []
        for target, artifact in sorted(images.items()):
            endpoint = station.endpoints[target]
            with self.workspace.snapshot(artifact) as path, station.session(target) as client:
                fields = authorize_image(path, station.policy, target)
                observed = self.observe(client, endpoint)
                preflight(observed, fields, path.stat().st_size)
            strategy = observed["capabilities"]["strategy"]
            if strategy == "DIRECT" and not direct:
                raise TaskBlocked("Direct strategy requires explicit maintenance approval")
            device = self._device_ref(station, target, observed)
            devices.append(device)
            jobs.append(JobSpec(target, device.device_id, artifact, fields["manifest_digest"]))
        plan = self._compile_independent(station, config, topology, devices, jobs, direct)
        self.authorize(plan, "plan")
        return plan

    def _compile_independent(self, station, config, topology, devices, jobs, direct):
        resources, tasks = [], []
        for device, job in zip(devices, jobs, strict=True):
            target = device.role
            if (job.id, job.device_id) != (target, device.device_id):
                raise TaskBlocked("device job binding changed")
            channels = self.channels(station.endpoints[target])
            claims = tuple(ResourceClaim(resource.id, resource.mode) for resource in channels)
            resources.extend(channels)
            prior = None
            for stage in STAGES:
                task_id = f"{target}/{stage}"
                deps = (TaskDependency(prior, Evidence.READY if stage == "activate" else Evidence.SUCCESS),) if prior else ()
                tasks.append(Task(task_id, stage, target, deps, claims))
                prior = task_id
        return DeploymentPlan(
            self.project_id, station.instance, self.revision, config, topology, self.planner_version,
            "independent", tuple(devices), tuple(dict.fromkeys(resources)), tuple(jobs), tuple(tasks),
            permissions=(DIRECT,) if direct else (),
        )

    @staticmethod
    def _device_ref(station, target, snapshot):
        identity = snapshot["identity"]
        strategy = snapshot["capabilities"]["strategy"]
        return DeviceRef(station.instance, "native", target, target, identity["hardware_revision"],
                         _digest({"device": identity, "strategy": strategy}))

    def _coordinator_scope(self, store, *, independent=True):
        from .ownership import managed_scope
        station, _, _ = self._station()
        return managed_scope(station, store, self.workspace, independent=independent)

    def scheduler(self, store, **options):
        """Construct a coordinator out of the legacy write scope and staged workers."""
        scheduler = Scheduler(store, lambda task, attempt, pause: self._execute(
            scheduler, task, attempt, pause),
            write_scope=lambda: self._coordinator_scope(store), **options)
        return scheduler

    def _execute(self, scheduler, task, attempt, pause):
        plan = scheduler.store.plan(attempt.run_id)
        station, config, topology = self._station()
        expected = self._compile_independent(station, config, topology, plan.devices, plan.jobs,
                                             DIRECT in plan.permissions)
        if expected.digest != plan.digest:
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
        channels = self.channels(station.endpoints[device.role])
        journal = _DeviceJournal(scheduler, attempt, job, channels, guard=guard)
        try:
            journal.check_lease()
            with station.session(device.role) as client:
                client.pause_requested = pause
                client.on_event = journal.progress
                client.before_mutation = self.mutation_guard(plan, station.endpoints[device.role], journal)
                observed = self.observe(client, station.endpoints[device.role])
                preflight(observed, fields, path.stat().st_size)
                strategy = observed["capabilities"]["strategy"]
                if (fields["manifest_digest"] != job.manifest_digest
                        or self._device_ref(station, device.role, observed) != device):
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
                return DeviceTransactionEngine.advance(task.operation, client, journal, job, path, fields, live)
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
        if journal.job.transaction is None:
            number, before = DeviceTransactionEngine.admit(live, fields["manifest_digest"])
        else:
            number, before = journal.job.transaction, json.loads(journal.job.before)
            DeviceTransactionEngine.require_original(live, number, fields["manifest_digest"], before)
        journal.bind(number, before)
        return TaskResult()



class NativeDeviceExecutor(DeviceExecutor):
    """File-backed device provider compatible with previously approved plans."""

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

@dataclass(frozen=True)
class _PtyEndpoint(Endpoint):
    configured_route: str
    device: int
    inode: int

    @contextmanager
    def connect(self, native=None):
        # Only open the canonical OS-created PTY node. The configured symlink can
        # change after planning. Check the actual open descriptor before any RPC.
        with super().connect() as client:
            descriptor = client.transport.stream.fileno()
            opened = os.fstat(descriptor)
            if (opened.st_rdev, opened.st_ino) != (self.device, self.inode):
                raise TaskBlocked("serial fixture changed during open")
            yield client


class SerialDeviceExecutor(DeviceExecutor):
    """Experimental single-device serial path restricted to local software PTYs."""

    planner_version = "serial-pty-1"

    def _station(self):
        import re
        import stat
        station = Station(self.station_path)
        if not station.endpoints:
            raise TaskBlocked("empty serial station")
        for target, ep in station.endpoints.items():
            if ep.kind != "serial" or ep.options.get("qualification") != "pty":
                raise TaskBlocked("serial station requires a qualified provider")
            path = Path(ep.address).resolve(strict=True)
            if not re.fullmatch(r"/dev/(pts/[0-9]+|ttys[0-9]+)", str(path)) or not stat.S_ISCHR(path.stat().st_mode):
                raise TaskBlocked("physical serial station requires H1 qualification")
            if not re.fullmatch(r"(?:[0-9a-f]{2}){1,32}", str(ep.options.get("expected_uid", ""))):
                raise TaskBlocked("serial station requires an expected device UID")
            node = path.stat()
            station.endpoints[target] = _PtyEndpoint("serial", str(path), ep.options, ep.address,
                                                     node.st_rdev, node.st_ino)
        policy = Deployment.load(station.policy)
        keys = {target: {kid: sha256(policy.key(info["keys"], int(kid))).hexdigest()
                         for kid, key in info["keys"].items() if not key["revoked"]}
                for target, info in policy.targets.items()}
        config = _digest({"station": _file_digest(self.station_path), "policy": _file_digest(station.policy),
                          "keys": keys})
        topology = _digest({name: ep.options["expected_uid"] for name, ep in station.endpoints.items()})
        return station, config, topology

    def observe(self, client, endpoint):
        observed = query(client)
        uid = client.device_uid()
        if uid is None or uid != endpoint.options["expected_uid"]:
            raise TaskBlocked("serial device UID missing or changed")
        observed["identity"]["uid"] = uid
        return observed

    @staticmethod
    def _device_ref(station, target, snapshot):
        ref = DeviceExecutor._device_ref(station, target, snapshot)
        return DeviceRef(station.instance, "serial-pty", "uid/" + snapshot["identity"]["uid"],
                         target, ref.hardware_revision, ref.identity_digest)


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

    def site_evidence(self, command, evidence):
        from dataclasses import asdict
        from ..protocol import WRITE
        if command != WRITE or not getattr(self, "recorded_transfer_evidence", False):
            self._write(lambda db, _: self._event(db, "station_feedback",
                        {"command": command, **asdict(evidence)}))
            if command == WRITE:
                self.recorded_transfer_evidence = True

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
