"""Versioned values for a deployment plan and its durable execution records."""

from dataclasses import asdict, dataclass
from enum import StrEnum
from graphlib import CycleError, TopologicalSorter
from hashlib import sha256
import json
import re

from uff_release import decode_json


class InvalidPlan(ValueError):
    """An input or dependency cannot form a deployment plan."""


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}", value):
        raise InvalidPlan(f"invalid identifier: {value!r}")
    return value


def digest(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise InvalidPlan("expected a lowercase SHA-256 digest")
    return value


def integer(value, minimum=0, maximum=(1 << 63) - 1):
    if type(value) is not int or not minimum <= value <= maximum:
        raise InvalidPlan("integer missing or outside its supported range")
    return value


def records(items, kind):
    if type(items) is not tuple or any(type(item) is not kind for item in items):
        raise InvalidPlan(f"expected a tuple of {kind.__name__} values")
    return items


def unique(items, key, label):
    result = {key(item): item for item in items}
    if len(result) != len(items):
        raise InvalidPlan(f"duplicate {label}")
    return result


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False,
                      sort_keys=True, separators=(",", ":")).encode("utf-8")


class Mode(StrEnum):
    SHARED = "shared"
    EXCLUSIVE = "exclusive"
    CAPACITY = "capacity"


class Evidence(StrEnum):
    SUCCESS = "success"
    READY = "ready"
    CONFIRMED = "confirmed"
    VERSION = "version"


class RunState(StrEnum):
    CREATED = "created"
    RUNNING = "running"
    PAUSING = "pausing"
    PAUSED = "paused"
    BLOCKED = "blocked"
    COMPLETED = "completed"
    FAILED = "failed"
    FAILED_HELD = "failed_held"
    CANCELLED = "cancelled"


class TaskState(StrEnum):
    PENDING = "pending"
    READY = "ready"
    WAITING_RESOURCE = "waiting_resource"
    RUNNING = "running"
    WAITING_DEVICE = "waiting_device"
    PAUSED = "paused"
    RECOVERING = "recovering"
    BLOCKED = "blocked"
    BLOCKED_SAFETY = "blocked_safety"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"
    CANCELLED = "cancelled"


@dataclass(frozen=True, slots=True)
class DeviceRef:
    station_id: str
    unit_id: str
    device_id: str
    role: str
    hardware_revision: int
    identity_digest: str


@dataclass(frozen=True, slots=True)
class JobSpec:
    id: str
    device_id: str
    artifact_digest: str
    manifest_digest: str


@dataclass(frozen=True, slots=True)
class Resource:
    id: str
    mode: Mode
    capacity: int = 1


@dataclass(frozen=True, slots=True)
class ResourceClaim:
    resource_id: str
    mode: Mode
    units: int = 1


@dataclass(frozen=True, slots=True)
class TaskDependency:
    task_id: str
    evidence: Evidence = Evidence.SUCCESS


@dataclass(frozen=True, slots=True)
class Task:
    id: str
    operation: str
    job_id: str | None = None
    dependencies: tuple[TaskDependency, ...] = ()
    claims: tuple[ResourceClaim, ...] = ()


@dataclass(frozen=True, slots=True)
class DeploymentPlan:
    project_id: str
    station_id: str
    station_revision: int
    configuration_digest: str
    topology_digest: str
    planner_version: str
    policy: str
    devices: tuple[DeviceRef, ...]
    resources: tuple[Resource, ...]
    jobs: tuple[JobSpec, ...]
    tasks: tuple[Task, ...]
    permissions: tuple[str, ...] = ()
    release_digest: str | None = None
    release_sequence: int | None = None
    release_order: tuple[str, ...] = ()
    schema: int = 1

    def __post_init__(self):
        if type(self.schema) is not int or self.schema != 1:
            raise InvalidPlan("unsupported plan schema")
        for value in (self.project_id, self.station_id, self.planner_version, self.policy):
            identifier(value)
        integer(self.station_revision, 1)
        digest(self.configuration_digest)
        digest(self.topology_digest)
        permissions = records(self.permissions, str)
        unique(permissions, identifier, "permission")
        for field, cls in (("devices", DeviceRef), ("resources", Resource),
                           ("jobs", JobSpec), ("tasks", Task)):
            records(getattr(self, field), cls)
        devices = unique(self.devices, lambda dev: identifier(dev.device_id), "device")
        resources = unique(self.resources, lambda res: identifier(res.id), "resource")
        jobs = unique(self.jobs, lambda job: identifier(job.id), "job")
        tasks = unique(self.tasks, lambda task: identifier(task.id), "task")
        if not tasks:
            raise InvalidPlan("deployment plan requires a task")
        for dev in self.devices:
            if dev.station_id != self.station_id:
                raise InvalidPlan("device belongs to another station")
            identifier(dev.unit_id)
            identifier(dev.role)
            integer(dev.hardware_revision, maximum=(1 << 32) - 1)
            digest(dev.identity_digest)
        for resource in self.resources:
            mode = Mode(resource.mode)
            integer(resource.capacity, 1)
            if mode != Mode.CAPACITY and resource.capacity != 1:
                raise InvalidPlan("only capacity resources can specify multiple units")
        for job in self.jobs:
            if identifier(job.device_id) not in devices:
                raise InvalidPlan("job references an unknown device")
            digest(job.artifact_digest)
            digest(job.manifest_digest)
        unique(self.jobs, lambda job: job.device_id, "device job")
        order = records(self.release_order, str)
        if self.release_digest is None:
            if self.release_sequence is not None or order:
                raise InvalidPlan("release metadata requires a release digest")
        else:
            digest(self.release_digest)
            integer(self.release_sequence, 1, (1 << 64) - 1)
            ordered_jobs = unique(order, identifier, "release member")
            if not ordered_jobs or ordered_jobs.keys() != jobs.keys():
                raise InvalidPlan("release order must cover all jobs")
        if self.policy == "protected_fleet" and self.release_digest is None:
            raise InvalidPlan("protected fleet requires a release")
        graph = {}
        referenced_jobs = set()
        for task in self.tasks:
            identifier(task.operation)
            if task.job_id is not None:
                if identifier(task.job_id) not in jobs:
                    raise InvalidPlan("task references an unknown job")
                referenced_jobs.add(task.job_id)
            dependencies = unique(records(task.dependencies, TaskDependency),
                                  lambda entry: identifier(entry.task_id), "dependency")
            for key, dependency in dependencies.items():
                Evidence(dependency.evidence)
                if key == task.id or key not in tasks:
                    raise InvalidPlan("task has an invalid dependency")
            graph[task.id] = dependencies
            claims = unique(records(task.claims, ResourceClaim),
                            lambda entry: identifier(entry.resource_id), "resource claim")
            for key, claim in claims.items():
                if key not in resources:
                    raise InvalidPlan("claim references an unknown resource")
                resource = resources[key]
                mode = Mode(claim.mode)
                integer(claim.units, 1, resource.capacity)
                permitted = mode == Mode.EXCLUSIVE or mode == resource.mode
                if not permitted or (mode != Mode.CAPACITY and claim.units != 1):
                    raise InvalidPlan("claim mode or units are incompatible with the resource")
        if referenced_jobs != jobs.keys():
            raise InvalidPlan("a device job has no tasks")
        try:
            TopologicalSorter(graph).prepare()
        except CycleError as exc:
            raise InvalidPlan("cyclic task dependencies") from exc

    def canonical_bytes(self):
        data = asdict(self)
        for field, key in (("devices", "device_id"), ("resources", "id"),
                           ("jobs", "id"), ("tasks", "id")):
            data[field] = sorted(data[field], key=lambda item: item[key])
        data["permissions"] = sorted(self.permissions)
        for task in data["tasks"]:
            task["dependencies"] = sorted(task["dependencies"], key=lambda item: item["task_id"])
            task["claims"] = sorted(task["claims"], key=lambda item: item["resource_id"])
        return encode(data)

    @property
    def digest(self):
        return sha256(self.canonical_bytes()).hexdigest()

    @classmethod
    def from_bytes(cls, raw):
        def values(rows, kind):
            if not isinstance(rows, list):
                raise InvalidPlan("expected an array of records")
            return tuple(kind(**row) for row in rows)

        def task(**row):
            row["dependencies"] = values(row["dependencies"], TaskDependency)
            row["claims"] = values(row["claims"], ResourceClaim)
            return Task(**row)

        try:
            data = decode_json(raw)
            for field, kind in (("devices", DeviceRef), ("resources", Resource),
                                ("jobs", JobSpec), ("tasks", task)):
                data[field] = values(data[field], kind)
            for field in ("permissions", "release_order"):
                if not isinstance(data[field], list):
                    raise InvalidPlan(f"expected an array for {field}")
                data[field] = tuple(data[field])
            return cls(**data)
        except (TypeError, KeyError, ValueError) as exc:
            raise InvalidPlan("invalid deployment plan encoding") from exc


@dataclass(frozen=True, slots=True)
class Approval:
    plan_digest: str
    station_revision: int
    operator_id: str
    permissions: tuple[str, ...]
    expires_at: int

    def validate(self, plan, now):
        digest(self.plan_digest)
        integer(self.station_revision, 1)
        identifier(self.operator_id)
        integer(self.expires_at, 1)
        permissions = unique(records(self.permissions, str), identifier, "approval permission")
        if (self.plan_digest != plan.digest or self.station_revision != plan.station_revision
                or self.expires_at <= now or not permissions.keys() >= set(plan.permissions)):
            raise InvalidPlan("approval does not cover this plan or has expired")

    def canonical_bytes(self):
        return encode({**asdict(self), "permissions": sorted(self.permissions)})


@dataclass(frozen=True, slots=True)
class DeploymentRun:
    id: str
    plan_digest: str
    state: RunState
    created_at: int


@dataclass(frozen=True, slots=True)
class DeviceJob:
    run_id: str
    id: str
    device_id: str
    artifact_digest: str
    manifest_digest: str
    transaction: int | None
    before: bytes | None


@dataclass(frozen=True, slots=True)
class Attempt:
    run_id: str
    task_id: str
    id: str
    generation: int
    started_at: int


@dataclass(frozen=True, slots=True)
class DeploymentEvent:
    run_id: str
    sequence: int
    kind: str
    task_id: str | None
    job_id: str | None
    attempt_id: str | None
    payload_json: bytes
    recorded_ms: int = 0

    @property
    def payload(self):
        return json.loads(self.payload_json)
