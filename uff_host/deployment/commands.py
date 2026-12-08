"""Operator entry points for the Native Protected Fleet scheduler."""

import json
import sys
from time import monotonic, time

from ..api import Rejected
from ..persistence.station import StationStore
from .executor import NativeDeviceExecutor, SerialDeviceExecutor
from .fleet import NativeFleetExecutor
from .service import DeploymentAPI
from .interlock import NativeInterlock
from .models import Approval, RunState


def add_commands(ops):
    for operation in ("fleet-plan", "fleet-run", "fleet-resume", "device-plan", "device-run", "device-resume"):
        command = ops.add_parser(operation)
        command.add_argument("--project", required=True)
        command.add_argument("--revision", required=True, type=int)
        fleet = operation.startswith("fleet")
        if fleet:
            command.add_argument("--interlock-file", required=True)
        elif not operation.endswith("resume"):
            command.add_argument("--target", required=True)
            command.add_argument("--accept-direct", action="store_true")
        command.add_argument("run_id" if operation.endswith("resume") else "release" if fleet else "image")
        if fleet and not operation.endswith("resume"):
            command.add_argument("--replace-held", action="store_true")
        if not operation.endswith("plan"):
            command.add_argument("--station-store", required=True)
            command.add_argument("--wait-seconds", type=int, choices=range(1, 301), default=60, metavar="1–300")
        if operation.endswith("run"):
            command.add_argument("--approve-plan", required=True)
            command.add_argument("--operator", required=True)
            command.add_argument("--request-key", required=True)
            command.add_argument("--approved-until", required=True, type=int, metavar="UNIX_SECONDS")
        if operation.endswith("resume"):
            command.add_argument("--resume-task", action="append", default=[])
            command.add_argument("--evidence")


def execute(argv, workspace, station):
    protected = argv.op.startswith("fleet")
    if protected:
        if argv.native is None:
            raise Rejected("Protected Fleet CLI requires a Native fixture")
        executor = NativeFleetExecutor(argv.project, workspace, argv.station, argv.native, revision=argv.revision,
                                      interlock=NativeInterlock(argv.interlock_file))
    else:
        cls = NativeDeviceExecutor if all(ep.kind == "native" for ep in station.endpoints.values()) else SerialDeviceExecutor
        executor = cls(argv.project, workspace, argv.station, argv.native, revision=argv.revision)
    policy = "protected_fleet" if protected else "independent"
    if not argv.op.endswith("resume"):
        plan = (executor.plan(argv.release, replace_held=argv.replace_held) if protected
                else executor.plan({argv.target: argv.image}, direct=argv.accept_direct))
        if argv.op.endswith("plan"):
            return {"plan_digest": plan.digest, "plan": json.loads(plan.canonical_bytes())}, 0
        if plan.digest != argv.approve_plan:
            raise Rejected("Protected Fleet plan has changed")
        approval = Approval(argv.approve_plan, plan.station_revision, argv.operator, plan.permissions,
                            argv.approved_until)
        approval.validate(plan, int(time()))
    store = StationStore(argv.station_store, station.instance)
    api = DeploymentAPI(argv.project, store, lambda mode: executor)
    if argv.op.endswith("resume"):
        run_id = argv.run_id
        plan = api.inspect_run(run_id)
        if (plan.project_id, plan.station_revision, plan.policy) != (argv.project, argv.revision, policy):
            raise Rejected("Protected Fleet context changed")
        if argv.resume_task and not argv.evidence:
            raise Rejected("resuming a task requires reconciliation evidence")
    with api.coordinator(plan) as scheduler:
        if argv.op.endswith("run"):
            run_id = scheduler.submit(approval, argv.request_key)
            print(json.dumps({"run_id": run_id, "event": "accepted"}), file=sys.stderr, flush=True)
        else:
            scheduler.attach(run_id)
            for task_id in argv.resume_task:
                scheduler.resume(task_id, evidence=argv.evidence)
        state = store.run(run_id).state
        if state in {RunState.CREATED, RunState.PAUSED} or (
                state == RunState.BLOCKED and argv.op.endswith("resume") and argv.resume_task):
            scheduler.start()
        deadline = monotonic() + argv.wait_seconds
        while store.run(run_id).state in {RunState.RUNNING, RunState.PAUSING} and monotonic() < deadline:
            scheduler.poll(timeout=0.04)
    state = store.run(run_id).state
    result = {"run_id": run_id, "state": state, "fleet_state": executor.release_state(store, run_id) if protected else None,
              "tasks": store.task_states(run_id)}
    return result, 0 if state == RunState.COMPLETED else 3
