"""Operator entry points for the Native Protected Fleet scheduler."""

import json
import sys
from time import monotonic, time

from ..api import Rejected
from ..persistence.station import StationStore
from .fleet import NativeFleetExecutor
from .interlock import NativeInterlock
from .models import Approval, RunState


def add_commands(ops):
    for operation in ("fleet-plan", "fleet-run", "fleet-resume"):
        command = ops.add_parser(operation)
        command.add_argument("--project", required=True)
        command.add_argument("--revision", required=True, type=int)
        command.add_argument("--interlock-file", required=True)
        command.add_argument("release" if operation != "fleet-resume" else "run_id")
        if operation != "fleet-resume":
            command.add_argument("--replace-held", action="store_true")
        if operation != "fleet-plan":
            command.add_argument("--station-store", required=True)
            command.add_argument("--wait-seconds", type=int, choices=range(1, 301), default=60, metavar="1–300")
        if operation == "fleet-run":
            command.add_argument("--approve-plan", required=True)
            command.add_argument("--operator", required=True)
            command.add_argument("--request-key", required=True)
            command.add_argument("--approved-until", required=True, type=int, metavar="UNIX_SECONDS")
        if operation == "fleet-resume":
            command.add_argument("--resume-task", action="append", default=[])
            command.add_argument("--evidence")


def execute(argv, workspace, station):
    if argv.native is None:
        raise Rejected("Protected Fleet DAG requires the Native executable")
    fleet = NativeFleetExecutor(argv.project, workspace, argv.station, argv.native, revision=argv.revision,
                                interlock=NativeInterlock(argv.interlock_file))
    if argv.op != "fleet-resume":
        plan = fleet.plan(argv.release, replace_held=argv.replace_held)
        if argv.op == "fleet-plan":
            return {"plan_digest": plan.digest, "plan": json.loads(plan.canonical_bytes())}, 0
        if plan.digest != argv.approve_plan:
            raise Rejected("Protected Fleet plan has changed")
        approval = Approval(argv.approve_plan, plan.station_revision, argv.operator, plan.permissions,
                            argv.approved_until)
        approval.validate(plan, int(time()))
    store = StationStore(argv.station_store, station.instance)
    if argv.op == "fleet-resume":
        run_id = argv.run_id
        plan = store.plan(run_id)
        if (plan.project_id, plan.station_revision, plan.policy) != (argv.project, argv.revision, "protected_fleet"):
            raise Rejected("Protected Fleet context changed")
        if argv.resume_task and not argv.evidence:
            raise Rejected("resuming a task requires reconciliation evidence")
    with fleet.scheduler(store).open() as scheduler:
        if argv.op == "fleet-run":
            run_id = scheduler.submit(plan, approval, argv.request_key).id
            print(json.dumps({"run_id": run_id, "event": "accepted"}), file=sys.stderr, flush=True)
        else:
            scheduler.attach(run_id)
            for task_id in argv.resume_task:
                scheduler.resume_task(run_id, task_id, evidence=argv.evidence)
        state = store.run(run_id).state
        if state in {RunState.CREATED, RunState.PAUSED} or (
                state == RunState.BLOCKED and argv.op == "fleet-resume" and argv.resume_task):
            scheduler.start(run_id)
        deadline = monotonic() + argv.wait_seconds
        while store.run(run_id).state in {RunState.RUNNING, RunState.PAUSING} and monotonic() < deadline:
            scheduler.step()
            scheduler._write_journal(timeout=0.04)
    state = store.run(run_id).state
    result = {"run_id": run_id, "state": state, "fleet_state": fleet.release_state(store, run_id),
              "tasks": store.task_states(run_id)}
    return result, 0 if state == RunState.COMPLETED else 3
