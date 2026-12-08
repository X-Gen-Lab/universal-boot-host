"""Resumable single-device and fleet application services. No GUI dependencies."""

import json
import time
from .api import Rejected, TransferPaused, check_result, fleet_pass, preflight, query, resource_lock
from .deployment.legacy_owner import finish_project, has_pending, register_project
from .deployment.transaction import DeviceTransactionEngine
from .runtime import RuntimeStore
from uff_tools.api import authorize_image, verify_release


class DeploymentService:
    def __init__(self, ws: RuntimeStore, station=None):
        self.ws, self.station = ws, station

    def require_station(self):
        if not self.station:
            raise Rejected("STATION")
        return self.station

    def preview(self, target, digest):
        station = self.require_station()
        with self.ws.snapshot(digest) as path, station.session(target) as client:
            fields = authorize_image(path, station.policy, target)
            snapshot = query(client)
            endpoint = station.endpoints[target]
            if endpoint.kind != "native" or "expected_uid" in endpoint.options:
                snapshot["device_uid"] = endpoint.read_uid(client)
            preflight(snapshot, fields, path.stat().st_size)
            return dict(
                **snapshot,
                target=target,
                digest=digest,
                image=fields,
                instance=station.instance,
                endpoint=station.endpoints[target].resource(),
            )

    def run(
        self,
        target,
        digest,
        *,
        binding,
        direct=False,
        resume=None,
        expected=None,
        pause=lambda: False,
        notify=lambda kind, data: None,
        operation="upgrade",
    ):
        station = self.require_station()
        if not binding:
            raise Rejected("BINDING")
        resource = station.endpoints[target].resource()
        if operation not in {"upgrade", "abort"} or (operation == "abort" and not resume):
            raise Rejected("NO_JOB")
        with self.ws.snapshot(digest) as path, station.write_session(target) as client:
            fields = authorize_image(path, station.policy, target)
            live = query(client)
            preflight(live, fields, path.stat().st_size)
            identity = live["identity"]
            caps, state = live["capabilities"], live["status"]
            if caps["strategy"] == "DIRECT" and not direct:
                raise Rejected("DIRECT")
            plan = dict(
                instance=station.instance,
                target=target,
                endpoint=resource,
                digest=digest,
                identity=identity,
                strategy=caps["strategy"],
                manifest_digest=fields["manifest_digest"],
            )
            endpoint = station.endpoints[target]
            if endpoint.kind != "native" or "expected_uid" in endpoint.options:
                plan["device_uid"] = endpoint.read_uid(client)
                if expected is not None and expected.get("device_uid") != plan["device_uid"]:
                    raise Rejected("BINDING")
            if expected:
                if (
                    any(
                        expected[k] != plan[k]
                        for k in ("instance", "endpoint", "digest", "target", "identity")
                    )
                    or expected["capabilities"]["strategy"] != plan["strategy"]
                ):
                    raise Rejected("BINDING")
                if not resume and any(
                    expected["status"][k] != state[k]
                    for k in ("transaction", "phase", "manifest_digest", "last_result")
                ):
                    raise Rejected("CONFLICT")
            if has_pending(station, self.ws, endpoint=resource, include_current=False):
                raise Rejected("PENDING_JOB")
            if resume:
                row = self.ws.job(resume)
                saved = json.loads(row["plan"])
                if station.endpoints[target].kind != "native" and not saved.get("device_uid"):
                    raise Rejected("LEGACY_UID_REQUIRED")
                if any(saved.get(k) != v for k, v in plan.items()):
                    raise Rejected("BINDING")
                if row["state"] in {"success", "aborted", "rolled_back", "failed", "recovery"}:
                    raise Rejected("FINISHED")
                tid = saved["transaction"]
                DeviceTransactionEngine.require_original(state, tid, fields["manifest_digest"], saved["before"])
                register_project(station, self.ws)
                job = resume
            else:
                tid, before = DeviceTransactionEngine.admit(state, fields["manifest_digest"])
                plan.update(transaction=tid, before=before)
                register_project(station, self.ws)
                job = self.ws.create_job(resource, plan)
            last_progress = 0.0

            def event(kind, data):
                nonlocal last_progress
                if kind == "progress":
                    now = time.monotonic()
                    if now - last_progress < 0.12 and data["committed"] != data["total"]:
                        return
                    last_progress = now
                self.ws.record(job, kind, data)
                notify(kind, data)

            self.ws.record(job, "running", {"operation": operation}, "running")
            client.on_event = event
            client.pause_requested = pause
            try:
                if operation == "abort":
                    if state["phase"] not in {"DOWNLOADING", "READY"} or state["transaction"] != tid:
                        raise Rejected("ABORT_PHASE")
                    client.abort(tid)
                    outcome = check_result(client, tid, fields)
                elif state["transaction"] == tid and state["phase"] in {"IDLE", "RECOVERY"}:
                    outcome = check_result(client, tid, fields)
                elif any(e["kind"] == "reboot_intent" for e in self.ws.events(job)):
                    outcome = check_result(client, tid, fields)
                else:
                    client.upgrade(path, tid)
                    outcome = check_result(client, tid, fields)
                self.ws.record(job, outcome, state=outcome)
            except TransferPaused:
                self.ws.record(job, "paused", state="paused")
            except (OSError, EOFError) as exc:
                self.ws.record(job, "waiting_device", {"detail": str(exc)}, "waiting_device")
            except Exception as exc:
                self.ws.record(job, "blocked", {"detail": str(exc)}, "blocked")
                raise
            finish_project(station, self.ws)
            return self.ws.job(job)

    def fleet(self, digest, binding, notify=lambda kind, data: None):
        if not binding:
            raise Rejected("BINDING")
        station = self.require_station()
        station.require_legacy_authority()
        resource = "fleet-job/" + station.instance
        with self.ws.snapshot(digest, "ufr") as path, resource_lock(resource):
            info = verify_release(path, station.policy)
            if not station.interlock:
                raise Rejected("INTERLOCK")
            pending = self.ws.rows(
                "select * from jobs where resource=? and state in "
                "('running','created','waiting','blocked','interrupted','waiting_device')",
                (resource,),
            )
            if pending:
                saved = json.loads(pending[0]["plan"])
                if saved["digest"] != digest:
                    raise Rejected("PENDING_JOB")
                job = pending[0]["id"]
            else:
                job = self.ws.create_job(
                    resource,
                    dict(
                        kind="fleet",
                        digest=digest,
                        target=station.instance,
                        order=info["order"],
                        manifest_digest=info["manifest_digest"],
                        sequence=info["manifest"]["sequence"],
                        journal=str(station.journal),
                    ),
                )
            self.ws.record(job, "running", state="running")

            def checkpoint(state):
                self.ws.record(job, "fleet_checkpoint", state)
                notify("fleet_checkpoint", state)

            try:
                done = fleet_pass(station, path, checkpoint)
            except Exception as exc:
                self.ws.record(job, "blocked", {"detail": str(exc)}, "blocked")
                raise
            outcome = "success" if done else "waiting"
            self.ws.record(job, outcome, state=outcome)
            return done
