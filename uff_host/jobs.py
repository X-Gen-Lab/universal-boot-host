"""Resumable single-device and fleet application services. No GUI dependencies."""

import json
import time
from .api import Rejected, TransferPaused, check_result, fleet_pass, preflight, query, resource_lock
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
            if resume:
                row = self.ws.job(resume)
                saved = json.loads(row["plan"])
                if any(saved.get(k) != v for k, v in plan.items()):
                    raise Rejected("BINDING")
                if row["state"] in {"success", "aborted", "rolled_back", "failed", "recovery"}:
                    raise Rejected("FINISHED")
                tid = saved["transaction"]
                # An older checkpoint is admissible only for the exact pre-BEGIN snapshot.
                if state["transaction"] == tid:
                    if state["manifest_digest"] != fields["manifest_digest"]:
                        raise Rejected("CONFLICT")
                elif (
                    state["phase"] not in {"IDLE", "RECOVERY"}
                    or saved["before"] != self._checkpoint(state)
                    or tid != state["transaction"] + 1
                ):
                    raise Rejected("CONFLICT")
                job = resume
            else:
                if state["phase"] not in {"IDLE", "RECOVERY"}:
                    raise Rejected("PENDING_JOB")
                existing = (
                    state["phase"] == "IDLE"
                    and state["last_result"] == "CONFIRMED"
                    and state["confirmed_manifest_digest"] == fields["manifest_digest"]
                )
                tid = state["transaction"] if existing else state["transaction"] + 1
                if tid >= 1 << 64:
                    raise Rejected("CONFLICT")
                plan.update(transaction=tid, before=self._checkpoint(state))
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
            return self.ws.job(job)

    @staticmethod
    def _checkpoint(state):
        return {
            k: state[k]
            for k in ("transaction", "phase", "manifest_digest", "confirmed_manifest_digest", "last_result")
        }

    def fleet(self, digest, binding, notify=lambda kind, data: None):
        if not binding:
            raise Rejected("BINDING")
        station = self.require_station()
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
