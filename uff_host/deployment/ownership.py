"""Shared station authority for managed independent and protected deployments."""
from contextlib import contextmanager
import json
from os.path import lexists
from types import SimpleNamespace
from uuid import uuid4

from filelock import FileLock
from uff_release import Deployment, atomic_write, decode_json, limited_read
from ..api import managed_fleet_marker, resource_lock
from ..fleet import load_state, validate_state
from .models import encode
from .scheduler import TaskBlocked


@contextmanager
def managed_scope(station, store, workspace, *, independent):
    if station.instance != store.station_id:
        raise TaskBlocked("Native station does not match the coordinator domain")
    marker = managed_fleet_marker(station.journal)
    with resource_lock("fleet/" + station.instance), FileLock(str(station.journal) + ".lock", timeout=0):
        pending = [row for row in workspace.jobs()
                   if row["state"] not in {"success", "aborted", "failed", "rolled_back", "recovery"}
                   and (json.loads(row["plan"]).get("instance") == station.instance
                        or row["resource"] == "fleet-job/" + station.instance)]
        if pending:
            raise TaskBlocked("legacy job requires original transaction reconciliation")
        exists = lexists(marker)
        with store._connection(write=True) as db:
            authority = db.execute("SELECT * FROM fleet_authority").fetchone()
            if exists:
                expected = {"database": str(store.path), "token": authority["token"]} if authority else None
                if expected is None or decode_json(limited_read(marker, 4096)) != expected:
                    raise TaskBlocked("managed station belongs to another or missing Station Store")
            else:
                if authority and authority["bound"]:
                    raise TaskBlocked("managed station authority marker is missing")
                legacy = load_state(station.journal)
                baseline = 0
                if legacy is not None:
                    policy = Deployment.load(station.policy)
                    validate_state(legacy, SimpleNamespace(manifest={"fleet": policy.fleet}))
                    if legacy["phase"] != "COMPLETE":
                        raise TaskBlocked("legacy Fleet journal requires reconciliation before takeover")
                    baseline = legacy["sequence"]
                token = authority["token"] if authority else uuid4().hex
                db.execute("""INSERT INTO fleet_authority VALUES (?,?,0)
                              ON CONFLICT(token) DO UPDATE SET baseline=excluded.baseline""",
                           (token, baseline.to_bytes(8, "big")))
            if independent:
                latest = db.execute("SELECT phase FROM fleet_releases ORDER BY sequence DESC LIMIT 1").fetchone()
                if latest and latest["phase"] != "COMPLETE":
                    raise TaskBlocked("Protected Fleet hold requires whole-system reconciliation")
        if not exists:
            atomic_write(marker, encode({"database": str(store.path), "token": token}))
        with store._connection(write=True) as db:
            db.execute("UPDATE fleet_authority SET bound=1")
        yield

