"""Import read-only RC4 project history and Fleet checkpoints for reconciliation."""

from contextlib import closing
from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace

from ..deployment.models import digest, encode, identifier, integer
from ..fleet import load_state, validate_state
from .migrations import StationStoreError

FINISHED = {"success", "aborted", "rolled_back", "failed", "recovery"}


@dataclass(frozen=True, slots=True)
class LegacySource:
    project_id: str
    source_id: str
    station_instance: str
    project_db: Path | None = None
    fleet_state: Path | None = None


def _project_rows(path, station):
    uri = Path(path).resolve(strict=True).as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as source:
        source.row_factory = sqlite3.Row
        source.execute("BEGIN")
        for job in source.execute("SELECT * FROM jobs ORDER BY id"):
            plan = json.loads(job["plan"])
            instance = plan.get("instance")
            if instance is None and plan.get("kind") == "fleet":
                instance = plan.get("target")
            if instance is not None and instance != station:
                continue
            if "transaction" in plan:
                integer(plan["transaction"], 0, (1 << 64) - 1)
            events = [dict(event) for event in source.execute(
                "SELECT * FROM events WHERE job=? ORDER BY seq", (job["id"],))]
            review = instance is None or job["state"] not in FINISHED
            yield "job", identifier(job["id"]), {"job": dict(job), "events": events}, review


def _fleet_row(path, station):
    state = load_state(Path(path).resolve(strict=True))
    if state is None:
        raise StationStoreError("fleet journal is missing")
    validate_state(state, SimpleNamespace(manifest={"fleet": state["fleet"]}))
    identifier(state["fleet"])
    digest(state["digest"])
    for node in state["nodes"]:
        identifier(node)
    return "fleet", state["digest"], {"station_instance": station, "journal": state}, state["phase"] != "COMPLETE"


def import_legacy(store, *sources):
    """Snapshot a stopped legacy writer into the target station history.

    The operator supplies the old instance mapping and keeps the original files.
    Import preserves evidence for reconciliation and never activates these jobs.
    """
    imports = []
    for source in sources:
        if not isinstance(source, LegacySource) or not (source.project_db or source.fleet_state):
            raise StationStoreError("select a legacy project database or fleet journal")
        project = identifier(source.project_id)
        source_id = identifier(source.source_id)
        instance = identifier(source.station_instance)
        try:
            items = list(_project_rows(source.project_db, instance)) if source.project_db else []
            if source.fleet_state:
                items.append(_fleet_row(source.fleet_state, instance))
        except (OSError, TypeError, KeyError, ValueError, sqlite3.Error) as exc:
            raise StationStoreError(f"invalid legacy source {source_id}") from exc
        imports.extend(((project, source_id, kind, item_id), encode(record), int(review))
                       for kind, item_id, record, review in items)
    with store._connection(write=True) as db:
        for key, canonical, review in imports:
            stored = db.execute("""SELECT canonical, needs_review FROM legacy_records
                                   WHERE project=? AND source=? AND kind=? AND original_id=?""", key).fetchone()
            if stored is None:
                db.execute("INSERT INTO legacy_records VALUES (?,?,?,?,?,?)", (*key, canonical, review))
            elif tuple(stored) != (canonical, review):
                raise StationStoreError("source changed after import. Keep the original checkpoint for review")
    return legacy_records(store)


def legacy_records(store):
    """Return preserved history. Every imported active owner requires review."""
    with store._connection() as db:
        return [dict(row, document=json.loads(row["canonical"]), needs_review=bool(row["needs_review"]))
                for row in db.execute("""SELECT * FROM legacy_records
                                        ORDER BY project, source, kind, original_id""")]
