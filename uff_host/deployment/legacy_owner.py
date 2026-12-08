"""Station-side discovery of legacy intents kept in project journals."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from uff_release import atomic_write, decode_json, limited_read
from ..api import Rejected
from .models import encode

TERMINAL = {"success", "aborted", "rolled_back", "failed", "recovery"}


def register_project(station, runtime):
    """Called under the station write lock, before recording a new or recovered device intent."""
    path = Path(str(station.journal) + ".projects")
    sources = read_projects(path)
    db = str(runtime.db.resolve())
    if db not in sources:
        atomic_write(path, encode(sorted({*sources, db})))


def finish_project(station, runtime):
    if any(row["state"] not in TERMINAL and json.loads(row["plan"]).get("instance") == station.instance
           for row in runtime.jobs()):
        return
    path = Path(str(station.journal) + ".projects")
    entries = read_projects(path)
    owner = str(runtime.db.resolve())
    if owner in entries:
        atomic_write(path, encode([entry for entry in entries if entry != owner]))


def read_projects(path):
    try:
        sources = decode_json(limited_read(path, 1 << 20))
    except FileNotFoundError:
        return []
    if not isinstance(sources, list) or not all(isinstance(s, str) and Path(s).is_absolute() for s in sources):
        raise Rejected("LEGACY_PROJECTS")
    return sources


def has_pending(station, workspace=None, *, endpoint=None, include_current=True, single_only=False):
    def belongs(row):
        if single_only and row["resource"] == "fleet-job/" + station.instance:
            return False
        return ((endpoint is None or row["resource"] in {endpoint, "fleet-job/" + station.instance}) and
                row["state"] not in TERMINAL and
                (json.loads(row["plan"]).get("instance") == station.instance or
                 row["resource"] == "fleet-job/" + station.instance))
    if workspace is not None and include_current and any(belongs(row) for row in workspace.jobs()):
        return True
    for entry in read_projects(Path(str(station.journal) + ".projects")):
        if workspace is not None and Path(entry) == workspace.db:
            continue
        with closing(sqlite3.connect(Path(entry).as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            if any(belongs(row) for row in db.execute("SELECT state,resource,plan FROM jobs")):
                return True
    return False
