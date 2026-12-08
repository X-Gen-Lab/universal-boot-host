"""Bounded, read-only journal queries for SDK consumers."""

from dataclasses import dataclass
from datetime import datetime, timezone
import json

from ..deployment.models import integer

KINDS = {
    "all": "",
    "protocol": " AND e.kind='frame'",
    "transactions": """ AND (e.kind LIKE '%intent' OR e.kind IN
        ('progress','status','device_observation','device_progress','device_verified','success'))""",
    "problems": "",
}

PROBLEM = """(e.kind IN ('blocked','waiting_device','interrupted','recovery','rolled_back','failed','resource_wait')
    OR (e.kind IN ('run_state','task_state') AND json_extract(CAST({payload} AS TEXT),'$.to') IN
        ('blocked','recovering','failed','blocked_safety','failed_held')))"""


@dataclass(frozen=True, slots=True)
class JournalQuery:
    subject: str = ""
    category: str = "all"
    target: str = ""
    kind: str = ""
    before: int | None = None
    since: datetime | None = None
    transaction: int | None = None
    problems_only: bool = False
    limit: int = 200

    def __post_init__(self):
        if self.category not in KINDS or (self.since and self.since.utcoffset() is None):
            raise ValueError("invalid journal category or starting time")
        integer(self.limit, 1, 1000)
        if self.before is not None:
            integer(self.before, 1)
        if self.transaction is not None:
            integer(self.transaction, maximum=(1 << 64) - 1)


@dataclass(frozen=True, slots=True)
class JournalEntry:
    cursor: int
    subject: str
    sequence: int
    stamp: str
    kind: str
    target: str | None
    task: str | None
    attempt: str | None
    problem: bool
    payload: dict


def read_entries(db, query, project=None):
    """Internal shared implementation for the legacy and deployment journals."""
    if project is None:
        payload, timestamp, subject = "e.data", "e.at", "e.job"
        target = "json_extract(r.plan,'$.target')"
        extra = "NULL AS task, NULL AS attempt"
        tables = "events e JOIN jobs r ON r.id=e.job WHERE 1=1"
        bindings = []
    else:
        payload, timestamp, subject, target = "e.payload", "e.recorded_ms", "e.run", "e.job"
        extra = "e.task, e.attempt"
        tables = "events e JOIN runs r ON r.id=e.run WHERE r.project=?"
        bindings = [project]
    problem = PROBLEM.format(payload=payload)
    sql = (f"SELECT e.rowid AS cursor,{subject} AS subject,e.seq AS sequence,{timestamp} AS stamp,"
           f"e.kind,{target} AS target,{extra},{payload} AS payload,CASE WHEN {problem} THEN 1 ELSE 0 END AS problem"
           f" FROM {tables}" + KINDS[query.category])
    if query.problems_only or query.category == "problems":
        sql += " AND " + problem
    for field, value in ((subject, query.subject), (target, query.target), ("e.kind", query.kind)):
        if value:
            sql += f" AND {field}=?"
            bindings.append(value)
    if query.transaction is not None:
        sql += f" AND (CAST({payload} AS TEXT) -> '$.transaction')=?"
        bindings.append(str(query.transaction))
    if query.since:
        sql += f" AND {timestamp}>=?"
        since = query.since.astimezone(timezone.utc)
        bindings.append(int(since.timestamp() * 1000) if project else since.isoformat(timespec="milliseconds"))
    if query.before is not None:
        sql += " AND e.rowid<?"
        bindings.append(query.before)
    rows = db.execute(sql + " ORDER BY e.rowid DESC LIMIT ?", (*bindings, query.limit))
    return tuple(JournalEntry(
        row["cursor"], row["subject"], row["sequence"],
        datetime.fromtimestamp(row["stamp"] / 1000, timezone.utc).isoformat(timespec="milliseconds")
        if project else row["stamp"],
        row["kind"], row["target"], row["task"], row["attempt"], bool(row["problem"]), json.loads(row["payload"])
    ) for row in rows)
