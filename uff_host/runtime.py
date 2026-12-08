"""Local content-addressed artifact store and single-device intent journal."""

from contextlib import contextmanager, closing
from datetime import datetime, timezone
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import uuid

from uff_host.api import Rejected, resource_lock
from uff_tools.api import inspect_image

from .persistence.journal import JournalQuery, read_entries


def stamp():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


@dataclass(frozen=True)
class JobEvent:
    job_id: str
    sequence: int
    timestamp: str
    kind: str
    payload: dict


class RuntimeStore:
    def __init__(self, root):
        self.root = Path(root).expanduser().resolve()
        self.store = self.root / "artifacts" / "sha256"
        self.meta = self.root / ".studio"
        self.journals = self.meta / "journals"
        for p in (self.store, self.journals, self.root / "reports"):
            p.mkdir(parents=True, exist_ok=True)
        self.db = self.meta / "workspace.db"
        with self.connection() as c:
            c.execute("pragma journal_mode=WAL")
            c.executescript("""
                create table if not exists artifacts (
                    digest text primary key, kind text not null, name text not null, size integer not null,
                    added text not null);
                create table if not exists jobs (
                    id text primary key, resource text not null, plan text not null, state text not null,
                    created text not null, updated text not null);
                create unique index if not exists pending on jobs(resource)
                    where state not in ('success','aborted','rolled_back','failed','recovery');
                create table if not exists events (
                    job text not null references jobs(id), seq integer not null, at text not null,
                    kind text not null, data text not null, primary key(job,seq));

            """)

        # A crash drops the endpoint lock. No device request is implied by startup.
        for job in self.rows("select id, resource from jobs where state='running'"):
            try:
                with resource_lock(job["resource"]):
                    if self.job(job["id"])["state"] == "running":
                        self.record(job["id"], "interrupted", state="interrupted")
            except Rejected as exc:
                if str(exc) != "BUSY":
                    raise

    @contextmanager
    def connection(self):
        with closing(sqlite3.connect(self.db, timeout=10)) as c:
            c.row_factory = sqlite3.Row
            c.execute("pragma foreign_keys=ON")
            c.execute("pragma synchronous=FULL")
            with c:
                yield c

    def rows(self, sql, values=()):
        with self.connection() as c:
            return [dict(row) for row in c.execute(sql, values)]

    def artifacts(self):
        return self.rows("select * from artifacts order by added desc")

    def jobs(self):
        return self.rows("select * from jobs order by created desc")

    def events(self, job):
        return self.rows("select * from events where job=? order by seq", (job,))

    def journal(self, query=JournalQuery()):
        """Read a bounded page without opening device sessions or creating events."""
        with self.connection() as db:
            return read_entries(db, query)

    def job(self, job):
        rows = self.rows("select * from jobs where id=?", (job,))
        if not rows:
            raise Rejected("NO_JOB")
        return rows[0]

    def path(self, digest, kind="ufi"):
        if not re.fullmatch(r"[0-9a-f]{64}", digest) or kind not in {"ufi", "ufr"}:
            raise Rejected("DIGEST")
        return self.store / f"{digest}.{kind}"

    def import_file(self, source, name=None, *, validate_release=None):
        source = Path(source)
        kind = source.suffix.lower()[1:]
        if kind not in {"ufi", "ufr"}:
            raise Rejected("FORMAT")
        with tempfile.TemporaryDirectory(dir=self.store) as directory:
            staged = Path(directory) / source.name
            with source.open("rb") as reader, staged.open("xb") as writer:
                h = hashlib.sha256()
                while data := reader.read(1 << 20):
                    h.update(data)
                    writer.write(data)
                writer.flush()
                os.fsync(writer.fileno())
            digest = h.hexdigest()
            if kind == "ufi":
                inspect_image(staged)
            elif validate_release is None:
                raise Rejected("POLICY")
            else:
                validate_release(staged)
            dest = self.path(digest, kind)
            # Publish a complete file atomically. Concurrent writers produce the same bytes.
            try:
                os.link(staged, dest)
            except FileExistsError:
                with dest.open("rb") as existing:
                    if hashlib.file_digest(existing, "sha256").hexdigest() != digest:
                        raise Rejected("DIGEST")
            if os.name == "posix":
                fd = os.open(self.store, os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
            with self.connection() as c:
                c.execute(
                    "insert or ignore into artifacts values(?,?,?,?,?)",
                    (digest, kind, name or source.name, dest.stat().st_size, stamp()),
                )
            return digest

    @contextmanager
    def snapshot(self, digest, kind="ufi"):
        """Verify the same private snapshot that downstream readers will consume."""
        with tempfile.TemporaryDirectory(dir=self.meta) as directory:
            dest = Path(directory) / ("input." + kind)
            h = hashlib.sha256()
            with self.path(digest, kind).open("rb") as source, dest.open("xb") as target:
                while chunk := source.read(1 << 20):
                    h.update(chunk)
                    target.write(chunk)
            if h.hexdigest() != digest:
                raise Rejected("DIGEST")
            yield dest

    def create_job(self, resource, plan):
        job, now = uuid.uuid4().hex, stamp()
        try:
            with self.connection() as c:
                c.execute(
                    "insert into jobs values (?,?,?,?,?,?)",
                    (job, resource, json.dumps(plan), "created", now, now),
                )
                c.execute("insert into events values (?,1,?,?,?)", (job, now, "created", "{}"))
        except sqlite3.IntegrityError as e:
            raise Rejected("PENDING_JOB") from e
        return job

    def record(self, job, kind, data=None, state=None):
        with self.connection() as c:
            c.execute("begin immediate")
            now = stamp()
            c.execute(
                """insert into events select ?,coalesce(max(seq),0)+1,?,?,?
                         from events where job=?""",
                (job, now, kind, json.dumps(data or {}), job),
            )
            if state:
                c.execute("update jobs set state=?,updated=? where id=?", (state, now, job))

    def report(self, job):
        row = self.job(job)
        return dict(
            schema=1,
            job=job,
            state=row["state"],
            plan=json.loads(row["plan"]),
            events=[dict(e, data=json.loads(e["data"])) for e in self.events(job)],
        )

    def read_events(self, job, after=0):
        """Read committed events in order, resuming at the consumer's last sequence."""
        return [
            JobEvent(row["job"], row["seq"], row["at"], row["kind"], json.loads(row["data"]))
            for row in self.rows("select * from events where job=? and seq>? order by seq", (job, after))
        ]
