"""Transactional Station Store schema migrations."""

SCHEMA_VERSION = 5

MIGRATIONS = {
    1: (
        """CREATE TABLE station (id TEXT PRIMARY KEY NOT NULL)""",
        """CREATE TABLE plans (
            digest TEXT PRIMARY KEY NOT NULL, canonical BLOB NOT NULL)""",
        """CREATE TABLE runs (
            id TEXT PRIMARY KEY NOT NULL, project TEXT NOT NULL, request_key TEXT NOT NULL,
            plan_digest TEXT NOT NULL REFERENCES plans(digest), approval BLOB NOT NULL,
            state TEXT NOT NULL, created_at INTEGER NOT NULL, UNIQUE(project, request_key))""",
        """CREATE TABLE device_jobs (
            run TEXT NOT NULL REFERENCES runs(id), id TEXT NOT NULL, device TEXT NOT NULL,
            artifact TEXT NOT NULL, manifest TEXT NOT NULL, transaction_id BLOB, before BLOB,
            PRIMARY KEY(run, id), UNIQUE(run, device))""",
        """CREATE TABLE tasks (
            run TEXT NOT NULL REFERENCES runs(id), id TEXT NOT NULL, job TEXT,
            state TEXT NOT NULL, evidence BLOB,
            PRIMARY KEY(run, id), FOREIGN KEY(run, job) REFERENCES device_jobs(run, id))""",
        """CREATE TABLE dependencies (
            run TEXT NOT NULL, task TEXT NOT NULL, prerequisite TEXT NOT NULL, evidence TEXT NOT NULL,
            PRIMARY KEY(run, task, prerequisite),
            FOREIGN KEY(run, task) REFERENCES tasks(run, id),
            FOREIGN KEY(run, prerequisite) REFERENCES tasks(run, id))""",
        """CREATE TABLE attempts (
            run TEXT NOT NULL, task TEXT NOT NULL, id TEXT NOT NULL,
            generation INTEGER NOT NULL, started_at INTEGER NOT NULL, outcome TEXT,
            PRIMARY KEY(run, task, id), FOREIGN KEY(run, task) REFERENCES tasks(run, id))""",
        """CREATE UNIQUE INDEX active_attempt ON attempts(run, task) WHERE outcome IS NULL""",
        """CREATE TABLE events (
            run TEXT NOT NULL REFERENCES runs(id), seq INTEGER NOT NULL, kind TEXT NOT NULL,
            task TEXT, job TEXT, attempt TEXT, payload BLOB NOT NULL, PRIMARY KEY(run, seq),
            FOREIGN KEY(run, task) REFERENCES tasks(run, id),
            FOREIGN KEY(run, job) REFERENCES device_jobs(run, id),
            FOREIGN KEY(run, task, attempt) REFERENCES attempts(run, task, id))""",
        """CREATE TABLE legacy_records (
            project TEXT NOT NULL, source TEXT NOT NULL, kind TEXT NOT NULL,
            original_id TEXT NOT NULL, canonical BLOB NOT NULL,
            needs_review INTEGER NOT NULL, PRIMARY KEY(project, source, kind, original_id))""",
    ),
    2: (
        """CREATE TABLE coordinator (generation INTEGER NOT NULL)""",
        """INSERT INTO coordinator VALUES (0)""",
        """CREATE TABLE resources (
            id TEXT PRIMARY KEY NOT NULL, mode TEXT NOT NULL, capacity INTEGER NOT NULL)""",
        """CREATE TABLE resource_requests (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
            owner TEXT NOT NULL, claims BLOB NOT NULL, priority INTEGER NOT NULL,
            created_at INTEGER NOT NULL, expires_at INTEGER NOT NULL)""",
        """CREATE TABLE leases (
            id TEXT PRIMARY KEY NOT NULL, owner TEXT NOT NULL, claims BLOB NOT NULL,
            generation INTEGER NOT NULL)""",
        """CREATE TABLE device_owners (
            device TEXT PRIMARY KEY NOT NULL REFERENCES resources(id),
            owner TEXT NOT NULL, transaction_id BLOB)""",
        """CREATE TABLE resource_evidence (
            sequence INTEGER PRIMARY KEY, generation INTEGER NOT NULL, kind TEXT NOT NULL,
            owner TEXT NOT NULL, resource TEXT NOT NULL, evidence TEXT NOT NULL)""",
        """CREATE TABLE hazards (
            resource TEXT NOT NULL REFERENCES resources(id), owner TEXT NOT NULL,
            mode TEXT NOT NULL, PRIMARY KEY(resource, owner))""",
    ),
    3: (
        """CREATE TABLE task_waits (
            run TEXT NOT NULL, task TEXT NOT NULL, resume_at INTEGER NOT NULL,
            PRIMARY KEY(run, task), FOREIGN KEY(run, task) REFERENCES tasks(run, id))""",
    ),
    4: (
        """CREATE TABLE fleet_authority (
            token TEXT PRIMARY KEY NOT NULL, baseline BLOB NOT NULL, bound INTEGER NOT NULL)""",
        """CREATE TABLE fleet_releases (
            run TEXT PRIMARY KEY NOT NULL REFERENCES runs(id), sequence BLOB NOT NULL UNIQUE,
            manifest TEXT NOT NULL, artifact TEXT NOT NULL, fleet TEXT NOT NULL,
            phase TEXT NOT NULL, predecessor TEXT REFERENCES fleet_releases(run))""",
    ),
    5: (
        "ALTER TABLE events ADD COLUMN recorded_ms INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE runs ADD COLUMN initial_approval BLOB",
        "UPDATE runs SET initial_approval=approval",
    ),
}


class StationStoreError(ValueError):
    """A persisted station contract prohibits an operation."""


def migrate(db, station_id):
    version = db.execute("PRAGMA user_version").fetchone()[0]
    if version not in range(SCHEMA_VERSION + 1):
        raise StationStoreError(f"unsupported station schema version {version}")
    if version == 0:
        if db.execute("SELECT 1 FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'").fetchone():
            raise StationStoreError("a station database must be separate from a legacy project database")
    for target in range(version + 1, SCHEMA_VERSION + 1):
        for statement in MIGRATIONS[target]:
            db.execute(statement)
        db.execute(f"PRAGMA user_version={target}")
    if version == 0:
        db.execute("INSERT INTO station VALUES (?)", (station_id,))
    if [row[0] for row in db.execute("SELECT id FROM station")] != [station_id]:
        raise StationStoreError("station database belongs to another coordination domain")
