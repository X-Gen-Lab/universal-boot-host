from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError, replace
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch
import unittest

from uff_host.deployment.models import (
    Approval, DeploymentPlan, DeviceRef, Evidence, InvalidPlan, JobSpec, Mode, Resource,
    ResourceClaim, RunState, Task, TaskDependency, TaskState,
)
from uff_host.persistence.legacy import LegacySource, import_legacy, legacy_records
from uff_host.persistence.migrations import MIGRATIONS, StationStoreError
from uff_host.persistence.station import StationStore
from uff_host.runtime import RuntimeStore

DIGEST = "1" * 64
PLAN_VECTOR = "dfe2ee32b5d5990f3005217af88636fb7b4274e10d7a982e7b60f0c219010478"
INSTANT = 1700000000


def plan():
    return DeploymentPlan(
        project_id="project", station_id="station", station_revision=1, configuration_digest=DIGEST,
        topology_digest=DIGEST, planner_version="1.0", policy="independent",
        devices=(DeviceRef("station", "unit", "board", "power", 1, DIGEST),),
        resources=(Resource("worker", Mode.CAPACITY, 4), Resource("bus", Mode.EXCLUSIVE)),
        jobs=(JobSpec("job", "board", DIGEST, DIGEST),),
        tasks=(
            Task("prepare", "prepare", "job", claims=(
                ResourceClaim("worker", Mode.CAPACITY), ResourceClaim("bus", Mode.EXCLUSIVE))),
            Task("activate", "activate", "job", (TaskDependency("prepare", Evidence.READY),)),
        ),
        permissions=("approve",),
    )


def approval(value):
    return Approval(value.digest, value.station_revision, "op", ("approve",), INSTANT + 1000)


class PlanTests(unittest.TestCase):
    def test_canonical_vector_and_digest_covers_immutable_fields(self):
        value = plan()
        prep, activate = value.tasks
        other = replace(value, tasks=(activate, replace(prep, claims=prep.claims[::-1])),
                        resources=value.resources[::-1])
        self.assertEqual(value.digest, PLAN_VECTOR)
        self.assertEqual(value.canonical_bytes(), other.canonical_bytes())
        self.assertEqual(DeploymentPlan.from_bytes(value.canonical_bytes()).digest, PLAN_VECTOR)
        with self.assertRaises(FrozenInstanceError):
            value.station_revision = 2
        self.assertNotEqual(replace(value, topology_digest="2" * 64).digest, PLAN_VECTOR)
        with self.assertRaises(InvalidPlan):
            approval(value).validate(replace(value, station_revision=2), INSTANT)

    def test_rejects_reference_cycle_duplicates_and_capacity(self):
        value = plan()
        prep, activate = value.tasks
        cases = [
            {"devices": ()}, {"resources": ()}, {"jobs": ()}, {"tasks": (prep, prep)},
            {"tasks": (replace(prep, dependencies=(TaskDependency("activate"),)), activate)},
            {"tasks": (replace(prep, dependencies=(TaskDependency("prepare"),)), activate)},
            {"tasks": (replace(prep, dependencies=(TaskDependency("unknown"),)), activate)},
            {"tasks": (replace(prep, claims=(ResourceClaim("worker", Mode.CAPACITY, 5),)), activate)},
            {"tasks": (replace(prep, claims=(ResourceClaim("worker", Mode.SHARED),)), activate)},
            {"tasks": (replace(prep, claims=list(prep.claims)), activate)},
        ]
        for changes in cases:
            with self.subTest(changes=changes), self.assertRaises(InvalidPlan):
                replace(value, **changes)

    def test_rejects_ambiguous_json_types_and_fields(self):
        raw = plan().canonical_bytes()
        for bad in (raw.replace(b'"schema":1', b'"schema":true'),
                    raw.replace(b'"schema":1', b'"schema":1.0'),
                    raw.replace(b'"schema":1', b'"schema":1,"schema":1'),
                    raw.replace(b'"schema":1', b'"schema":1,"extra":1'),
                    raw.replace(b'"permissions":["approve"]', b'"permissions":"approve"')):
            with self.assertRaises(InvalidPlan):
                DeploymentPlan.from_bytes(bad)

    def test_release_order_and_uint64_are_part_of_the_plan(self):
        value = plan()
        second_device = replace(value.devices[0], device_id="board-2")
        second_job = replace(value.jobs[0], id="job-2", device_id=second_device.device_id)
        value = replace(value, devices=value.devices + (second_device,), jobs=value.jobs + (second_job,),
                        tasks=value.tasks + (Task("prep-2", "prepare", "job-2"),))
        value = replace(value, policy="protected_fleet", release_digest=DIGEST,
                        release_order=("job", "job-2"), release_sequence=(1 << 64) - 1)
        self.assertNotEqual(value.digest, replace(value, release_order=value.release_order[::-1]).digest)
        with self.assertRaises(InvalidPlan):
            replace(value, release_order=("job",))


class StationTests(unittest.TestCase):
    def setUp(self):
        self.folder = self.enterContext(TemporaryDirectory())
        self.path = Path(self.folder) / "station.db"
        self.store = StationStore(self.path, "station", clock=lambda: INSTANT)
        self.plan = plan()

    def submit(self, key="call"):
        return self.store.submit(self.plan, approval(self.plan), key)

    def test_atomic_idempotent_concurrent_submission_and_event_cursor(self):
        with ThreadPoolExecutor(max_workers=6) as pool:
            ids = set(pool.map(lambda _: self.submit().id, range(18)))
        self.assertEqual(len(ids), 1)
        run_id = ids.pop()
        self.assertEqual(self.store.plan(run_id).digest, self.plan.digest)
        self.assertEqual([event.kind for event in self.store.events(run_id)], ["run_created"])
        self.assertEqual(self.store.events(run_id, after=1), ())
        foreign = replace(self.plan, topology_digest="2" * 64)
        with self.assertRaisesRegex(StationStoreError, "different input"):
            self.store.submit(foreign, approval(foreign), "call")
        self.assertEqual(self.store.task_states(run_id), dict(prepare="pending", activate="pending"))

    def test_transitions_require_attempt_and_typed_prerequisite(self):
        run_id = self.submit().id
        with self.assertRaisesRegex(StationStoreError, "illegal"):
            self.store.set_run_state(run_id, RunState.COMPLETED, reason="premature")
        self.store.set_run_state(run_id, RunState.RUNNING, reason="test")
        with self.assertRaisesRegex(StationStoreError, "prerequisite"):
            self.store.set_task_state(run_id, "activate", TaskState.READY, reason="premature")
        self.store.set_task_state(run_id, "prepare", TaskState.READY, reason="root")
        attempt = self.store.start_attempt(run_id, "prepare", 1)
        with self.assertRaisesRegex(StationStoreError, "illegal"):
            self.store.finish_attempt(attempt, TaskState.READY, reason="illegal")
        self.store.finish_attempt(attempt, TaskState.SUCCEEDED, reason="ready", evidence=(Evidence.READY,))
        self.store.set_task_state(run_id, "activate", TaskState.READY, reason="prerequisite")
        final = self.store.start_attempt(run_id, "activate", 1)
        self.store.finish_attempt(final, TaskState.SUCCEEDED, reason="verified", evidence=(Evidence.CONFIRMED,))
        self.store.set_run_state(run_id, RunState.COMPLETED, reason="verified")
        events = self.store.events(run_id)
        self.assertEqual([event.sequence for event in events], list(range(1, len(events) + 1)))
        self.assertEqual(events[-2].attempt_id, final.id)

    def test_retry_and_recovery_preserve_the_protocol_transaction(self):
        run_id = self.submit().id
        self.store.set_run_state(run_id, RunState.RUNNING, reason="test")
        self.store.set_task_state(run_id, "prepare", TaskState.READY, reason="root")
        first = self.store.start_attempt(run_id, "prepare", 1)
        self.store.record_intent(first, (1 << 64) - 1, {"phase": "IDLE"})
        reopened = StationStore(self.path, "station", clock=lambda: INSTANT)
        self.assertEqual(reopened.task_states(run_id)["prepare"], TaskState.RUNNING)
        self.assertEqual(reopened.recover_interrupted(2), 1)
        self.assertEqual(reopened.recover_interrupted(2), 0)
        with self.assertRaisesRegex(StationStoreError, "no longer active"):
            reopened.finish_attempt(first, TaskState.SUCCEEDED, reason="late")
        reopened.set_task_state(run_id, "prepare", TaskState.READY, reason="observed original transaction")
        second = reopened.start_attempt(run_id, "prepare", 2)
        self.assertNotEqual(first.id, second.id)
        self.assertEqual(reopened.device_job(run_id, "job").transaction, (1 << 64) - 1)
        reopened.record_intent(second, (1 << 64) - 1, {"phase": "IDLE"})
        with self.assertRaisesRegex(StationStoreError, "different transaction"):
            reopened.record_intent(second, 10, {"phase": "IDLE"})
        self.assertEqual(sum(event.kind == "transaction_intent" for event in reopened.events(run_id)), 1)

    def test_rejects_expired_approval_schema_and_wrong_station(self):
        with self.assertRaisesRegex(InvalidPlan, "expired"):
            self.store.submit(self.plan, replace(approval(self.plan), expires_at=INSTANT), "expired")
        with self.assertRaisesRegex(StationStoreError, "another"):
            StationStore(self.path, "other")
        with sqlite3.connect(self.path) as conn:
            conn.execute("PRAGMA user_version=99")
        with self.assertRaisesRegex(StationStoreError, "version 99"):
            StationStore(self.path, "station")

    def test_incomplete_schema_migration_rolls_back_and_can_restart(self):
        new_path = Path(self.folder) / "new.db"
        with patch.dict(MIGRATIONS, {1: (*MIGRATIONS[1], "not SQL")}):
            with self.assertRaises(sqlite3.OperationalError):
                StationStore(new_path, "station")
        with sqlite3.connect(new_path) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT name FROM sqlite_master").fetchall(), [])
        restored = StationStore(new_path, "station")
        self.assertEqual(restored.station_id, "station")

    def test_process_exit_keeps_committed_records_and_rolls_back_partial_writes(self):
        run_id = self.submit().id
        exited = subprocess.run([sys.executable, "-c", """
import os, sqlite3, sys
db = sqlite3.connect(sys.argv[1])
db.execute("BEGIN IMMEDIATE")
db.execute("UPDATE runs SET state='running'")
os._exit(19)
""", str(self.path)], check=False, env=os.environ.copy())
        self.assertEqual(exited.returncode, 19)
        restored = StationStore(self.path, "station", clock=lambda: INSTANT)
        self.assertEqual(restored.run(run_id).state, RunState.CREATED)
        self.assertEqual([event.kind for event in restored.events(run_id)], ["run_created"])

    def test_imports_legacy_without_mutating_project_or_fleet_records(self):
        old = RuntimeStore(Path(self.folder) / "project")
        active = old.create_job("serial/example", dict(instance="station", target="board", transaction=12))
        old.record(active, "paused", state="paused")
        another = old.create_job("serial/example-2", dict(instance="other", target="other", transaction=15))
        fleet = Path(self.folder) / "fleet.json"
        document = dict(schema=1, fleet="demo", sequence=4, digest=DIGEST, phase="UNLOCKING",
                        nodes={"board": {"stage": "CONFIRMED", "transaction": 12}})
        fleet.write_text(json.dumps(document))
        original = fleet.read_bytes()
        source = LegacySource("project", "rc4", "station", old.db, fleet)
        rows = import_legacy(self.store, source)
        self.assertEqual(set(row["original_id"] for row in rows), {active, DIGEST})
        self.assertTrue(all(row["needs_review"] for row in rows))
        self.assertEqual(import_legacy(self.store, source), rows)
        self.assertEqual(fleet.read_bytes(), original)
        self.assertEqual(old.job(active)["state"], "paused")
        self.assertEqual(old.job(another)["state"], "created")
        old.record(active, "running", state="running")
        with self.assertRaisesRegex(StationStoreError, "source changed"):
            import_legacy(self.store, source)
        self.assertEqual(legacy_records(self.store), rows)
        with self.assertRaisesRegex(StationStoreError, "separate"):
            StationStore(old.db, "station")


class StudioProjectionContractTests(unittest.TestCase):
    def test_project_history_timestamped_events_and_exact_approval_renewal(self):
        with TemporaryDirectory() as directory:
            clock = [INSTANT]
            store = StationStore(Path(directory) / "station.db", "station", clock=lambda: clock[0])
            value = plan()
            run = store.submit(value, approval(value), "history")
            self.assertEqual(store.runs("project"), (run,))
            self.assertEqual(store.runs("another-project"), ())
            store.set_run_state(run.id, RunState.RUNNING, reason="approved")
            store.set_run_state(run.id, RunState.PAUSED, reason="pause")
            clock[0] += 10
            fresh = replace(approval(value), expires_at=INSTANT + 2000)
            with self.assertRaises(InvalidPlan):
                store.renew_approval(run.id, replace(fresh, plan_digest="2" * 64))
            store.renew_approval(run.id, fresh)
            self.assertEqual(store.approval(run.id), fresh)
            self.assertEqual(store.submit(value, approval(value), "history").id, run.id)
            event, = store.events(run.id, after=3)
            self.assertEqual((event.kind, event.recorded_ms), ("approval_renewed", (INSTANT + 10) * 1000))


class PublicJournalTests(unittest.TestCase):
    def test_readonly_snapshot_and_request_lookup_are_project_scoped(self):
        from uff_host.persistence.journal import JournalQuery

        with TemporaryDirectory() as directory:
            path = Path(directory) / "station.sqlite"
            store = StationStore(path, "station", clock=lambda: INSTANT)
            first = plan()
            second = replace(first, project_id="other")
            run = store.submit(first, approval(first), "client-request")
            other = store.submit(second, approval(second), "client-request")
            observer = StationStore.open_readonly(path, "station")
            self.assertEqual(observer.run_for_request("project", "client-request"), run)
            self.assertEqual(observer.request_key("other", other.id), "client-request")
            with self.assertRaises(StationStoreError):
                observer.request_key("project", other.id)
            with self.assertRaises(StationStoreError):
                observer.snapshot("project", other.id)
            with self.assertRaises(StationStoreError):
                StationStore.open_readonly(path, "wrong-station")
            with self.assertRaises(StationStoreError):
                observer.set_run_state(run.id, RunState.RUNNING, reason="observer")
            self.assertEqual([e.subject for e in observer.journal("project", JournalQuery(limit=1))], [run.id])
            store.set_run_state(run.id, RunState.RUNNING, reason="start")
            frame = observer.snapshot("project", run.id, after=1)
            self.assertEqual(frame.state, RunState.RUNNING)
            self.assertEqual(frame.cursor, 2)
            self.assertEqual([e.sequence for e in frame.events], [2])
            self.assertEqual(frame.task_states, {"prepare": TaskState.PENDING, "activate": TaskState.PENDING})

    def test_legacy_journal_filters_exact_unsigned_transaction_and_cursor(self):
        from uff_host.persistence.journal import JournalQuery

        with TemporaryDirectory() as directory:
            store = RuntimeStore(directory)
            job = store.create_job("device/board", {"target": "board"})
            tx = (1 << 64) - 1
            store.record(job, "blocked", {"transaction": tx})
            store.record(job, "frame", {"command": 2})
            row, = store.journal(JournalQuery(target="board", transaction=tx, problems_only=True))
            self.assertEqual((row.subject, row.sequence, row.payload["transaction"]), (job, 2, tx))
            self.assertEqual(store.journal(JournalQuery(before=row.cursor, kind="blocked")), ())
