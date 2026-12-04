from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from uff_host.deployment.models import Mode, Resource, ResourceClaim
from uff_host.persistence.migrations import MIGRATIONS, SCHEMA_VERSION, StationStoreError
from uff_host.persistence.station import StationStore
from uff_host.resources.arbiter import ResourceArbiter


def x(key):
    return ResourceClaim(key, Mode.EXCLUSIVE)


class ArbiterTests(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(TemporaryDirectory())) / "station.db"
        self.now = 1000
        self.store = StationStore(self.path, "station", clock=lambda: self.now)
        self.arbiter = ResourceArbiter(self.store)
        self.scope = self.arbiter.coordinate()
        self.scope.__enter__()
        self.addCleanup(self.close_scope)
        self.arbiter.register(
            Resource("device/a", Mode.EXCLUSIVE), Resource("device/b", Mode.EXCLUSIVE),
            Resource("bus/can", Mode.EXCLUSIVE), Resource("uart/a", Mode.EXCLUSIVE),
            Resource("uart/b", Mode.EXCLUSIVE), Resource("power/main", Mode.SHARED),
            Resource("workers", Mode.CAPACITY, 2))

    def close_scope(self):
        if self.arbiter.generation is not None:
            self.scope.__exit__(None, None, None)

    def request(self, key, *claims, **options):
        return self.arbiter.try_acquire(key, key, claims, **options)

    def test_parallel_uart_and_same_device_exclusion_across_callers(self):
        with ThreadPoolExecutor(max_workers=4) as workers:
            f1 = workers.submit(self.request, "project-a", x("device/a"), x("uart/a"))
            f2 = workers.submit(self.request, "project-b", x("device/b"), x("uart/b"))
            one, two = f1.result(), f2.result()
        self.assertIsNotNone(one.lease)
        self.assertIsNotNone(two.lease)
        both_paths = self.request("other-project", x("device/a"), x("bus/can"))
        self.assertIsNone(both_paths.lease)
        self.assertEqual(both_paths.blockers[0].owner, "project-a")
        self.arbiter.cancel_request("other-project", "other-project")
        self.assertIsNotNone(self.request("bus-only", x("bus/can")).lease)

    def test_bus_and_capacity_claims_are_atomic(self):
        capacity = ResourceClaim("workers", Mode.CAPACITY)
        first = self.request("a", x("bus/can"), capacity)
        second = self.request("b", x("bus/can"), capacity)
        self.assertIsNone(second.lease)
        self.arbiter.cancel_request("b", "b")
        self.assertIsNotNone(self.request("c", capacity).lease)
        refused = self.request("d", capacity, x("uart/a"))
        self.assertIsNone(refused.lease)
        self.arbiter.cancel_request("d", "d")
        self.assertIsNotNone(self.request("e", x("uart/a")).lease)
        self.arbiter.release(first.lease)
        self.assertIsNotNone(self.request("b", x("bus/can"), capacity).lease)

    def test_shared_power_and_persisted_hazard_prevent_exclusive_upgrade(self):
        shared = ResourceClaim("power/main", Mode.SHARED)
        one = self.request("a", shared)
        self.assertIsNotNone(self.request("b", shared).lease)
        self.arbiter.hold_hazard(one.lease, "power/main", Mode.SHARED)
        self.arbiter.release(one.lease)
        conflict = self.arbiter.try_acquire("reset", "a", [x("power/main")])
        self.assertTrue(any(blocker.reason == "hazard" for blocker in conflict.blockers))
        # Recovery work has priority over the queued normal reset.
        recovery = self.arbiter.try_acquire("resume", "a", [shared], priority=1)
        self.arbiter.clear_hazard(recovery.lease, "power/main", evidence="device-checkpoint-08")
        self.arbiter.release(recovery.lease)
        self.arbiter.release(self.request("b", shared).lease)
        self.assertIsNotNone(self.arbiter.try_acquire("reset", "a", [x("power/main")]).lease)

    def test_persisted_ownership_outlives_lease_and_coordinator(self):
        acquired = self.request("project-a/job", x("device/a"), x("uart/a"))
        self.arbiter.hold_transaction(acquired.lease, "device/a", (1 << 64) - 1)
        self.close_scope()
        with ResourceArbiter(self.store).coordinate() as new:
            self.assertGreater(new.generation, acquired.lease.generation)
            with self.assertRaisesRegex(StationStoreError, "generation"):
                new.release(acquired.lease)
            conflict = new.try_acquire("other", "project-b/job", [x("device/a")])
            self.assertEqual(conflict.blockers[0].reason, "transaction")
            reacquired = new.try_acquire("observe", "project-a/job", [x("device/a"), x("uart/a")], priority=1)
            with self.assertRaisesRegex(StationStoreError, "match"):
                new.clear_transaction(reacquired.lease, "device/a", 3, evidence="observation3")
            new.clear_transaction(reacquired.lease, "device/a", (1 << 64) - 1, evidence="observation4")
            new.release(reacquired.lease)
            self.assertIsNotNone(new.try_acquire("other", "project-b/job", [x("device/a")]).lease)

    def test_old_requests_age_past_priority_and_expire(self):
        active = self.request("active", x("uart/a"))
        self.assertIsNone(self.request("old", x("uart/a")).lease)
        self.now += 21
        self.assertIsNone(self.request("new", x("uart/a"), priority=3).lease)
        self.arbiter.release(active.lease)
        wait = self.request("new", x("uart/a"), priority=3)
        self.assertEqual([(block.owner, block.reason) for block in wait.blockers], [("old", "reservation")])
        self.assertIsNotNone(self.request("old", x("uart/a")).lease)
        self.now += 121
        self.assertTrue(self.request("new", x("uart/a"), priority=3).expired)

    def test_second_process_cannot_control_same_station(self):
        script = """
import sys
from uff_host.persistence.station import StationStore
from uff_host.resources.arbiter import ResourceArbiter, StationStoreError
try:
    with ResourceArbiter(StationStore(sys.argv[1], "station")).coordinate():
        raise SystemExit(11)
except StationStoreError as exc:
    raise SystemExit(0 if str(exc) == "station coordinator already active" else 12)
"""
        result = subprocess.run([sys.executable, "-c", script, str(self.path)],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_abrupt_process_exit_releases_execution_lease_and_keeps_hazard(self):
        self.close_scope()
        script = """
import os, sys
from uff_host.deployment.models import Mode, ResourceClaim
from uff_host.persistence.station import StationStore
from uff_host.resources.arbiter import ResourceArbiter
store = StationStore(sys.argv[1], "station")
with ResourceArbiter(store).coordinate() as owner:
    admitted = owner.try_acquire("dead", "job", [ResourceClaim("power/main", Mode.SHARED),
                                               ResourceClaim("uart/a", Mode.EXCLUSIVE)])
    owner.hold_hazard(admitted.lease, "power/main", Mode.SHARED)
    os._exit(17)
"""
        exited = subprocess.run([sys.executable, "-c", script, str(self.path)], capture_output=True)
        self.assertEqual(exited.returncode, 17, exited.stderr.decode())
        with ResourceArbiter(self.store).coordinate() as resumed:
            self.assertIsNotNone(resumed.try_acquire("healthy", "other", [x("uart/a")]).lease)
            result = resumed.try_acquire("power", "other", [x("power/main")])
            self.assertEqual([block.reason for block in result.blockers], ["hazard"])

    def test_v1_store_migrates_without_erasing_station_identity(self):
        path = self.path.with_name("v1.db")
        with sqlite3.connect(path) as db:
            for statement in MIGRATIONS[1]:
                db.execute(statement)
            db.execute("INSERT INTO station VALUES ('legacy')")
            db.execute("PRAGMA user_version=1")
        upgraded = StationStore(path, "legacy")
        with ResourceArbiter(upgraded).coordinate() as coordinator:
            coordinator.register(Resource("old", Mode.EXCLUSIVE))
            self.assertIsNotNone(coordinator.try_acquire("req", "owner", [x("old")]).lease)
        with sqlite3.connect(path) as db:
            self.assertEqual(db.execute("SELECT id FROM station").fetchone()[0], "legacy")
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
