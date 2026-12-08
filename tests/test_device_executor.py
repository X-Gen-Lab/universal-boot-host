"""Native integration of the staged deployment path through the actual Host scheduler."""

from contextlib import contextmanager, nullcontext
import json
import os
import subprocess
import sys
from pathlib import Path
import tempfile
from threading import Barrier
from time import monotonic
import unittest
from unittest.mock import patch

import uff_image
from uff_host.api import Endpoint, Rejected, Station
from uff_host.deployment.executor import DIRECT, NativeDeviceExecutor
from uff_host.deployment.models import Approval, RunState, TaskState
from uff_host.deployment.scheduler import TaskBlocked
from uff_host.persistence.station import StationStore
from uff_host.runtime import RuntimeStore
from uff_host.update import Client

NATIVE = os.environ.get("UFF_NATIVE_TEST_BINARY")


@unittest.skipUnless(NATIVE, "set UFF_NATIVE_TEST_BINARY to run the staged device contract")
class StagedExecutorTests(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.private = self.path / "dev.pem"
        self.pub = self.path / "dev.sec1"
        uff_image.keygen(self.private, self.pub)
        self.workspace = RuntimeStore(self.path / "workspace")
        self.clock = 100
        self.store = StationStore(self.path / "station.db", "native-station", clock=lambda: self.clock)

    def fixture(self, strategy="copy", *, count=1):
        policy, endpoints, images = {}, {}, {}
        for component in range(1, count + 1):
            target = f"board{component}"
            image = self.path / (target + ".ufi")
            image.write_bytes(uff_image.pack_image(
                self.private, bytes(range(256)) * 41, vendor=1, product=1, component=component,
                key_id=1, version="2.3.4", counter=7, link_address=(1 << 64) - 1,
            ))
            images[target] = self.workspace.import_file(image)
            policy[target] = dict(vendor_id=1, product_id=1, component_id=component,
                                  keys={"1": {"public": self.pub.name, "revoked": False}})
            endpoints[target] = dict(kind="native", address=target + ".nor",
                                     options=dict(public=self.pub.name, component=component,
                                                  strategy=strategy, self_test="pass"))
        (self.path / "policy.json").write_text(json.dumps(
            dict(fleet="fixture", release_keys={}, targets=policy)))
        self.config = self.path / "station.json"
        self.config.write_text(json.dumps(
            dict(instance="native-station", policy="policy.json", endpoints=endpoints)))
        return NativeDeviceExecutor("project", self.workspace, self.config, NATIVE, revision=1), images

    def submit(self, scheduler, plan, *, key="run"):
        approval = Approval(plan.digest, plan.station_revision, "operator", plan.permissions, 10000)
        run = scheduler.submit(plan, approval, key)
        scheduler.start(run.id)
        return run.id

    def until(self, scheduler, run, condition):
        deadline = monotonic() + 20
        while monotonic() < deadline:
            scheduler.step()
            states = self.store.task_states(run)
            if condition(states):
                return
            scheduler._write_journal(timeout=0.015)
            if not scheduler.active and TaskState.WAITING_DEVICE in states.values():
                self.clock += 1
        self.fail(f"did not reach expected state: {self.store.task_states(run)}")

    def settled(self, scheduler, run):
        final = {RunState.COMPLETED, RunState.BLOCKED, RunState.FAILED}
        self.until(scheduler, run, lambda _: self.store.run(run).state in final)

    def test_all_native_strategies_check_final_readback(self):
        for strategy in ("direct", "copy", "swap", "xip"):
            with self.subTest(strategy=strategy):
                flash = self.path / "board1.nor"
                flash.unlink(missing_ok=True)
                executor, images = self.fixture(strategy)
                if strategy == "direct":
                    with self.assertRaisesRegex(TaskBlocked, "maintenance approval"):
                        executor.plan(images)
                plan = executor.plan(images, direct=(strategy == "direct"))
                self.assertEqual(DIRECT in plan.permissions, strategy == "direct")
                with executor.scheduler(self.store).open() as scheduler:
                    run = self.submit(scheduler, plan, key=strategy)
                    self.settled(scheduler, run)
                    self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
                events = self.store.events(run)
                kinds = [e.kind for e in events]
                self.assertLess(kinds.index("prepare_intent"), kinds.index("activate_intent"))
                self.assertLess(kinds.index("activate_intent"), kinds.index("device_verified"))
                if "reset_intent" in kinds:
                    self.assertLess(kinds.index("activate_intent"), kinds.index("reset_intent"))
                    self.assertLess(kinds.index("reset_intent"), kinds.index("device_verified"))
                self.assertEqual(self.store.device_job(run, "board1").transaction, 1)
                with Station(self.config, NATIVE).session("board1") as client:
                    self.assertEqual(client.last_result(), {"transaction": 1, "result": "CONFIRMED"})
                    self.assertEqual(client.query_image()["version"], "2.3.4")

    def test_api_rejects_other_project_and_idempotently_attaches(self):
        from uff_host.deployment.service import DeploymentAPI
        executor, images = self.fixture()
        api = DeploymentAPI("project", self.store, lambda policy: executor)
        plan = api.create_plan("independent", images)
        approval = Approval(plan.digest, 1, "operator", (), 1000)
        with api.coordinator(plan) as commands:
            run = commands.submit(approval, "same")
            self.assertEqual(commands.submit(approval, "same"), run)
            commands.attach(run)
        other = DeploymentAPI("other", self.store, lambda policy: executor)
        with self.assertRaises(Rejected):
            other.inspect_run(run)

    def test_pending_legacy_intent_blocks_managed_takeover(self):
        from uff_host.jobs import DeploymentService
        executor, images = self.fixture()
        service = DeploymentService(self.workspace, Station(self.config, NATIVE))
        original = service.run("board1", images["board1"], binding=True, pause=lambda: True)
        self.assertEqual(original["state"], "paused")
        with self.assertRaisesRegex(TaskBlocked, "legacy job"):
            with executor.scheduler(self.store).open():
                self.fail("managed takeover lost a legacy transaction")
        other = NativeDeviceExecutor("different-project", RuntimeStore(self.path / "different"),
                                     self.config, NATIVE, revision=1)
        with self.assertRaisesRegex(TaskBlocked, "legacy job"):
            with other.scheduler(self.store).open():
                self.fail("a second project lost the original transaction")
        resumed = service.run("board1", images["board1"], binding=True, resume=original["id"])
        self.assertEqual(resumed["id"], original["id"])
        self.assertEqual(resumed["state"], "success")

    def test_second_project_cannot_replace_an_intent_before_begin(self):
        from uff_host.jobs import DeploymentService
        executor, images = self.fixture()
        station = Station(self.config, NATIVE)
        first = DeploymentService(self.workspace, station)
        with patch.object(Client, "begin", side_effect=EOFError("before begin")):
            pending = first.run("board1", images["board1"], binding=True)
        other = RuntimeStore(self.path / "another-project")
        digest = other.import_file(self.path / "board1.ufi")
        with self.assertRaisesRegex(Rejected, "PENDING_JOB"):
            DeploymentService(other, station).run("board1", digest, binding=True)
        self.assertFalse(other.jobs())
        self.assertEqual(first.run("board1", images["board1"], binding=True,
                                   resume=pending["id"])["state"], "success")

    def test_managed_independent_fences_other_db_and_legacy_writer(self):
        executor, images = self.fixture()
        with executor.scheduler(self.store).open():
            pass
        with self.assertRaisesRegex(TaskBlocked, "another or missing"):
            with executor.scheduler(StationStore(self.path / "other.db", self.store.station_id)).open():
                self.fail("a second database claimed the station")
        with self.assertRaisesRegex(Rejected, "FLEET_MANAGED"):
            with Station(self.config, NATIVE).write_session("board1"):
                self.fail("legacy writer entered a managed station")

    def test_legacy_uid_and_site_policy_are_enforced_before_intent(self):
        from uff_host.api import fleet_pass
        from uff_host.jobs import DeploymentService
        _, images = self.fixture()
        station = Station(self.config, NATIVE)
        service = DeploymentService(self.workspace, station)
        saved = station.endpoints["board1"]
        station.endpoints["board1"] = Endpoint("serial", "fixture", {"expected_uid": "aa"})
        with saved.connect(NATIVE) as active, patch.object(Endpoint, "connect", lambda *a: nullcontext(
                Client(active.transport))), patch.object(Client, "device_uid", return_value="bb"):
            with self.assertRaisesRegex(Rejected, "BINDING"):
                with station.write_session("board1"):
                    self.fail("wrong UID passed the station write boundary")
            with self.assertRaisesRegex(Rejected, "BINDING"):
                service.preview("board1", images["board1"])
            with self.assertRaisesRegex(Rejected, "BINDING"):
                service.run("board1", images["board1"], binding=True)
            self.assertFalse(self.workspace.jobs())
            self.assertEqual(active.status()["transaction"], 0)
        for key in ("qualification", "power_domain", "power_effect", "safety_domain"):
            with self.subTest(key=key):
                station.endpoints["board1"] = Endpoint("serial", "fixture", {key: "site"})
                with self.assertRaisesRegex(Rejected, "STATION_PROVIDER_REQUIRED"):
                    with station.write_session("board1"):
                        self.fail("legacy write admission ignored a managed site configuration")
                with self.assertRaisesRegex(Rejected, "STATION_PROVIDER_REQUIRED"):
                    fleet_pass(station, self.config)
        self.assertFalse(self.workspace.jobs())

    def test_legacy_physical_resume_requires_original_observed_uid(self):
        from uff_host.jobs import DeploymentService
        _, images = self.fixture()
        station = Station(self.config, NATIVE)
        service = DeploymentService(self.workspace, station)
        saved = station.endpoints["board1"]
        station.endpoints["board1"] = Endpoint("serial", "test-route", {})
        with saved.connect(NATIVE) as active, patch.object(Endpoint, "connect", lambda *a: nullcontext(
                Client(active.transport))), patch.object(Client, "device_uid", return_value=None):
            with patch.object(Client, "begin", side_effect=EOFError("before begin")):
                job = service.run("board1", images["board1"], binding=True)
            with self.assertRaisesRegex(Rejected, "LEGACY_UID_REQUIRED"):
                service.run("board1", images["board1"], binding=True, resume=job["id"])
            self.assertEqual(active.status()["transaction"], 0)

    def test_pty_open_uses_prevalidated_node_after_route_change(self):
        from uff_host.deployment.executor import SerialDeviceExecutor
        self.fixture()
        pairs = [os.openpty(), os.openpty()]
        for master, slave in pairs:
            self.addCleanup(os.close, master)
            self.addCleanup(os.close, slave)
        alias = self.path / "route"
        alias.symlink_to(os.ttyname(pairs[0][1]))
        config = json.loads(self.config.read_text())
        config["endpoints"]["board1"] = dict(kind="serial", address=str(alias),
                                             options=dict(qualification="pty", expected_uid="ab"))
        self.config.write_text(json.dumps(config))
        executor = SerialDeviceExecutor("project", self.workspace, self.config, revision=1)
        station, _, _ = executor._station()
        alias.unlink()
        alias.symlink_to(os.ttyname(pairs[1][1]))
        with station.endpoints["board1"].connect() as client:
            self.assertEqual(os.ttyname(client.transport.stream.fileno()), os.ttyname(pairs[0][1]))

    def test_managed_serial_pty_rechecks_uid_before_each_stage(self):
        import tty
        from uff_host.deployment.executor import SerialDeviceExecutor
        self.fixture()
        master, slave = os.openpty()
        self.addCleanup(os.close, master)
        self.addCleanup(os.close, slave)
        tty.setraw(slave)
        config = json.loads(self.config.read_text())
        uid = b"fixture-A"
        endpoint = dict(kind="serial", address=os.ttyname(slave),
                        options=dict(expected_uid=uid.hex(), qualification="pty"))
        config["endpoints"]["board1"] = endpoint
        self.config.write_text(json.dumps(config))
        def peer(value):
            return subprocess.Popen([NATIVE, "--flash", str(self.path / "serial.nor"),
                                     "--public-key", str(self.pub), "--maintenance", "--self-test",
                                     "pass", "--fixture-uid", value], stdin=master, stdout=master)
        process = peer(uid.decode())
        try:
            executor = SerialDeviceExecutor("project", self.workspace, self.config, revision=1)
            digest = self.workspace.artifacts()[0]["digest"]
            plan = executor.plan({"board1": digest})
            self.assertEqual(plan.jobs[0].device_id, "uid/" + uid.hex())
            process.terminate()
            process.wait(3)
            process = peer("fixture-B")
            with executor.scheduler(self.store).open() as scheduler:
                run = self.submit(scheduler, plan)
                self.settled(scheduler, run)
                self.assertEqual(self.store.run(run).state, RunState.BLOCKED)
                self.assertIsNone(self.store.device_job(run, "board1").transaction)
            process.terminate()
            process.wait(3)
            process = peer(uid.decode())
            with executor.scheduler(self.store).open() as scheduler:
                run = self.submit(scheduler, plan, key="verified")
                self.settled(scheduler, run)
                self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
                self.assertEqual(self.store.device_job(run, "board1").transaction, 1)
        finally:
            process.terminate()
            process.wait(3)

    @contextmanager
    def persistent_peer(self):
        """Keep the C device alive while successive Host sessions reconnect."""
        endpoint = Station(self.config, NATIVE).endpoints["board1"]
        with endpoint.connect(NATIVE) as active, patch.object(
                Endpoint, "connect", lambda *args: nullcontext(Client(active.transport))):
            yield

    def test_reset_ack_loss_resumes_by_observing_original_job(self):
        executor, images = self.fixture()
        original = Client.reboot
        resets = []

        def lost_reply(client, transaction):
            resets.append(transaction)
            original(client, transaction)
            raise EOFError("lost reboot reply")

        with self.persistent_peer(), executor.scheduler(self.store).open() as scheduler, patch.object(
                Client, "reboot", lost_reply):
            run = self.submit(scheduler, executor.plan(images))
            self.settled(scheduler, run)
            self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
        self.assertEqual(resets, [1])
        self.assertEqual([e.kind for e in self.store.events(run)].count("reset_intent"), 1)

    def test_reset_intent_before_send_blocks_retry_and_retains_ownership(self):
        executor, images = self.fixture()
        with self.persistent_peer(), executor.scheduler(self.store).open() as scheduler, patch.object(
                Client, "reboot", side_effect=EOFError("interrupted before send")) as reboot:
            run = self.submit(scheduler, executor.plan(images))
            self.settled(scheduler, run)
            self.assertEqual(self.store.run(run).state, RunState.BLOCKED)
            self.assertEqual(reboot.call_count, 1)
        events = self.store.events(run)
        self.assertTrue(any(e.payload.get("reason") == "reset_delivery_uncertain" for e in events))
        self.assertFalse(any(e.kind == "device_verified" for e in events))
        with self.store._connection() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM device_owners").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM hazards").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM leases").fetchone()[0], 0)
        competing = NativeDeviceExecutor("other-project", self.workspace, self.config, NATIVE, revision=1)
        with competing.scheduler(self.store).open() as scheduler:
            second = self.submit(scheduler, competing.plan(images), key="competing-project")
            scheduler.step()
            self.assertEqual(self.store.task_states(second)["board1/admit"], TaskState.WAITING_RESOURCE)
            self.assertTrue(any(b["reason"] == "transaction" for e in self.store.events(second)
                                for b in e.payload.get("blockers", [])))

    def test_independent_native_devices_prepare_in_parallel_and_exclude_legacy_writer(self):
        executor, images = self.fixture(count=2)
        plan = executor.plan(images)
        barrier = Barrier(2)
        original = Client.prepare

        def prepare(client, path, transaction):
            # One active worker would time out here before starting the other.
            barrier.wait(timeout=5)
            return original(client, path, transaction)

        with executor.scheduler(self.store, workers=2).open() as scheduler, patch.object(Client, "prepare", prepare):
            with self.assertRaisesRegex(Rejected, "BUSY"):
                with Station(self.config, NATIVE).write_session("board1"):
                    self.fail("legacy writer overlaps the staged host")
            run = self.submit(scheduler, plan)
            self.settled(scheduler, run)
            self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
        self.assertEqual({self.store.device_job(run, key).transaction for key in images}, {1})
        with self.store._connection() as db:
            self.assertFalse(db.execute("SELECT * FROM device_owners").fetchall())
            self.assertFalse(db.execute("SELECT * FROM hazards").fetchall())

    def test_disconnect_after_begin_and_activate_reuses_observed_transaction(self):
        executor, images = self.fixture()
        original_begin, original_activate = Client.begin, Client.activate
        commands = []

        def lose_first(fn, kind):
            def invoke(client, *args):
                commands.append((kind, args[0]))
                fn(client, *args)
                if commands.count((kind, args[0])) == 1:
                    raise EOFError("lost response")
            return invoke

        with self.persistent_peer(), executor.scheduler(self.store).open() as scheduler, patch.object(
                Client, "begin", lose_first(original_begin, "begin")), patch.object(
                Client, "activate", lose_first(original_activate, "activate")):
            run = self.submit(scheduler, executor.plan(images))
            self.settled(scheduler, run)
            self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
        # Client.prepare may replay BEGIN idempotently for the same transaction.
        self.assertEqual(commands, [("begin", 1), ("begin", 1), ("activate", 1)])

    def test_changed_binding_blocks_before_first_write(self):
        executor, images = self.fixture()
        plan = executor.plan(images)
        raw = json.loads(self.config.read_text())
        raw["endpoints"]["board1"]["address"] = "different.nor"
        self.config.write_text(json.dumps(raw))
        with executor.scheduler(self.store).open() as scheduler, patch.object(Client, "begin") as begin:
            run = self.submit(scheduler, plan)
            self.settled(scheduler, run)
            self.assertEqual(self.store.run(run).state, RunState.BLOCKED)
            self.assertFalse(begin.called)
        self.assertFalse((self.path / "different.nor").exists())

    def test_new_coordinator_finishes_prepared_device_without_new_begin(self):
        executor, images = self.fixture()
        with executor.scheduler(self.store).open() as scheduler:
            run = self.submit(scheduler, executor.plan(images))
            scheduler.pause_task(run, "board1/activate")
            self.until(scheduler, run, lambda states: states["board1/prepare"] == TaskState.SUCCEEDED)
        with Station(self.config, NATIVE).session("board1") as client:
            self.assertEqual(client.status()["phase"], "READY")
        with executor.scheduler(self.store).open() as new, patch.object(Client, "begin") as begin:
            new.attach(run)
            new.resume_task(run, "board1/activate")
            self.settled(new, run)
            self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
            self.assertFalse(begin.called)
        self.assertEqual(self.store.device_job(run, "board1").transaction, 1)

    def test_real_host_exit_after_activate_keeps_intent_and_releases_only_temporary_resources(self):
        executor, images = self.fixture()
        worker = """
import json, os, sys
from pathlib import Path
from uff_host.deployment.executor import NativeDeviceExecutor
from uff_host.deployment.models import Approval
from uff_host.persistence.station import StationStore
from uff_host.runtime import RuntimeStore
from uff_host.update import Client

root, native, raw = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
store = StationStore(root / "station.db", "native-station", clock=lambda: 100)
executor = NativeDeviceExecutor("project", RuntimeStore(root / "workspace"),
                                root / "station.json", native, revision=1)
plan = executor.plan(json.loads(raw))
original = Client.activate
def crash(client, transaction):
    original(client, transaction)
    os._exit(39)
Client.activate = crash
with executor.scheduler(store).open() as scheduler:
    approval = Approval(plan.digest, plan.station_revision, "operator", (), 10000)
    run = scheduler.submit(plan, approval, "crash")
    (root / "run-id").write_text(run.id)
    scheduler.start(run.id)
    while True:
        scheduler.step()
        scheduler._write_journal(timeout=0.02)
"""
        result = subprocess.run([sys.executable, "-c", worker, str(self.path), NATIVE, json.dumps(images)],
                                capture_output=True, timeout=20)
        self.assertEqual(result.returncode, 39, result.stderr.decode())
        run = (self.path / "run-id").read_text()
        self.assertEqual(self.store.task_states(run)["board1/activate"], TaskState.RUNNING)
        with executor.scheduler(self.store).open() as scheduler, patch.object(Client, "activate") as activate:
            scheduler.attach(run)
            self.assertEqual(self.store.task_states(run)["board1/activate"], TaskState.RECOVERING)
            scheduler.resume_task(run, "board1/activate", evidence="re-observe Native transaction")
            self.settled(scheduler, run)
            self.assertFalse(activate.called)
        self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
        self.assertEqual(self.store.device_job(run, "board1").transaction, 1)
        self.assertEqual([e.kind for e in self.store.events(run)].count("activate_intent"), 1)
