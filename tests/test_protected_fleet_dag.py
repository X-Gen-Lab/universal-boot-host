"""Exercise signed Protected Fleet DAGs with the C Native device."""

import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier
from time import monotonic
import unittest
from unittest.mock import patch

import uff_image
from uff_tools.api import build_release, verify_release

from uff_host.api import Rejected, Station
from uff_host.deployment.fleet import NativeFleetExecutor
from uff_host.deployment.interlock import NativeInterlock
from uff_host.deployment.models import Approval, RunState, TaskState
from uff_host.deployment.scheduler import TaskBlocked
from uff_host.persistence.station import StationStore
from uff_host.runtime import RuntimeStore
from uff_host.update import Client

NATIVE = os.environ.get("UFF_NATIVE_TEST_BINARY")


@unittest.skipUnless(NATIVE, "set UFF_NATIVE_TEST_BINARY to exercise the staged fleet")
class ProtectedFleetTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.clock = 100
        self.workspace = RuntimeStore(self.root / "project")
        self.store = StationStore(self.root / "station.db", "cell", clock=lambda: self.clock)
        self.policy = self.root / "policy.json"
        self.config = self.root / "station.json"
        self.marker = self.root / "native-hold.json"
        self.private = self.root / "dev.pem"
        uff_image.keygen(self.private, self.root / "dev.sec1")
        key = {"1": {"public": "dev.sec1", "revoked": False}}
        targets, endpoints = {}, {}
        for component, name in enumerate(("drive", "power"), 1):
            targets[name] = dict(vendor_id=1, product_id=1, component_id=component, keys=key)
            endpoints[name] = dict(kind="native", address=f"{name}.nor", options={
                "public": "dev.sec1", "component": component, "strategy": "copy", "self_test": "pass",
            })
            image = uff_image.pack_image(self.private, bytes(range(256)) * (35 + component),
                                         vendor=1, product=1, component=component, key_id=1,
                                         version="1.2.0", counter=7, link_address=(1 << 64) - 1)
            (self.root / f"{name}.ufi").write_bytes(image)
        self.policy.write_text(json.dumps(dict(fleet="bench", release_keys=key, targets=targets)))
        self.config.write_text(json.dumps(dict(instance="cell", policy=self.policy.name, endpoints=endpoints)))
        self.executor = self.open_executor()
        self.release = self.build_release(1)

    def open_executor(self, project="project", store_workspace=None):
        return NativeFleetExecutor(project, store_workspace or self.workspace, self.config, NATIVE, revision=1,
                                   interlock=NativeInterlock(self.marker))

    def build_release(self, sequence, names=("drive", "power"), workspace=None):
        spec = self.root / "release.json"
        spec.write_text(json.dumps(dict(fleet="bench", version="1.2.0", sequence=sequence, components=[
            {"name": name, "image": f"{name}.ufi",
             "requires": {"power": ">=1.2.0"} if name == "drive" and "power" in names else {}}
            for name in names
        ])))
        output = self.root / f"release-{sequence}.ufr"
        build_release(spec, self.policy, 1, self.private, output)
        return (workspace or self.workspace).import_file(
            output, validate_release=lambda path: verify_release(path, self.policy))

    @staticmethod
    def submit(scheduler, plan, key="fleet"):
        approval = Approval(plan.digest, plan.station_revision, "operator", plan.permissions, 10000)
        run = scheduler.submit(plan, approval, key)
        scheduler.start(run.id)
        return run.id

    def until(self, scheduler, run, condition):
        end = monotonic() + 20
        while monotonic() < end:
            scheduler.step()
            tasks = self.store.task_states(run)
            if condition(tasks):
                return
            scheduler._write_journal(timeout=0.015)
            if not scheduler.active and TaskState.WAITING_DEVICE in tasks.values():
                self.clock += 1
        self.fail(f"run did not settle: {self.store.task_states(run)}")

    def settled(self, scheduler, run):
        self.until(scheduler, run, lambda _: self.store.run(run).state in {
            RunState.COMPLETED, RunState.FAILED, RunState.FAILED_HELD, RunState.BLOCKED})

    def test_site_pty_fleet_preserves_uid_power_hold_and_final_group_readback(self):
        self.site_fleet(lose_feedback=False)

    def test_site_pty_fleet_holds_on_after_confirm_feedback_loss(self):
        self.site_fleet(lose_feedback=True)

    def site_fleet(self, *, lose_feedback):
        import tty
        from types import SimpleNamespace
        from uff_host.deployment.fleet import ProtectedFleetExecutor
        from uff_host.deployment.site import SiteDeviceExecutor, SiteObservation

        station = json.loads(self.config.read_text())
        for i, name in enumerate(("drive", "power"), 1):
            master, slave = os.openpty()
            self.addCleanup(os.close, slave)
            self.addCleanup(os.close, master)
            tty.setraw(slave)
            peer = subprocess.Popen([NATIVE, "--flash", str(self.root / (name + ".nor")),
                "--public-key", str(self.root / "dev.sec1"), "--component", str(i), "--fixture-uid", name,
                "--self-test", "pass", "--maintenance"], stdin=master, stdout=master)
            self.addCleanup(peer.wait, 5)
            self.addCleanup(peer.terminate)
            station["endpoints"][name] = dict(kind="serial", address=os.ttyname(slave), options=dict(
                expected_uid=name.encode().hex(), power_domain="main", safety_domain="motion", power_effect="stable"))
        self.config.write_text(json.dumps(station))
        class Controller:
            binding = "synthetic-controller"
            mark = None
            def observe(self):
                return self.mark
            def hold(self, desired, prior):
                if prior != self.mark:
                    raise AssertionError("unexpected interlock state")
                self.mark = desired
            release = hold

        controller = Controller()
        def feedback(station_id, uid, power, safety):
            lost = lose_feedback and getattr(controller, "releasing", False)
            return SiteObservation(station_id, uid, power, safety, not lost, controller.mark["phase"] == "held",
                                   9, 11, "a" * 64)
        provider = SimpleNamespace(qualification_digest="b" * 64, admit=lambda *args: "b" * 64,
                                   station_database=self.store.path, observe=feedback)
        def admit(plan, op):
            controller.releasing = op == "release"
            return provider.qualification_digest
        provider.admit = admit
        engine = SiteDeviceExecutor("project", self.workspace, self.config, revision=1, provider=provider, clock=lambda: 10)
        fleet = ProtectedFleetExecutor(engine, controller)
        plan = fleet.plan(self.release)
        self.assertEqual([r.id for r in plan.resources].count("power/main"), 1)
        self.assertTrue(all(j.device_id.startswith("uid/") for j in plan.jobs))
        with fleet.scheduler(self.store).open() as scheduler:
            run = self.submit(scheduler, plan)
            self.settled(scheduler, run)
        if lose_feedback:
            self.assertIn(self.store.run(run).state, {RunState.BLOCKED, RunState.FAILED_HELD})
            self.assertEqual(controller.mark["phase"], "held")
            self.assertFalse(any(e.kind == "fleet_released" for e in self.store.events(run)))
            return
        self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
        self.assertEqual(controller.mark["phase"], "released")
        events = self.store.events(run)
        self.assertEqual({e.job_id for e in events if e.kind == "device_verified"}, {"power", "drive"})
        self.assertTrue(any(e.kind == "station_feedback" for e in events))

    def test_cohort_admission_parallel_prepare_signed_order_and_release_evidence(self):
        plan = self.executor.plan(self.release)
        self.assertEqual(plan.release_order, ("power", "drive"))
        barrier = Barrier(2)
        original = Client.prepare

        def prepare(client, *args):
            barrier.wait(5)
            return original(client, *args)

        with self.executor.scheduler(self.store, workers=2).open() as scheduler, patch.object(Client, "prepare", prepare):
            run = self.submit(scheduler, plan)
            self.settled(scheduler, run)
        self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
        events = self.store.events(run)
        kinds = [entry.kind for entry in events]
        prepare_finished = [i for i, e in enumerate(events) if e.task_id in {"drive/prepare", "power/prepare"}
                            and e.payload.get("to") == TaskState.SUCCEEDED]
        admits = [i for i, e in enumerate(events) if e.task_id in {"drive/admit", "power/admit"}
                  and e.payload.get("to") == TaskState.SUCCEEDED]
        self.assertEqual(len(prepare_finished), 2)
        self.assertEqual(len(admits), 2)
        self.assertLess(max(admits), kinds.index("prepare_intent"))
        self.assertLess(max(prepare_finished), kinds.index("activate_intent"))
        self.assertEqual([e.job_id for e in events if e.kind == "activate_intent"], ["power", "drive"])
        self.assertLess(next(i for i, e in enumerate(events) if e.kind == "device_verified" and e.job_id == "power"),
                        next(i for i, e in enumerate(events) if e.kind == "activate_intent" and e.job_id == "drive"))
        self.assertEqual(set(next(e for e in events if e.kind == "fleet_release_intent").payload["members"]),
                         {"drive", "power"})
        self.assertEqual(self.executor.interlock.observe()["phase"], "released")
        with self.store._connection() as db:
            self.assertFalse(db.execute("SELECT * FROM device_owners").fetchall())
            self.assertFalse(db.execute("SELECT * FROM hazards").fetchall())

    def test_direct_device_and_altered_dag_block_before_writes(self):
        from dataclasses import replace
        config = json.loads(self.config.read_text())
        config["endpoints"]["power"]["options"]["strategy"] = "direct"
        self.config.write_text(json.dumps(config))
        with self.assertRaisesRegex(TaskBlocked, "cannot safely prepare"):
            self.executor.plan(self.release)
        config["endpoints"]["power"]["options"]["strategy"] = "copy"
        self.config.write_text(json.dumps(config))
        plan = self.executor.plan(self.release)
        unsafe = replace(plan, tasks=tuple(replace(t, dependencies=()) if t.id == "power/activate" else t
                                           for t in plan.tasks))
        with self.executor.scheduler(self.store).open() as scheduler, patch.object(Client, "begin") as begin:
            run = self.submit(scheduler, unsafe)
            self.settled(scheduler, run)
            self.assertFalse(begin.called)
        self.assertEqual(self.store.run(run).state, RunState.BLOCKED)
        self.assertIsNone(self.executor.interlock.observe())

    def test_prepare_failure_keeps_fleet_held_and_blocks_activation(self):
        plan = self.executor.plan(self.release)
        original = Client.prepare

        def prepare(client, path, transaction):
            if client.device_info()["component_id"] == 1:
                raise RuntimeError("injected prepare fault")
            return original(client, path, transaction)

        with self.executor.scheduler(self.store).open() as scheduler, patch.object(
                Client, "prepare", prepare), patch.object(Client, "activate") as activate:
            run = self.submit(scheduler, plan)
            self.settled(scheduler, run)
            self.assertFalse(activate.called)
        self.assertEqual(self.store.run(run).state, RunState.FAILED_HELD)
        self.assertEqual(self.executor.interlock.observe()["phase"], "held")
        with self.store._connection() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM device_owners").fetchone()[0], 2)

    def test_release_ack_loss_rechecks_and_never_releases_twice(self):
        plan = self.executor.plan(self.release)
        original = NativeInterlock.release

        def lost(self, desired, held):
            original(self, desired, held)
            raise EOFError("release reply lost")

        with self.executor.scheduler(self.store).open() as scheduler, patch.object(
                NativeInterlock, "release", autospec=True, side_effect=lost) as release:
            run = self.submit(scheduler, plan)
            self.settled(scheduler, run)
            self.assertEqual(release.call_count, 1)
        self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
        kinds = [e.kind for e in self.store.events(run)]
        self.assertEqual(kinds.count("fleet_release_intent"), 1)
        self.assertEqual(kinds.count("fleet_released"), 1)

    def test_replay_and_old_writers_are_fenced_across_projects_and_stores(self):
        plan = self.executor.plan(self.release)
        foreign_workspace = RuntimeStore(self.root / "other")
        foreign = self.open_executor("other", foreign_workspace)
        same = foreign_workspace.import_file(self.workspace.path(self.release, "ufr"), "release.ufr",
                                             validate_release=lambda _: None)
        with self.executor.scheduler(self.store).open() as scheduler:
            first = self.submit(scheduler, plan)
            self.settled(scheduler, first)
            self.assertEqual(self.store.run(first).state, RunState.COMPLETED)
        with foreign.scheduler(self.store).open() as scheduler:
            replay = self.submit(scheduler, foreign.plan(same), key="replay")
            self.settled(scheduler, replay)
        self.assertEqual(self.store.run(replay).state, RunState.BLOCKED)
        self.assertTrue(any("replay" in e.payload.get("reason", "") for e in self.store.events(replay)))
        station = Station(self.config, NATIVE)
        with self.assertRaisesRegex(Rejected, "FLEET_MANAGED"):
            with station.write_session("drive"):
                self.fail("legacy writer bypassed the persistent fence")
        with self.assertRaisesRegex(TaskBlocked, "another or missing Station Store"):
            different = StationStore(self.root / "other.db", "cell")
            with foreign.scheduler(different).open():
                self.fail("a different station store bypassed the persistent fence")

    def test_authorized_quiescent_supersession_keeps_the_interlock_held(self):
        plan = self.executor.plan(self.release)
        with self.executor.scheduler(self.store).open() as scheduler, patch.object(
                self.executor, "_release", side_effect=RuntimeError("final operation failed")):
            old = self.submit(scheduler, plan)
            self.settled(scheduler, old)
        self.assertEqual(self.store.run(old).state, RunState.FAILED_HELD)
        self.assertEqual(self.executor.interlock.observe()["run"], old)
        newer = self.build_release(2)
        with self.executor.scheduler(self.store).open() as scheduler:
            denied = self.submit(scheduler, self.executor.plan(newer), key="denied")
            self.settled(scheduler, denied)
        self.assertEqual(self.store.run(denied).state, RunState.BLOCKED)
        self.assertEqual(self.executor.interlock.observe()["run"], old)
        with self.executor.scheduler(self.store).open() as scheduler:
            new = self.submit(scheduler, self.executor.plan(newer, replace_held=True), key="supersession")
            self.settled(scheduler, new)
        self.assertEqual(self.store.run(new).state, RunState.COMPLETED)
        self.assertEqual(self.executor.release_state(self.store, old), "SUPERSEDED")
        self.assertEqual(self.executor.interlock.observe()["run"], new)

    def test_loss_of_hold_blocks_first_prepare(self):
        plan = self.executor.plan(self.release)
        with self.executor.scheduler(self.store, workers=2).open() as scheduler, patch.object(Client, "begin") as begin:
            run = self.submit(scheduler, plan)
            self.until(scheduler, run, lambda states: all(
                states[f"{member}/admit"] == TaskState.SUCCEEDED for member in plan.release_order))
            self.marker.unlink()
            self.settled(scheduler, run)
            self.assertFalse(begin.called)
        self.assertEqual(self.executor.release_state(self.store, run), "HELD")
        self.assertEqual(self.store.run(run).state, RunState.BLOCKED)

    def test_interrupted_activation_and_release_recover_by_observing_original_run(self):
        plan = self.executor.plan(self.release)
        worker = """
import os, sys
from pathlib import Path
from uff_host.deployment.fleet import NativeFleetExecutor
from uff_host.deployment.interlock import NativeInterlock
from uff_host.deployment.models import Approval
from uff_host.persistence.station import StationStore
from uff_host.runtime import RuntimeStore
from uff_host.update import Client

root, native, digest, cut = Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
store = StationStore(root / "station.db", "cell", clock=lambda: 100)
executor = NativeFleetExecutor("project", RuntimeStore(root / "project"), root / "station.json", native,
                               revision=1, interlock=NativeInterlock(root / "native-hold.json"))
run_file = root / "run-id"
if cut == "activate":
    original = Client.activate
    def exit_after_activate(client, transaction):
        original(client, transaction)
        os._exit(41)
    Client.activate = exit_after_activate
else:
    original = NativeInterlock.release
    def exit_after_release(interlock, current, expected):
        original(interlock, current, expected)
        os._exit(42)
    NativeInterlock.release = exit_after_release
with executor.scheduler(store).open() as scheduler:
    if cut == "activate":
        plan = executor.plan(digest)
        approval = Approval(plan.digest, plan.station_revision, "op", (), 10000)
        run_id = scheduler.submit(plan, approval, "crash").id
        run_file.write_text(run_id)
        scheduler.start(run_id)
    else:
        run_id = run_file.read_text()
        scheduler.attach(run_id)
        scheduler.resume_task(run_id, "power/activate", evidence="reobserve original Native device")
    while True:
        scheduler.step()
        scheduler._write_journal(timeout=0.01)
"""
        self.assertEqual(plan.release_order[0], "power")
        for cut, code in (("activate", 41), ("release", 42)):
            child = subprocess.run([sys.executable, "-c", worker, str(self.root), NATIVE, self.release, cut],
                                   capture_output=True, timeout=20)
            self.assertEqual(child.returncode, code, child.stderr.decode())
            run = (self.root / "run-id").read_text()
            if cut == "activate":
                self.assertEqual(self.executor.interlock.observe()["phase"], "held")
                self.assertEqual(self.store.task_states(run)["drive/activate"], TaskState.PENDING)
        self.assertEqual(self.executor.release_state(self.store, run), "UNLOCKING")
        self.assertEqual(self.executor.interlock.observe()["phase"], "released")
        with self.executor.scheduler(self.store).open() as scheduler, patch.object(NativeInterlock, "release") as release:
            scheduler.attach(run)
            self.assertEqual(self.store.task_states(run)["release"], TaskState.RECOVERING)
            scheduler.resume_task(run, "release", evidence="reobserve Native interlock and devices")
            self.settled(scheduler, run)
            self.assertFalse(release.called)
        self.assertEqual(self.store.run(run).state, RunState.COMPLETED)
        self.assertEqual({self.store.device_job(run, n).transaction for n in plan.release_order}, {1})

    def test_legacy_high_water_and_original_file_are_preserved(self):
        from uff_host.fleet import reconcile
        station = Station(self.config, NATIVE)
        legacy = dict(schema=1, fleet="bench", sequence=9, digest="0" * 64, phase="COMPLETE",
                      nodes={"drive": {"stage": "CONFIRMED", "transaction": 1}})
        station.journal.write_text(json.dumps(legacy))
        with self.executor.scheduler(self.store).open() as scheduler:
            rejected = self.submit(scheduler, self.executor.plan(self.release))
            self.settled(scheduler, rejected)
        self.assertEqual(self.store.run(rejected).state, RunState.BLOCKED)
        self.assertEqual(json.loads(station.journal.read_text()), legacy)
        with self.assertRaisesRegex(Rejected, "FLEET_MANAGED"):
            reconcile(None, station.journal, None, None)

    def test_cli_rejects_an_unapproved_graph_and_runs_the_approved_digest(self):
        from time import time
        args = [sys.executable, "-c", "from uff_host.cli import main; raise SystemExit(main())",
                "--workspace", str(self.workspace.root), "--station", str(self.config), "--native", NATIVE]
        opts = ["--project", "project", "--revision", "1", "--interlock-file", str(self.marker)]
        preview = subprocess.run(args + ["fleet-plan", self.release, *opts],
                                 capture_output=True, text=True, timeout=15)
        self.assertEqual(preview.returncode, 0, preview.stderr)
        expected = json.loads(preview.stdout)["plan_digest"]
        run = args + ["fleet-run", self.release, *opts, "--station-store", str(self.store.path),
                      "--operator", "operator", "--request-key", "cli",
                      "--approved-until", str(int(time()) + 60), "--approve-plan"]
        refused = subprocess.run(run + ["0" * 64], capture_output=True, text=True, timeout=15)
        self.assertEqual(refused.returncode, 1)
        self.assertFalse(self.marker.exists())
        valid = subprocess.run(run + [expected], capture_output=True, text=True, timeout=15)
        self.assertEqual(valid.returncode, 0, valid.stderr)
        result = json.loads(valid.stdout)
        self.assertEqual(result["state"], "completed")
        self.assertEqual(result["fleet_state"], "COMPLETE")
