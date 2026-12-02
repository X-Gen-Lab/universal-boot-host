"""Coordinator crash, admission, replay and interlock contracts."""

from contextlib import nullcontext
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sibling = Path(__file__).resolve().parents[2] / "image"
if (sibling / "uff_release.py").is_file():
    sys.path.insert(0, str(sibling))

from uff_fleet import reconcile
from uff_release import Bundle, ReleaseError


class Board:
    def __init__(self, name, fields):
        self.name, self.fields = name, fields
        self.live = dict(phase="IDLE", confirmed_manifest_digest=None,
                         manifest_digest=None, transaction=0, attempts=0, security_floor=0)
        self.online = True
        self.preserve = True
        self.auto = True
        self.cut_after = None
        self.actions = []

    def device_info(self):
        if not self.online:
            raise TimeoutError("board is offline")
        return dict(self.fields, hardware_revision=1, boot_version="1.2.0")

    def capabilities(self):
        return dict(preserves_active_during_download=self.preserve, max_image=4096)

    def status(self):
        return dict(self.live)

    def query_image(self):
        return self.fields

    def cut(self, command):
        if self.cut_after == command:
            self.cut_after = None
            raise TimeoutError(f"lost {command} response")

    def prepare(self, path, transaction):
        assert Path(path).read_bytes() == self.name.encode()
        self.actions.append("prepare")
        self.live.update(phase="READY", manifest_digest=self.fields["manifest_digest"],
                         transaction=transaction)
        self.cut("prepare")

    def activate(self, transaction):
        assert transaction == self.live["transaction"]
        self.actions.append("activate")
        self.live.update(phase="TRIAL", attempts=0)
        self.cut("activate")

    def reboot(self, transaction):
        assert transaction == self.live["transaction"]
        self.actions.append("reboot")
        self.live["attempts"] += 1
        if self.auto:
            self.app_confirm()
        self.cut("reboot")

    def app_confirm(self):
        self.live.update(phase="IDLE", security_floor=self.fields["security_counter"],
                         confirmed_manifest_digest=self.fields["manifest_digest"])


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = Path(tmp.name) / "rollout"
        info = {name: dict(vendor_id=1, product_id=2, component_id=i, hardware_min=0,
                           hardware_max=2, minimum_boot="1.0.0", security_counter=4,
                           manifest_digest=f"{i:064x}", payload_digest=f"{i + 2:064x}", version="2.1.0")
                for i, name in enumerate(("power", "chassis"), 1)}
        self.bundle = Bundle({"sequence": 4, "fleet": "robot"}, {n: n.encode() for n in info},
                             info, "a" * 64, list(info))
        self.boards = {n: Board(n, f) for n, f in info.items()}
        self.events = []
        self.accept_hold = True
        self.accept_release = True

    def step(self, bundle=None, *, replace=False):
        def interlock(action, fleet, digest):
            self.events.append((action, fleet, digest))
            return self.accept_hold if action == "hold" else self.accept_release

        return reconcile(bundle or self.bundle, self.state,
                         lambda name: nullcontext(self.boards[name]), interlock,
                         replace_held=replace)

    def test_absent_interlock_or_unsafe_direct_board_prohibits_mutation(self):
        self.accept_hold = False
        with self.assertRaises(ReleaseError):
            self.step()
        self.accept_hold = True
        self.boards["chassis"].preserve = False
        with self.assertRaises(ReleaseError):
            self.step()
        self.assertTrue(all(not board.actions for board in self.boards.values()))
        self.assertFalse(any(event[0] == "release" for event in self.events))

    def test_offline_peer_is_discovered_before_first_prepare(self):
        self.boards["chassis"].online = False
        with self.assertRaises(TimeoutError):
            self.step()
        self.assertFalse(self.boards["power"].actions)
        self.boards["chassis"].online = True
        self.assertTrue(self.step())

    def test_prepare_and_activate_ack_loss_resume_same_device_transaction(self):
        power = self.boards["power"]
        power.cut_after = "prepare"
        with self.assertRaises(TimeoutError):
            self.step()
        self.assertEqual(power.actions, ["prepare"])
        power.cut_after = "activate"
        with self.assertRaises(TimeoutError):
            self.step()
        self.assertTrue(self.step())
        for device in self.boards.values():
            self.assertEqual(device.actions, ["prepare", "activate", "reboot"])

    def test_loss_of_reboot_ack_does_not_consume_another_trial(self):
        power = self.boards["power"]
        power.auto = False
        power.cut_after = "reboot"
        with self.assertRaises(TimeoutError):
            self.step()
        self.assertFalse(self.step())
        self.assertEqual(power.live["attempts"], 1)
        self.assertEqual(self.boards["chassis"].actions, ["prepare"])
        power.app_confirm()
        self.assertTrue(self.step())
        self.assertEqual(power.actions.count("reboot"), 1)

    def test_holds_on_foreign_transaction_corrupt_state_and_unlock_failure(self):
        self.boards["power"].live.update(phase="DOWNLOADING", transaction=100,
                                         manifest_digest=self.boards["power"].fields["manifest_digest"])
        with self.assertRaises(ReleaseError):
            self.step()
        self.assertFalse(self.boards["power"].actions)
        self.boards["power"].live.update(phase="IDLE", transaction=0)
        self.state.write_bytes(b'{"truncated"')
        with self.assertRaises(ReleaseError):
            self.step()
        self.assertFalse(self.boards["power"].actions)
        self.state.unlink()
        self.accept_release = False
        with self.assertRaises(ReleaseError):
            self.step()
        self.accept_release = True
        self.assertTrue(self.step())
        before = list(self.events)
        self.assertTrue(self.step())
        self.assertEqual(self.events, before)

    def test_supersession_requires_higher_sequence_all_nodes_and_quiescence(self):
        self.boards["power"].auto = False
        self.assertFalse(self.step())
        old = self.bundle
        new = Bundle(dict(old.manifest, sequence=6), old.images, old.fields, "b" * 64, old.order)
        with self.assertRaises(ReleaseError):
            self.step(new)
        with self.assertRaises(ReleaseError):
            self.step(new, replace=True)
        self.boards["power"].app_confirm()
        self.boards["chassis"].live.update(phase="IDLE", manifest_digest=None)
        self.assertTrue(self.step(new, replace=True))
        with self.assertRaises(ReleaseError):
            self.step(old)
