"""Replay real UFF1 requests against a persistent Native device, including across host processes."""
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
if (ROOT.parent / "image/uff_image.py").is_file():
    sys.path.insert(0, str(ROOT.parent / "image"))
import uff_image
import uff_update as uff

NATIVE = os.environ.get("UFF_NATIVE_TEST_BINARY")


class DropFirstReply:
    def __init__(self, transport, commands):
        self.wire = transport
        self.drop = set(commands)
        self.sent = []

    def send(self, raw, deadline):
        self.sent.append(uff.decode(raw))
        self.wire.send(raw, deadline)

    def receive(self, deadline):
        reply = self.wire.receive(deadline)
        command, _, _ = uff.decode(reply)
        request = command & 0x7f
        if request in self.drop:
            self.drop.remove(request)
            raise TimeoutError("discarded first actual device reply")
        return reply


@unittest.skipUnless(NATIVE, "set UFF_NATIVE_TEST_BINARY to run the device contract")
class NativeReconnectTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.dir = Path(temp.name)
        private = self.dir / "dev.pem"
        self.public = self.dir / "dev.pub"
        uff_image.keygen(private, self.public)
        self.image = self.dir / "candidate.ufi"
        self.raw = uff_image.pack_image(private, bytes(range(256)) * 41, vendor=1, product=1,
                                        component=1, key_id=1, version="2.3.4", counter=7,
                                        link_address=(1 << 64) - 1)
        self.image.write_bytes(self.raw)

    def device(self, app="manual"):
        return uff.open_client(command=[NATIVE, "--flash", str(self.dir / "nor.bin"),
                                        "--public-key", str(self.public), "--maintenance",
                                        "--strategy", "copy", "--self-test", app])

    def assert_pending_first_boot(self, state, transaction):
        # Native copies sectors while serving requests. An outstanding first boot
        # can be observed on either side of the INSTALLING -> TRIAL transition.
        self.assertIn(state["phase"], ("INSTALLING", "TRIAL"))
        self.assertEqual((state["attempts"], state["transaction"], state["manifest_digest"]),
                         (0, transaction, uff_image.inspect_image(self.raw)["manifest_digest"]))

    def test_replays_partial_live_sector_before_appending(self):
        with self.device() as client:
            client.begin(17, self.raw[:512])
            for offset in range(0, 4096, 1024):
                client.write(17, offset, self.raw[offset:offset + 1024])
            self.assertEqual(client.write(17, 4096, self.raw[4096:4603]),
                             {"received": 4603, "committed": 4096})
            changed = bytearray(self.raw)
            changed[4500] ^= 1
            self.image.write_bytes(changed)
            # A fresh host must present the uncommitted tail, even if the MCU stayed on.
            with self.assertRaises(uff.DeviceError) as denied:
                uff.Client(client.transport).prepare(self.image, 17)
            self.assertEqual(denied.exception.status, -15)
            self.assertEqual(client.status()["received"], 4603)
            self.image.write_bytes(self.raw)
            wire = DropFirstReply(client.transport, [])
            state = uff.Client(wire).prepare(self.image, 17)
            writes = [(struct.unpack_from("<Q", p, 8)[0], len(p) - 16)
                      for cmd, _, p in wire.sent if cmd == uff.WRITE]
            self.assertEqual(writes[:2], [(4096, 507), (4603, 1024)])
            self.assertEqual((state["phase"], state["committed"]), ("READY", len(self.raw)))

    def test_real_device_replays_lost_responses_once_per_request(self):
        commands = (uff.BEGIN, uff.WRITE, uff.END, uff.ACTIVATE)
        with self.device() as device:
            wire = DropFirstReply(device.transport, commands)
            host = uff.Client(wire)
            pending = host.upgrade(self.image, 11)
            self.assertFalse(pending["confirmed"])
            self.assertEqual((pending["phase"], pending["attempts"]), ("TRIAL", 1))
            self.assertEqual(wire.drop, set())
            for cmd in commands:
                requests = [(identity, body) for c, identity, body in wire.sent if c == cmd]
                self.assertEqual(requests[0], requests[1])
            before = len(wire.sent)
            self.assertFalse(host.upgrade(self.image, 11)["confirmed"])
            self.assertFalse({c for c, _, _ in wire.sent[before:]} & {uff.BEGIN, uff.WRITE, uff.ACTIVATE, uff.REBOOT})
            with self.assertRaises(uff.DeviceError):
                host.upgrade(self.image, 12)
            self.assertEqual(device.status()["attempts"], 1)

    def cli(self, device, *, drop_command=None, drop_offset=None):
        # Only the host process and its TCP connection are restarted. The native MCU
        # retains both its durable flash and its live partial sector between clients.
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            listener.settimeout(10)
            endpoint = "127.0.0.1:" + str(listener.getsockname()[1])
            argv = [sys.executable, "-m", "uff_update", "--tcp", endpoint, "--timeout", "3",
                    "--transaction", "71", "upgrade", str(self.image)]
            sent = []
            dropped = False
            with subprocess.Popen(argv, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
                try:
                    with listener.accept()[0] as conn:
                        stream = uff.StreamTransport(conn.fileno(), conn.fileno())
                        while True:
                            deadline = time.monotonic() + 10
                            try:
                                raw = stream.receive(deadline)
                            except EOFError:
                                break
                            cmd, _, body = uff.decode(raw)
                            offset = struct.unpack_from("<Q", body, 8)[0] if cmd == uff.WRITE else None
                            sent.append((cmd, offset))
                            device.transport.send(raw, deadline)
                            actual_reply = device.transport.receive(deadline)
                            if cmd == drop_command and offset == drop_offset:
                                dropped = True
                                break
                            stream.send(actual_reply, deadline)
                    out, err = child.communicate(timeout=15)
                finally:
                    if child.poll() is None:
                        child.kill()
            if drop_command is not None:
                self.assertTrue(dropped, (sent, err))
            return child.returncode, json.loads(out) if out else None, sent

    def test_new_host_process_reconciles_lost_write_activate_and_reboot(self):
        with self.device() as device:
            code, _, _ = self.cli(device, drop_command=uff.WRITE, drop_offset=4096)
            self.assertNotEqual(code, 0)
            self.assertEqual(device.status()["committed"], 4096)
            self.assertGreater(device.status()["received"], 4096)
            code, state, sent = self.cli(device, drop_command=uff.ACTIVATE)
            self.assertEqual(code, 3)
            self.assertFalse(state["confirmed"])
            self.assertEqual(next(off for cmd, off in sent if cmd == uff.WRITE), 4096)
            code, state, _ = self.cli(device, drop_command=uff.REBOOT)
            self.assertEqual(code, 3)
            self.assertFalse(state["confirmed"])
            code, state, sent = self.cli(device)
            self.assertEqual(code, 3)
            self.assertEqual((state["phase"], state["attempts"], state["security_floor"]),
                             ("TRIAL", 1, 0))
            self.assertFalse(set(cmd for cmd, _ in sent) & {uff.BEGIN, uff.ACTIVATE, uff.REBOOT})
        with self.device("pass") as confirmed:
            code, state, sent = self.cli(confirmed)
            self.assertEqual(code, 0)
            self.assertTrue(state["confirmed"])
            self.assertEqual((state["phase"], state["last_result"], state["security_floor"]),
                             ("IDLE", "CONFIRMED", 7))
            self.assertIn((uff.IMAGE, None), sent)

    def test_gatt_reset_write_consumed_before_backend_reports_disconnect(self):
        from test_ble import Peripheral

        with self.device() as device:
            class Bridge(Peripheral):
                async def write_gatt_char(self, char, data, response):
                    self.input.extend(data)
                    packet = uff.take_frame(self.input)
                    if packet is None:
                        return
                    command, _, _ = uff.decode(packet)
                    if command == uff.REBOOT and self.address == "permission-denied":
                        raise PermissionError("GATT characteristic access denied")
                    deadline = time.monotonic() + 3
                    device.transport.send(packet, deadline)
                    reply = device.transport.receive(deadline)
                    if command == uff.REBOOT:
                        self.events.append("remote-reset")
                        self.lost(self)  # The backend's is_connected property is still stale.
                        raise RuntimeError("characteristic vanished during reset")
                    for start in range(0, len(reply), self.mtu_size - 3):
                        self.notify_cb(self.notify, reply[start:start + self.mtu_size - 3])

                async def disconnect(self):
                    if not self.is_connected:
                        return
                    if "remote-reset" in self.events:
                        raise RuntimeError("peer has already gone")
                    await super().disconnect()

            with uff.open_client(ble={"address": "permission-denied", "factory": Bridge}, timeout=3) as host:
                with self.assertRaisesRegex(PermissionError, "characteristic access denied"):
                    host.upgrade(self.image, 19)
            self.assert_pending_first_boot(device.status(), 19)

            peer = {"address": "native-bridge", "factory": Bridge}
            with uff.open_client(ble=peer, timeout=3) as host:
                outcome = host.upgrade(self.image, 19)
                self.assertFalse(outcome["confirmed"])
                self.assertFalse(outcome["reset_acknowledged"])
            with uff.open_client(ble=peer, timeout=3) as host:
                outcome = host.upgrade(self.image, 19)
                self.assertEqual((outcome["phase"], outcome["attempts"]), ("TRIAL", 1))
                self.assertFalse(outcome["confirmed"])

    def test_failed_attempt_requires_a_fresh_transaction_for_reinstallation(self):
        with self.device() as device:
            self.assertFalse(device.upgrade(self.image, 4)["confirmed"])
        for _ in range(3):
            with self.device() as device:
                state = device.status()
        self.assertEqual(state["last_result"], "FAILED")
        with self.device() as device:
            again = device.upgrade(self.image)
            self.assertEqual((again["phase"], again["last_result"], again["transaction"]),
                             ("RECOVERY", "FAILED", 4))
            self.assertFalse(again["confirmed"])
            self.assertEqual(device.prepare(self.image, 5)["phase"], "READY")

    def test_rejects_regressing_checkpoints_and_foreign_ready_report(self):
        with self.device() as device:
            actual_write = device.write

            def regressing_ack(tid, offset, data):
                ack = actual_write(tid, offset, data)
                if offset == 4096:
                    ack["committed"] = 0
                return ack

            with patch.object(device, "write", side_effect=regressing_ack):
                with self.assertRaisesRegex(uff.ProtocolError, "COMMITTED"):
                    device.prepare(self.image, 3)
            self.assertEqual(device.status()["committed"], 4096)
            actual_status = device.status

            def foreign_ready():
                state = actual_status()
                if state["phase"] == "READY":
                    state["manifest_digest"] = "e" * 64
                return state

            with patch.object(device, "status", side_effect=foreign_ready):
                with self.assertRaises(uff.ProtocolError):
                    device.prepare(self.image, 3)
            self.assertEqual(device.status()["phase"], "READY")

    def test_rechecks_candidate_before_reset_and_confirmation(self):
        with self.device("pass") as device:
            device.prepare(self.image, 13)
            actual_status = device.status

            def switched_candidate():
                state = actual_status()
                if state["phase"] in ("INSTALLING", "TRIAL") and state["attempts"] == 0:
                    state["transaction"] += 1
                return state

            with patch.object(device, "status", side_effect=switched_candidate):
                with self.assertRaises(uff.ProtocolError):
                    device.upgrade(self.image, 13)
            self.assert_pending_first_boot(device.status(), 13)
            with patch.object(device, "query_image", return_value={"manifest_digest": "f" * 64}):
                with self.assertRaises(uff.ProtocolError):
                    device.upgrade(self.image, 13)
            self.assertTrue(device.upgrade(self.image, 13)["confirmed"])
