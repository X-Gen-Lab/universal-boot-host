"""Exercise the optional GATT binding without a radio or installed Bleak."""
from pathlib import Path
import struct
import sys
import time
import unittest
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import uff_ble
import uff_update


class Peripheral:
    mtu_size = 23

    def __init__(self, address, disconnected_callback, timeout):
        self.events = []
        self.lost = disconnected_callback
        self.is_connected = False
        self.notify_cb = None
        self.input = bytearray()
        self.write = SimpleNamespace(properties=["write"])
        self.notify = SimpleNamespace(properties=["notify"])
        self.services = SimpleNamespace(get_service=lambda uuid: self if uuid == uff_ble.SERVICE else None)

    def get_characteristic(self, uuid):
        return {uff_ble.WRITE: self.write, uff_ble.NOTIFY: self.notify}.get(uuid)

    async def connect(self):
        self.events.append("connect")
        self.is_connected = True

    async def pair(self):
        self.events.append("pair")

    async def start_notify(self, char, callback):
        assert char is self.notify
        self.events.append("subscribe")
        self.notify_cb = callback

    async def write_gatt_char(self, char, data, response):
        assert self.notify_cb and char is self.write and response and len(data) <= self.mtu_size - 3
        self.events.append("write")
        self.input.extend(data)
        packet = uff_update.take_frame(self.input)
        if packet is None:
            return
        cmd, tid, body = uff_update.decode(packet)
        reply = uff_update.frame(cmd | 128, tid, struct.pack("<i", 0) + body)
        for offset in range(0, len(reply), 13):
            self.notify_cb(self.notify, reply[offset:offset + 13])

    async def disconnect(self):
        self.events.append("disconnect")
        self.is_connected = False
        self.lost(self)


class GattTests(unittest.TestCase):
    def test_negotiated_mtu_subscription_pairing_and_fragmented_reply(self):
        with uff_ble.open_ble_transport("peer", factory=Peripheral, pair=True, timeout=1) as link:
            endpoint = link.client
            client = uff_update.Client(link, timeout=1)
            payload = bytes(range(240))
            self.assertEqual(client.request(4, payload), payload)
            self.assertEqual(endpoint.events[:3], ["connect", "pair", "subscribe"])
            self.assertGreater(endpoint.events.count("write"), 10)
        self.assertEqual(endpoint.events[-1], "disconnect")

    def test_disconnect_discards_partial_notification_and_new_connection_recovers(self):
        with uff_ble.open_ble_transport("peer", factory=Peripheral, timeout=1) as link:
            link.client.notify_cb(None, b"UFF1short")
            link.disconnected()
            with self.assertRaises(ConnectionError):
                link.receive(time.monotonic() + 1)
        with uff_update.open_client(ble={"address": "peer", "factory": Peripheral}, timeout=1) as client:
            self.assertEqual(client.request(12, b"fresh"), b"fresh")

    def test_timeout_and_missing_characteristic_are_explicit(self):
        with uff_ble.open_ble_transport("peer", factory=Peripheral, timeout=1) as link:
            with self.assertRaises(TimeoutError):
                link.receive(time.monotonic() + 0.01)
        class ReadOnly(Peripheral):
            def get_characteristic(self, uuid):
                return SimpleNamespace(properties=["read"])
        with self.assertRaises(uff_update.ProtocolError):
            with uff_ble.open_ble_transport("peer", factory=ReadOnly, timeout=1):
                self.fail("malformed service admitted")

    def test_oversized_notify_forces_new_link(self):
        with uff_ble.open_ble_transport("peer", factory=Peripheral, timeout=1) as link:
            link.client.notify_cb(None, bytes(21))
            with self.assertRaises(ConnectionError):
                link.send(b"x", time.monotonic() + 1)


if __name__ == "__main__":
    unittest.main()
