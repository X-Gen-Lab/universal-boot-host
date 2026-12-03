"""Host-only protocol tests. No device or UFF source checkout is required."""
import binascii
from contextlib import nullcontext
import os
from pathlib import Path
import socket
import struct
import sys
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import uff_update as uff


class WireTest(unittest.TestCase):
    def test_cross_language_vector_and_crc_rejection(self):
        raw = bytes.fromhex("554646310400030044332211616263646e6d63")
        self.assertEqual(uff.frame(4, 0x11223344, b"abc"), raw)
        self.assertEqual(uff.decode(raw), (4, 0x11223344, b"abc"))
        for i in range(len(raw)):
            damaged = bytearray(raw)
            damaged[i] ^= 1
            with self.assertRaises(uff.ProtocolError):
                uff.decode(damaged)
        with self.assertRaises(uff.ProtocolError):
            uff.frame(4, 1, b"x" * (uff.BODY_MAX + 1))

    def test_can_classic_fd_length_roundtrip_and_reassembly_recovery(self):
        for mtu in (8, 64):
            for length in (0, 1, 4, 8, 16, 23, 30, 32, 43, 45, 63, 123, 2048):
                with self.subTest(mtu=mtu, length=length):
                    raw = uff.frame(4, 10, bytes(i % 255 for i in range(length)))
                    parts = list(uff.fragments(raw, 24, mtu))
                    rx = uff.CanAssembler()
                    if len(parts) > 1:
                        with self.assertRaises(uff.ProtocolError):
                            rx.feed(parts[-1])
                    for part in parts[:-1]:
                        self.assertIsNone(rx.feed(part))
                    self.assertEqual(rx.feed(parts[-1]), raw)
        data = bytearray(next(uff.fragments(uff.frame(4, 3, b"x"), 1, 64)))
        data[-1] = 0x42
        with self.assertRaises(uff.ProtocolError):
            uff.CanAssembler().feed(data)

    def test_retries_identical_request_and_does_not_resend_uncertain_reset(self):
        raw = []
        class Transport:
            def send(self, data, deadline):
                raw.append(data)
            def receive(self, deadline):
                if len(raw) == 1:
                    raise TimeoutError("lost ACK")
                cmd, sequence, _ = uff.decode(raw[-1])
                return uff.frame(cmd | 0x80, sequence, struct.pack("<i", 0))
        c = uff.Client(Transport())
        c.request(uff.END, struct.pack("<Q", 5))
        self.assertEqual(raw[0], raw[1])
        raw.clear()
        with self.assertRaises(TimeoutError):
            c.reboot(5)
        self.assertEqual(len(raw), 1)

    def test_stream_recovers_real_reply_after_crc_noise(self):
        left, right = socket.socketpair()
        with left, right:
            rd = uff.StreamTransport(left.fileno(), left.fileno())
            valid = uff.frame(0x84, 17, struct.pack("<i", -15))
            wrong = bytearray(valid)
            wrong[-1] ^= 1
            right.sendall(b"UFFU\xff" + wrong + valid + valid)
            self.assertEqual(rd.receive(time.monotonic() + 1), valid)
            self.assertEqual(rd.receive(time.monotonic() + 1), valid)

    @unittest.skipUnless(os.name == "posix", "POSIX tty")
    def test_unplugged_tty_preserves_pending_result_and_transfer_failure(self):
        for interrupted in (False, True):
            with self.subTest(interrupted=interrupted):
                master, slave = os.openpty()
                self.addCleanup(os.close, slave)
                expected = self.assertRaisesRegex(EOFError, "lost response") if interrupted else nullcontext()
                with expected, uff.open_client(tty=os.ttyname(slave)):
                    os.close(master)
                    if interrupted:
                        raise EOFError("lost response")

    def test_socketcan_structs_traverse_real_datagram_sockets(self):
        for mtu in (8, 64):
            a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
            with a, b:
                sender = uff.CanTransport(a, 0x333, 0x444, mtu)
                receiver = uff.CanTransport(b, 0x444, 0x333, mtu)
                raw = uff.frame(6, 55, b"abc123" * 42)
                deadline = time.monotonic() + 2
                sender.send(raw, deadline)
                self.assertEqual(receiver.receive(deadline), raw)

    def test_unsupported_packet_inputs_and_client_selections(self):
        with self.assertRaises(ValueError), uff.open_client():
            pass
        with self.assertRaises(ValueError), uff.open_client(command="single shell string"):
            pass
        with self.assertRaises(ValueError), uff.open_client(tcp=("localhost", 0)):
            pass
        with self.assertRaises(ValueError), uff.open_client(can=("vcan0", 1, 1, 8)):
            pass
        with self.assertRaises(ValueError):
            list(uff.fragments(b"a" * 16, 42, 12))


if __name__ == "__main__":
    unittest.main()
