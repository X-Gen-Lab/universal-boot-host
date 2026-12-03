"""Frame extraction for byte streams and fragmented CAN links."""

import struct

from .protocol import BODY_MAX, FRAME_MAX, HEADER, ProtocolError, decode


def take_frame(pending):
    """Extract one validated frame, retaining partial data and later frames."""
    while True:
        start = pending.find(b"UFF1")
        if start < 0:
            del pending[:-3]
            return None
        if start:
            del pending[:start]
        if len(pending) < HEADER.size:
            return None
        _, _, reserved, size, _ = HEADER.unpack_from(pending)
        if reserved or size > BODY_MAX:
            del pending[0]
            continue
        total = HEADER.size + size + 4
        if len(pending) < total:
            return None
        raw = bytes(pending[:total])
        try:
            decode(raw)
        except ProtocolError:
            del pending[0]
            continue
        del pending[:total]
        return raw


def _dlc_bytes(n):
    if 1 <= n <= 8:
        return n
    for size in (12, 16, 20, 24, 32, 48, 64):
        if n <= size:
            return size
    raise ProtocolError("invalid CAN DLC")


def fragments(raw, tag, mtu):
    if mtu not in (8, 64) or not 16 <= len(raw) <= FRAME_MAX:
        raise ProtocolError("invalid CAN MTU or UFF frame")
    for offset in range(0, len(raw), mtu - 4):
        chunk = raw[offset : offset + mtu - 4]
        flags = len(chunk) | (0x80 if offset + len(chunk) == len(raw) else 0)
        data = struct.pack("<BBH", tag, flags, offset) + chunk
        yield data.ljust(_dlc_bytes(len(data)), b"\0")


class CanAssembler:
    def __init__(self):
        self.tag = None
        self.buffer = bytearray()

    def feed(self, data):
        if not 5 <= len(data) <= 64 or _dlc_bytes(len(data)) != len(data):
            self.tag = None
            raise ProtocolError("invalid CAN fragment length")
        tag, flags, offset = struct.unpack_from("<BBH", data)
        size = flags & 0x3F
        if (
            not size
            or size > 60
            or flags & 0x40
            or _dlc_bytes(4 + size) != len(data)
            or any(data[4 + size :])
            or offset + size > FRAME_MAX
        ):
            self.tag = None
            raise ProtocolError("invalid CAN fragment header or padding")
        if offset == 0:
            self.buffer.clear()
            self.tag = tag
        if self.tag != tag or len(self.buffer) != offset:
            self.tag = None
            raise ProtocolError("out-of-order CAN fragment")
        self.buffer.extend(data[4 : 4 + size])
        if flags & 0x80:
            self.tag = None
            raw = bytes(self.buffer)
            decode(raw)
            return raw
        return None
