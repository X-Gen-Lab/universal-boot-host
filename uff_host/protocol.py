"""UFF wire format and response identifiers."""

import binascii
import struct


HEADER = struct.Struct("<4sBBHI")
BODY_MAX = 2048
FRAME_MAX = HEADER.size + BODY_MAX + 4
PHASES = ("IDLE", "DOWNLOADING", "READY", "INSTALLING", "TRIAL", "REVERTING", "CONFIRMING", "RECOVERY")
RESULTS = ("NONE", "CONFIRMED", "ABORTED", "ROLLED_BACK", "FAILED")
STRATEGIES = ("DIRECT", "COPY", "SWAP", "XIP")
SLOTS = ("PRIMARY", "SECONDARY", "RECOVERY", "SCRATCH")
INFO, CAPS, SLOT, STATUS, BEGIN, WRITE, END, ACTIVATE, ABORT, REBOOT, RESULT, IMAGE = range(1, 13)
DEVICE_UID = 13


class ProtocolError(ValueError):
    """An invalid frame, reply or inconsistent transfer observation."""


class DeviceError(RuntimeError):
    """Device rejected a well-formed request. `status` is its signed UFF code."""

    def __init__(self, status, command):
        self.status = status
        self.command = command
        super().__init__(f"device rejected command {command} with UFF status {status}")


def frame(command: int, request_id: int, body: bytes) -> bytes:
    if len(body) > BODY_MAX:
        raise ProtocolError("frame body exceeds the UFF limit")
    raw = HEADER.pack(b"UFF1", command, 0, len(body), request_id) + body
    return raw + struct.pack("<I", binascii.crc32(raw))


def decode(raw: bytes):
    if not HEADER.size + 4 <= len(raw) <= FRAME_MAX:
        raise ProtocolError("invalid frame length")
    magic, command, reserved, size, request_id = HEADER.unpack_from(raw)
    if (
        magic != b"UFF1"
        or reserved
        or size + HEADER.size + 4 != len(raw)
        or binascii.crc32(raw[:-4]) != int.from_bytes(raw[-4:], "little")
    ):
        raise ProtocolError("invalid UFF frame header or CRC")
    return command, request_id, raw[HEADER.size : -4]
