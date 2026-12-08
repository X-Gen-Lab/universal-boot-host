"""Request correlation, device observations and transaction RPCs."""

import secrets
import struct
import time

from .protocol import (
    ABORT,
    ACTIVATE,
    BEGIN,
    BODY_MAX,
    CAPS,
    DeviceError,
    DEVICE_UID,
    END,
    IMAGE,
    INFO,
    PHASES,
    ProtocolError,
    REBOOT,
    RESULT,
    RESULTS,
    SLOT,
    SLOTS,
    STATUS,
    STRATEGIES,
    WRITE,
    decode,
    frame,
)


def _label(values, index):
    try:
        return values[index]
    except IndexError as exc:
        raise ProtocolError(f"unknown enumeration {index}") from exc


def _digest(raw):
    return raw.hex() if any(raw) else None


class DeviceSession:
    def __init__(self, transport, timeout=10.0):
        self.transport = transport
        self.timeout = timeout
        self.request_id = secrets.randbits(32)

    def trace(self, direction, command, **fields):
        observer = getattr(self, "on_event", None)
        if observer and command != WRITE:
            observer("frame", dict(direction=direction, command=command, request=self.request_id, **fields))

    def request(self, command, body=b""):
        self.request_id = (self.request_id + 1) & 0xFFFFFFFF
        raw = frame(command, self.request_id, body)
        for attempt in range(3):
            deadline = time.monotonic() + self.timeout
            try:
                self.trace("TX", command, attempt=attempt + 1, size=len(raw))
                guard = getattr(self, "before_mutation", None)
                if guard is not None and BEGIN <= command <= REBOOT:
                    guard(command)
                self.transport.send(raw, deadline)
                while True:
                    reply, sequence, data = decode(self.transport.receive(deadline))
                    if sequence != self.request_id or reply != command | 0x80:
                        continue
                    if len(data) < 4:
                        raise ProtocolError("short device result")
                    (status,) = struct.unpack_from("<i", data)
                    self.trace("RX", command, status=status, size=len(data))
                    if status:
                        raise DeviceError(status, command)
                    return data[4:]
            except TimeoutError:
                # Reset acknowledgement may be lost after a real reset. Repeating
                # it can consume another trial, unlike a transaction replay.
                if attempt == 2 or command == REBOOT:
                    raise
        raise AssertionError("unreachable")

    def device_info(self):
        raw = self.request(INFO)
        if not 16 <= len(raw) <= 79:
            raise ProtocolError("invalid device identity")
        vendor, product, component, hardware = struct.unpack_from("<IIII", raw)
        return dict(
            vendor_id=vendor,
            product_id=product,
            component_id=component,
            hardware_revision=hardware,
            boot_version=raw[16:].decode("ascii"),
        )

    def device_uid(self):
        """Opaque board-provided identity, or None on older/unsupported boards."""
        try:
            raw = self.request(DEVICE_UID)
        except DeviceError as exc:
            if exc.status == -14:
                return None
            raise
        if not 1 <= len(raw) <= 32:
            raise ProtocolError("invalid device UID length")
        return raw.hex()

    def capabilities(self):
        strategy, flags, maximum, attempts, size = struct.unpack("<BBHIQ", self.request(CAPS))
        if flags & ~7 or not 0 < maximum <= BODY_MAX - 16 or not size:
            raise ProtocolError("invalid device capabilities")
        return dict(
            strategy=_label(STRATEGIES, strategy),
            preserves_active_during_download=bool(flags & 1),
            rollback=bool(flags & 2),
            resume=bool(flags & 4),
            max_chunk=maximum,
            max_image=size,
            max_attempts=attempts,
        )

    def slot_info(self, role):
        if isinstance(role, str):
            role = SLOTS.index(role.upper())
        data = self.request(SLOT, bytes((role,)))
        selected, writable, unit, size = struct.unpack("<BBIQ", data)
        if selected != role:
            raise ProtocolError("unexpected slot identity")
        return dict(role=_label(SLOTS, selected), writable=bool(writable), program_unit=unit, size=size)

    def status(self):
        raw = self.request(STATUS)
        if len(raw) != 116:
            raise ProtocolError("invalid transaction status length")
        phase, result, confirmed, download, attempts, floor, tid, total, received, committed, offset = (
            struct.unpack_from("<BBBBIIQQQQQ", raw)
        )
        return dict(
            phase=_label(PHASES, phase),
            last_result=_label(RESULTS, result),
            confirmed_slot=None if confirmed == 255 else _label(SLOTS, confirmed),
            download_slot=None if download == 255 else _label(SLOTS, download),
            attempts=attempts,
            security_floor=floor,
            transaction=tid,
            total=total,
            received=received,
            committed=committed,
            install_offset=offset,
            manifest_digest=_digest(raw[52:84]),
            confirmed_manifest_digest=_digest(raw[84:116]),
        )

    def last_result(self):
        outcome, tid = struct.unpack("<BQ", self.request(RESULT))
        return dict(result=_label(RESULTS, outcome), transaction=tid)

    def query_image(self):
        raw = self.request(IMAGE)
        if not 68 < len(raw) <= 131:
            raise ProtocolError("invalid confirmed image reply")
        return dict(
            security_counter=int.from_bytes(raw[:4], "little"),
            manifest_digest=raw[4:36].hex(),
            payload_digest=raw[36:68].hex(),
            version=raw[68:].decode("ascii"),
        )

    def _tid(self, transaction):
        value = self.status()["transaction"] if transaction is None else transaction
        if type(value) is not int or not 0 <= value < 1 << 64:
            raise ValueError("transaction ID is outside uint64 range")
        return struct.pack("<Q", value)

    def begin(self, transaction, envelope):
        self.request(BEGIN, self._tid(transaction) + envelope)

    def write(self, transaction, offset, data):
        raw = self.request(WRITE, self._tid(transaction) + struct.pack("<Q", offset) + data)
        received, committed = struct.unpack("<QQ", raw)
        return dict(received=received, committed=committed)

    def end(self, transaction=None):
        self.request(END, self._tid(transaction))

    def activate(self, transaction=None):
        self.request(ACTIVATE, self._tid(transaction))

    def abort(self, transaction=None):
        self.request(ABORT, self._tid(transaction))

    def reboot(self, transaction=None):
        self.request(REBOOT, self._tid(transaction))
