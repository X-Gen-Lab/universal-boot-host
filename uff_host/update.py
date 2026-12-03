"""Resume the device-owned update transaction, including local APP confirmation."""

import errno
import hashlib
import os
from pathlib import Path
import struct

from .protocol import BEGIN, DeviceError, ProtocolError
from .session import DeviceSession


class Client(DeviceSession):
    # Optional observer is independent of Qt. The caller owns event persistence.
    on_event = None
    pause_requested = None

    def emit(self, kind, **data):
        if self.on_event is not None:
            self.on_event(kind, data)

    def status(self):
        state = super().status()
        self.emit("status", **state)
        return state

    def _download(self, payload, length, maximum, state):
        transaction = state["transaction"]
        committed, received = state["committed"], state["received"]
        if state["total"] != length or not 0 <= committed <= received <= length:
            raise ProtocolError("inconsistent device download bounds")
        # The prefix between the checkpoint and 'received' can still be volatile.
        # RC1 devices compare complete duplicate writes and report the global offsets.
        offset = committed
        payload.seek(offset)
        while offset < length:
            if self.pause_requested is not None and self.pause_requested():
                raise TransferPaused()
            boundary = received if offset < received else length
            data = payload.read(min(maximum, boundary - offset))
            if not data:
                raise ProtocolError("image changed during transfer")
            ack = self.write(transaction, offset, data)
            offset += len(data)
            received = max(offset, received)
            if ack["received"] != received or not committed <= ack["committed"] <= received:
                raise ProtocolError("inconsistent RECEIVED / COMMITTED acknowledgement")
            committed = ack["committed"]
            self.emit(
                "progress", transaction=transaction, received=received, committed=committed, total=length
            )
        if committed != length:
            raise ProtocolError("device has not committed the complete image")

    def _check_confirmed(self, state, identity):
        if (
            state["manifest_digest"] != identity
            or state["confirmed_manifest_digest"] != identity
            or self.query_image()["manifest_digest"] != identity
        ):
            raise ProtocolError("confirmed image disagrees with the requested manifest")

    def prepare(self, path, transaction=None):
        """Return READY or an already confirmed state for the requested image."""
        return self._prepare(path, transaction, resume_activation=False)

    def _prepare(self, path, transaction, *, resume_activation):
        caps = self.capabilities()
        with Path(path).open("rb") as payload:
            length = os.fstat(payload.fileno()).st_size
            header = payload.read(96)
            if len(header) != 96 or header[:8] != b"UFI1\x01\x00\x60\x00":
                raise ProtocolError("invalid UFI1 header")
            envelope_size, payload_size = struct.unpack_from("<II", header, 8)
            if (
                not 160 <= envelope_size <= 1024
                or not payload_size
                or length != envelope_size + payload_size
                or length > caps["max_image"]
            ):
                raise ProtocolError("signed image does not fit device or has inconsistent lengths")
            envelope = header + payload.read(envelope_size - len(header))
            if len(envelope) != envelope_size:
                raise ProtocolError("truncated signed envelope")
            identity = hashlib.sha256(envelope[:-64]).hexdigest()
            state = self.status()
            same_transaction = transaction in (None, state["transaction"])
            if (
                same_transaction
                and state["phase"] == "IDLE"
                and state["last_result"] == "CONFIRMED"
                and state["confirmed_manifest_digest"] == identity
            ):
                self._check_confirmed(state, identity)
                return state
            if state["phase"] in ("IDLE", "RECOVERY"):
                if (
                    resume_activation
                    and same_transaction
                    and state["manifest_digest"] == identity
                    and state["last_result"] in ("ABORTED", "ROLLED_BACK", "FAILED")
                ):
                    return state
                if transaction is None:
                    transaction = state["transaction"] + 1
            else:
                if not same_transaction or state["manifest_digest"] != identity:
                    raise DeviceError(-15, BEGIN)
                transaction = state["transaction"]
                if state["phase"] == "READY":
                    if (state["total"], state["received"], state["committed"]) != (length, length, length):
                        raise ProtocolError("READY image has an inconsistent size or checkpoint")
                    return state
                if state["phase"] != "DOWNLOADING":
                    if resume_activation:
                        return state
                    raise DeviceError(-13, BEGIN)
            self.begin(transaction, envelope)
            state = self.status()
            if (
                state["phase"] != "DOWNLOADING"
                or state["transaction"] != transaction
                or state["manifest_digest"] != identity
            ):
                raise ProtocolError("device did not admit the requested transaction")
            self._download(payload, length, caps["max_chunk"], state)
            self.end(transaction)
            state = self.status()
            if (
                state["phase"] != "READY"
                or state["transaction"] != transaction
                or state["manifest_digest"] != identity
                or (state["total"], state["received"], state["committed"]) != (length, length, length)
            ):
                raise ProtocolError("device did not commit the requested image to READY")
            return state

    def upgrade(self, path, transaction=None):
        """Resume one signed candidate through activation and observe its local confirmation."""
        state = self._prepare(path, transaction, resume_activation=True)
        tid, identity = state["transaction"], state["manifest_digest"]
        if state["phase"] in ("IDLE", "RECOVERY"):
            return dict(state, confirmed=state["last_result"] == "CONFIRMED", reset_acknowledged=False)

        def observe():
            live = self.status()
            if live["transaction"] != tid or live["manifest_digest"] != identity:
                raise ProtocolError("device transaction changed during activation")
            return live

        reset_acknowledged = False
        try:
            if state["phase"] == "READY":
                self.activate(tid)
                state = observe()
            if state["phase"] == "INSTALLING" or (state["phase"] == "TRIAL" and state["attempts"] == 0):
                self.emit("reboot_intent", transaction=tid)
                self.reboot(tid)
                reset_acknowledged = True
                state = observe()
            confirmed = state["phase"] == "IDLE" and state["last_result"] == "CONFIRMED"
            if confirmed:
                self._check_confirmed(state, identity)
        except (EOFError, OSError) as exc:
            if (
                isinstance(exc, OSError)
                and not isinstance(exc, (ConnectionError, TimeoutError))
                and exc.errno
                not in (
                    errno.EIO,
                    errno.ENXIO,
                    errno.ENODEV,
                    errno.ENETDOWN,
                    errno.ENETRESET,
                    errno.ENETUNREACH,
                    errno.EHOSTUNREACH,
                )
            ):
                raise
            # A physical device can change endpoints after either request. A later
            # invocation re-observes this transaction before deciding to act again.
            return dict(
                transaction=tid,
                manifest_digest=identity,
                phase=None,
                last_result=None,
                confirmed=False,
                reset_acknowledged=reset_acknowledged,
            )
        return dict(state, confirmed=confirmed, reset_acknowledged=reset_acknowledged)


class TransferPaused(Exception):
    """Local transfer stopped before issuing the next WRITE."""
