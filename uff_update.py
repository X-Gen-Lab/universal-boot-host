"""UFF host updater for a Native subprocess, POSIX UART or Linux SocketCAN."""
from __future__ import annotations

import argparse
import binascii
import contextlib
import errno
import hashlib
import json
import os
from pathlib import Path
import secrets
import select
import socket
import struct
import subprocess
import sys
import time


HEADER = struct.Struct("<4sBBHI")
BODY_MAX = 2048
FRAME_MAX = HEADER.size + BODY_MAX + 4
PHASES = ("IDLE", "DOWNLOADING", "READY", "INSTALLING", "TRIAL", "REVERTING",
          "CONFIRMING", "RECOVERY")
RESULTS = ("NONE", "CONFIRMED", "ABORTED", "ROLLED_BACK", "FAILED")
STRATEGIES = ("DIRECT", "COPY", "SWAP", "XIP")
SLOTS = ("PRIMARY", "SECONDARY", "RECOVERY", "SCRATCH")
INFO, CAPS, SLOT, STATUS, BEGIN, WRITE, END, ACTIVATE, ABORT, REBOOT, RESULT, IMAGE = range(1, 13)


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
    if (magic != b"UFF1" or reserved or size + HEADER.size + 4 != len(raw)
            or binascii.crc32(raw[:-4]) != int.from_bytes(raw[-4:], "little")):
        raise ProtocolError("invalid UFF frame header or CRC")
    return command, request_id, raw[HEADER.size:-4]


def wait_fd(fd, deadline, writing=False):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("UFF transport timed out")
    rd, wr, _ = select.select([] if writing else [fd], [fd] if writing else [], [], remaining)
    if not rd and not wr:
        raise TimeoutError("UFF transport timed out")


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


class StreamTransport:
    """Full-duplex byte stream. Buffered reception preserves partial frames."""

    def __init__(self, tx, rx):
        self.tx = tx
        self.rx = rx
        self.pending = bytearray()
        os.set_blocking(tx, False)
        os.set_blocking(rx, False)

    def send(self, data, deadline):
        view = memoryview(data)
        while view:
            wait_fd(self.tx, deadline, writing=True)
            try:
                n = os.write(self.tx, view)
            except BlockingIOError:
                continue
            if not n:
                raise EOFError("device closed the transmit stream")
            view = view[n:]

    def receive(self, deadline):
        while True:
            raw = take_frame(self.pending)
            if raw is not None:
                return raw
            wait_fd(self.rx, deadline)
            try:
                data = os.read(self.rx, 4096)
            except BlockingIOError:
                continue
            if not data:
                raise EOFError("device closed the receive stream")
            self.pending.extend(data)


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
        chunk = raw[offset:offset + mtu - 4]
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
        size = flags & 0x3f
        if (not size or size > 60 or flags & 0x40 or _dlc_bytes(4 + size) != len(data)
                or any(data[4 + size:]) or offset + size > FRAME_MAX):
            self.tag = None
            raise ProtocolError("invalid CAN fragment header or padding")
        if offset == 0:
            self.buffer.clear()
            self.tag = tag
        if self.tag != tag or len(self.buffer) != offset:
            self.tag = None
            raise ProtocolError("out-of-order CAN fragment")
        self.buffer.extend(data[4:4 + size])
        if flags & 0x80:
            self.tag = None
            raw = bytes(self.buffer)
            decode(raw)
            return raw
        return None


class CanTransport:
    def __init__(self, sock, tx, rx, mtu):
        self.sock, self.tx, self.rx, self.mtu = sock, tx, rx, mtu
        self.tag = secrets.randbits(8)
        self.assembler = CanAssembler()

    def send(self, raw, deadline):
        self.tag = (self.tag + 1) & 255
        for data in fragments(raw, self.tag, self.mtu):
            fmt = "=IB3x8s" if self.mtu == 8 else "=IB3x64s"
            packet = struct.pack(fmt, self.tx, len(data), data)
            while True:
                wait_fd(self.sock, deadline, writing=True)
                try:
                    if self.sock.send(packet) != len(packet):
                        raise OSError("incomplete CAN frame send")
                    break
                except BlockingIOError:
                    continue

    def receive(self, deadline):
        while True:
            wait_fd(self.sock, deadline)
            try:
                packet = self.sock.recv(72)
            except BlockingIOError:
                continue
            if len(packet) not in (16, 72):
                continue
            address, length = struct.unpack_from("=IB", packet)
            if address != self.rx or length > len(packet) - 8:
                continue
            try:
                raw = self.assembler.feed(packet[8:8 + length])
            except ProtocolError:
                continue
            if raw is not None:
                return raw


def _can_address(n):
    if not 0 <= n <= 0x1fffffff:
        raise ValueError("CAN ID outside 11-bit or 29-bit range")
    return n | (0x80000000 if n > 0x7ff else 0)


@contextlib.contextmanager
def open_client(*, command=None, tty=None, can=None, tcp=None, ble=None, timeout=10.0, baud=115200):
    """Open one selected connection; `command` is a trusted argv, never shell text.

    `tcp` is (hostname, port). `can` is (interface, tx_id, rx_id, mtu). TTY uses POSIX
    termios. SocketCAN uses an existing configured Linux CAN interface.
    """
    if sum(item is not None for item in (command, tty, can, tcp, ble)) != 1:
        raise ValueError("choose exactly one UFF transport")
    if not 0 < timeout <= 3600:
        raise ValueError("timeout must be in (0, 3600] seconds")
    if ble is not None:
        from uff_ble import open_ble_transport
        with open_ble_transport(timeout=timeout, **ble) as transport:
            yield Client(transport, timeout)
        return
    if command is not None:
        if not isinstance(command, (tuple, list)) or not command or not all(
                isinstance(a, str) and a for a in command):
            raise ValueError("stdio command must be a nonempty argv list")
        child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
        try:
            yield Client(StreamTransport(child.stdin.fileno(), child.stdout.fileno()), timeout)
        finally:
            child.stdin.close()
            child.stdout.close()
            try:
                child.wait(timeout=2)
            except subprocess.TimeoutExpired:
                child.terminate()
                try:
                    child.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
        return
    if tcp is not None:
        host, port = tcp
        if not host or not 1 <= port <= 65535:
            raise ValueError("invalid TCP endpoint")
        with socket.create_connection((host, port), timeout=timeout) as sock:
            yield Client(StreamTransport(sock.fileno(), sock.fileno()), timeout)
        return
    if tty is not None:
        import termios
        import tty as tty_settings
        speed = getattr(termios, f"B{baud}", None)
        if speed is None:
            raise ValueError("unsupported tty baud rate")
        fd = os.open(tty, os.O_RDWR | os.O_NOCTTY | os.O_NONBLOCK)
        try:
            original = termios.tcgetattr(fd)
            try:
                tty_settings.setraw(fd, termios.TCSANOW)
                state = termios.tcgetattr(fd)
                state[4] = state[5] = speed
                termios.tcsetattr(fd, termios.TCSANOW, state)
                yield Client(StreamTransport(fd, fd), timeout)
            finally:
                try:
                    termios.tcsetattr(fd, termios.TCSANOW, original)
                except termios.error as exc:
                    # A USB CDC port can disappear when the application takes over.
                    if exc.args[0] not in (errno.EIO, errno.ENODEV, errno.ENXIO):
                        raise
        except termios.error as exc:
            raise OSError(*exc.args) from exc
        finally:
            os.close(fd)
        return
    interface, tx_id, rx_id, mtu = can
    tx_id, rx_id = _can_address(tx_id), _can_address(rx_id)
    if mtu not in (8, 64) or tx_id == rx_id:
        raise ValueError("use distinct CAN IDs and MTU 8 or 64")
    with socket.socket(socket.AF_CAN, socket.SOCK_RAW, socket.CAN_RAW) as sock:
        sock.setsockopt(socket.SOL_CAN_RAW, socket.CAN_RAW_FILTER, struct.pack("=II", rx_id, 0xffffffff))
        if mtu == 64:
            sock.setsockopt(socket.SOL_CAN_RAW, socket.CAN_RAW_FD_FRAMES, 1)
        sock.bind((interface,))
        sock.setblocking(False)
        yield Client(CanTransport(sock, tx_id, rx_id, mtu), timeout)


def _label(values, index):
    try:
        return values[index]
    except IndexError as exc:
        raise ProtocolError(f"unknown enumeration {index}") from exc


def _digest(raw):
    return raw.hex() if any(raw) else None


class Client:
    def __init__(self, transport, timeout=10.0):
        self.transport = transport
        self.timeout = timeout
        self.request_id = secrets.randbits(32)

    def request(self, command, body=b""):
        self.request_id = (self.request_id + 1) & 0xffffffff
        raw = frame(command, self.request_id, body)
        for attempt in range(3):
            deadline = time.monotonic() + self.timeout
            try:
                self.transport.send(raw, deadline)
                while True:
                    reply, sequence, data = decode(self.transport.receive(deadline))
                    if sequence != self.request_id or reply != command | 0x80:
                        continue
                    if len(data) < 4:
                        raise ProtocolError("short device result")
                    status, = struct.unpack_from("<i", data)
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
        return dict(vendor_id=vendor, product_id=product, component_id=component,
                    hardware_revision=hardware, boot_version=raw[16:].decode("ascii"))

    def capabilities(self):
        strategy, flags, maximum, attempts, size = struct.unpack("<BBHIQ", self.request(CAPS))
        if flags & ~7 or not 0 < maximum <= BODY_MAX - 16 or not size:
            raise ProtocolError("invalid device capabilities")
        return dict(strategy=_label(STRATEGIES, strategy), preserves_active_during_download=bool(flags & 1),
                    rollback=bool(flags & 2), resume=bool(flags & 4), max_chunk=maximum,
                    max_image=size, max_attempts=attempts)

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
            struct.unpack_from("<BBBBIIQQQQQ", raw))
        return dict(phase=_label(PHASES, phase), last_result=_label(RESULTS, result),
                    confirmed_slot=None if confirmed == 255 else _label(SLOTS, confirmed),
                    download_slot=None if download == 255 else _label(SLOTS, download),
                    attempts=attempts, security_floor=floor, transaction=tid, total=total,
                    received=received, committed=committed, install_offset=offset,
                    manifest_digest=_digest(raw[52:84]), confirmed_manifest_digest=_digest(raw[84:116]))

    def last_result(self):
        outcome, tid = struct.unpack("<BQ", self.request(RESULT))
        return dict(result=_label(RESULTS, outcome), transaction=tid)

    def query_image(self):
        raw = self.request(IMAGE)
        if not 68 < len(raw) <= 131:
            raise ProtocolError("invalid confirmed image reply")
        return dict(security_counter=int.from_bytes(raw[:4], "little"), manifest_digest=raw[4:36].hex(),
                    payload_digest=raw[36:68].hex(), version=raw[68:].decode("ascii"))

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
        if committed != length:
            raise ProtocolError("device has not committed the complete image")

    def _check_confirmed(self, state, identity):
        if (state["manifest_digest"] != identity or state["confirmed_manifest_digest"] != identity
                or self.query_image()["manifest_digest"] != identity):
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
            if (not 160 <= envelope_size <= 1024 or not payload_size or length != envelope_size + payload_size
                    or length > caps["max_image"]):
                raise ProtocolError("signed image does not fit device or has inconsistent lengths")
            envelope = header + payload.read(envelope_size - len(header))
            if len(envelope) != envelope_size:
                raise ProtocolError("truncated signed envelope")
            identity = hashlib.sha256(envelope[:-64]).hexdigest()
            state = self.status()
            same_transaction = transaction in (None, state["transaction"])
            if (same_transaction and state["phase"] == "IDLE" and state["last_result"] == "CONFIRMED"
                    and state["confirmed_manifest_digest"] == identity):
                self._check_confirmed(state, identity)
                return state
            if state["phase"] in ("IDLE", "RECOVERY"):
                if (resume_activation and same_transaction and state["manifest_digest"] == identity
                        and state["last_result"] in ("ABORTED", "ROLLED_BACK", "FAILED")):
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
            if (state["phase"] != "DOWNLOADING" or state["transaction"] != transaction
                    or state["manifest_digest"] != identity):
                raise ProtocolError("device did not admit the requested transaction")
            self._download(payload, length, caps["max_chunk"], state)
            self.end(transaction)
            state = self.status()
            if (state["phase"] != "READY" or state["transaction"] != transaction
                    or state["manifest_digest"] != identity
                    or (state["total"], state["received"], state["committed"]) != (length, length, length)):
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
                self.reboot(tid)
                reset_acknowledged = True
                state = observe()
            confirmed = state["phase"] == "IDLE" and state["last_result"] == "CONFIRMED"
            if confirmed:
                self._check_confirmed(state, identity)
        except (EOFError, OSError) as exc:
            if (isinstance(exc, OSError) and not isinstance(exc, (ConnectionError, TimeoutError))
                    and exc.errno not in (errno.EIO, errno.ENXIO, errno.ENODEV, errno.ENETDOWN,
                                          errno.ENETRESET, errno.ENETUNREACH, errno.EHOSTUNREACH)):
                raise
            # A physical device can change endpoints after either request. A later
            # invocation re-observes this transaction before deciding to act again.
            return dict(transaction=tid, manifest_digest=identity, phase=None, last_result=None,
                        confirmed=False, reset_acknowledged=reset_acknowledged)
        return dict(state, confirmed=confirmed, reset_acknowledged=reset_acknowledged)


def host_version():
    """Return the repository SemVer, preserving prerelease and build spelling."""
    source = Path(__file__).resolve().parent
    if (source / "pyproject.toml").is_file() and (source / "VERSION").is_file():
        return (source / "VERSION").read_text(encoding="ascii").strip()
    from importlib.metadata import distribution
    dist = distribution("universal-boot-host")
    for name in dist.files or ():
        if tuple(name.parts[-3:]) == ("share", "universal-boot-host", "VERSION"):
            return Path(dist.locate_file(name)).read_text(encoding="ascii").strip()
    raise RuntimeError("the installed UFF host SemVer file is missing")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", action="version", version=host_version())
    link = parser.add_mutually_exclusive_group(required=True)
    link.add_argument("--native", help="path to the file-backed uff_native binary")
    link.add_argument("--stdio-command", help="JSON argv for a trusted local stdio device")
    link.add_argument("--tty", help="POSIX UART or USB CDC ACM device")
    link.add_argument("--tcp", help="trusted TCP endpoint HOST:PORT or [IPv6]:PORT")
    link.add_argument("--ble", help="BLE device address or platform UUID (optional bleak dependency)")
    parser.add_argument("--ble-pair", action="store_true", help="explicitly request OS BLE pairing")
    link.add_argument("--can", help="configured Linux SocketCAN interface")
    parser.add_argument("--baud", type=int, default=115200)
    parser.add_argument("--tx-id", type=lambda n: int(n, 0), default=0x601)
    parser.add_argument("--rx-id", type=lambda n: int(n, 0), default=0x581)
    parser.add_argument("--mtu", type=int, choices=(8, 64), default=8)
    parser.add_argument("--timeout", type=float, default=10.0)
    parser.add_argument("--flash", help="Native persistent NOR file")
    parser.add_argument("--public-key", help="Native trusted raw SEC1 public key")
    parser.add_argument("--maintenance", action="store_true", help="authorize Native maintenance")
    parser.add_argument("--strategy", choices=tuple(s.lower() for s in STRATEGIES), default="copy")
    parser.add_argument("--self-test", choices=("manual", "pass", "rollback"), default="manual",
                        help="Native local simulated application behavior")
    parser.add_argument("--transaction", type=lambda n: int(n, 0))
    sub = parser.add_subparsers(dest="operation", required=True)
    for op in ("info", "capabilities", "status", "result", "image", "activate", "abort", "reboot"):
        sub.add_parser(op)
    sub.add_parser("slot").add_argument("role", choices=[s.lower() for s in SLOTS])
    for op in ("prepare", "upgrade"):
        sub.add_parser(op).add_argument("image_file", type=Path)
    args = parser.parse_args(argv)
    command = endpoint = channel = None
    try:
        if args.native:
            if not args.flash or not args.public_key:
                parser.error("--native needs --flash and --public-key")
            command = [args.native, "--flash", args.flash, "--public-key", args.public_key,
                       "--strategy", args.strategy, "--self-test", args.self_test]
            if args.maintenance:
                command.append("--maintenance")
        elif args.stdio_command:
            command = json.loads(args.stdio_command)
        elif args.tcp:
            from urllib.parse import urlsplit
            uri = urlsplit("//" + args.tcp)
            if not uri.hostname or uri.port is None or uri.username or uri.path or uri.query or uri.fragment:
                raise ValueError("expected TCP HOST:PORT or [IPv6]:PORT")
            endpoint = (uri.hostname, uri.port)
        elif args.can:
            channel = args.can, args.tx_id, args.rx_id, args.mtu
        with open_client(command=command, tcp=endpoint, tty=args.tty, can=channel,
                         ble={"address": args.ble, "pair": args.ble_pair} if args.ble else None,
                         timeout=args.timeout, baud=args.baud) as client:
            op = args.operation
            if op == "slot":
                result = client.slot_info(args.role)
            elif op in ("prepare", "upgrade"):
                result = getattr(client, op)(args.image_file, args.transaction)
            elif op in ("activate", "abort", "reboot"):
                getattr(client, op)(args.transaction)
                result = {"accepted": op}
            else:
                read = {"info": client.device_info, "capabilities": client.capabilities,
                        "status": client.status, "result": client.last_result,
                        "image": client.query_image}
                result = read[op]()
        print(json.dumps(result, sort_keys=True))
        if op == "upgrade" and not result["confirmed"]:
            return 1 if result["last_result"] in ("ABORTED", "ROLLED_BACK", "FAILED") else 3
        return 0
    except (OSError, EOFError, ValueError, RuntimeError, struct.error) as exc:
        print(f"uff-update: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
