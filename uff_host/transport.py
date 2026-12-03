"""Physical I/O and lifetime of one UFF connection."""

import contextlib
import errno
import os
import secrets
import select
import socket
import struct
import subprocess
import time

from .link import CanAssembler, fragments, take_frame
from .protocol import ProtocolError
from .update import Client


def wait_fd(fd, deadline, writing=False):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("UFF transport timed out")
    rd, wr, _ = select.select([] if writing else [fd], [fd] if writing else [], [], remaining)
    if not rd and not wr:
        raise TimeoutError("UFF transport timed out")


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
                raw = self.assembler.feed(packet[8 : 8 + length])
            except ProtocolError:
                continue
            if raw is not None:
                return raw


def _can_address(n):
    if not 0 <= n <= 0x1FFFFFFF:
        raise ValueError("CAN ID outside 11-bit or 29-bit range")
    return n | (0x80000000 if n > 0x7FF else 0)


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
        if (
            not isinstance(command, (tuple, list))
            or not command
            or not all(isinstance(a, str) and a for a in command)
        ):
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
            yield Client(SocketLink(sock), timeout)
        return
    if tty is not None and os.name == "nt":
        with open_serial(tty, baud, timeout) as client:
            yield client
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
        sock.setsockopt(socket.SOL_CAN_RAW, socket.CAN_RAW_FILTER, struct.pack("=II", rx_id, 0xFFFFFFFF))
        if mtu == 64:
            sock.setsockopt(socket.SOL_CAN_RAW, socket.CAN_RAW_FD_FRAMES, 1)
        sock.bind((interface,))
        sock.setblocking(False)
        yield Client(CanTransport(sock, tx_id, rx_id, mtu), timeout)


def remaining(deadline):
    duration = deadline - time.monotonic()
    if duration <= 0:
        raise TimeoutError("UFF transport timed out")
    return duration


class BufferedLink:
    def __init__(self, stream):
        self.stream = stream
        self.pending = bytearray()

    def receive(self, deadline):
        while True:
            raw = take_frame(self.pending)
            if raw is not None:
                return raw
            self.pending.extend(self.read(deadline))


class SocketLink(BufferedLink):
    def send(self, data, deadline):
        self.stream.settimeout(remaining(deadline))
        self.stream.sendall(data)

    def read(self, deadline):
        self.stream.settimeout(remaining(deadline))
        data = self.stream.recv(4096)
        if not data:
            raise EOFError("TCP peer closed")
        return data


class SerialLink(BufferedLink):
    def send(self, data, deadline):
        import serial

        self.stream.write_timeout = remaining(deadline)
        try:
            if self.stream.write(data) != len(data):
                raise TimeoutError("incomplete serial frame")
        except serial.SerialTimeoutException as exc:
            raise TimeoutError("serial write timed out") from exc

    def read(self, deadline):
        self.stream.timeout = remaining(deadline)
        data = self.stream.read(min(max(1, self.stream.in_waiting), 4096))
        if not data:
            raise TimeoutError("serial read timed out")
        return data


@contextlib.contextmanager
def open_serial(port, baud=115200, timeout=3.0):
    import serial

    if not 0 < timeout <= 3600:
        raise ValueError("invalid timeout")
    with serial.Serial(
        port, baud, timeout=timeout, write_timeout=timeout, exclusive=True if os.name == "posix" else None
    ) as stream:
        yield Client(SerialLink(stream), timeout)
