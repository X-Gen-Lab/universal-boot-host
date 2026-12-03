"""Optional UFF GATT client. The device exposes a write and a notify characteristic."""
import asyncio
import concurrent.futures
import contextlib
import queue
import threading
import time

from uff_update import ProtocolError, take_frame

SERVICE = "6d71bf20-8b1f-4803-aa0b-dd15e51cd171"
WRITE = "6d71bf21-8b1f-4803-aa0b-dd15e51cd171"
NOTIFY = "6d71bf22-8b1f-4803-aa0b-dd15e51cd171"


class GattTransport:
    def __init__(self, address, factory, pair, timeout):
        self.address, self.factory, self.pair, self.timeout = address, factory, pair, timeout
        self.client = None
        self.rx = queue.Queue(maxsize=128)
        self.closed = threading.Event()
        self.buffer = bytearray()
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, name="uff-gatt", daemon=True)
        self.thread.start()

    def submit(self, coroutine, timeout):
        future = asyncio.run_coroutine_threadsafe(coroutine, self.loop)
        try:
            return future.result(timeout=max(0.001, timeout))
        except concurrent.futures.TimeoutError:
            future.cancel()
            self.disconnected()
            raise TimeoutError("GATT operation timed out; reconnect to resume") from None

    def disconnected(self, *unused):
        self.closed.set()
        try:
            self.rx.put_nowait(None)
        except queue.Full:
            pass

    def notification(self, sender, data):
        if self.closed.is_set():
            return
        if not 0 < len(data) <= self.fragment:
            self.disconnected()
            return
        try:
            self.rx.put_nowait(bytes(data))
        except queue.Full:
            self.disconnected()

    async def connect(self):
        self.client = self.factory(self.address, disconnected_callback=self.disconnected, timeout=self.timeout)
        await self.client.connect()
        if self.pair:
            await self.client.pair()
        service = self.client.services.get_service(SERVICE)
        if service is None:
            raise ProtocolError("UFF GATT service is missing")
        self.write_char = service.get_characteristic(WRITE)
        self.notify_char = service.get_characteristic(NOTIFY)
        if self.write_char is None or "write" not in self.write_char.properties:
            raise ProtocolError("UFF GATT characteristic must support write with response")
        if self.notify_char is None or not {"notify", "indicate"}.intersection(self.notify_char.properties):
            raise ProtocolError("UFF GATT response characteristic must support notifications")
        mtu = self.client.mtu_size
        if not 23 <= mtu <= 517:
            raise ProtocolError("invalid negotiated ATT MTU")
        self.fragment = min(512, mtu - 3)
        await self.client.start_notify(self.notify_char, self.notification)

    async def write(self, data):
        for i in range(0, len(data), self.fragment):
            if self.closed.is_set():
                raise ConnectionError("GATT disconnected")
            try:
                await self.client.write_gatt_char(self.write_char, data[i:i + self.fragment], response=True)
            except Exception as exc:
                # A radio backend can lose the link after delivering a complete
                # request but before returning the final GATT write response.
                if self.closed.is_set() or not self.client.is_connected:
                    self.disconnected()
                    raise ConnectionError("GATT disconnected during write; reconnect to resume") from exc
                raise

    def send(self, data, deadline):
        if self.closed.is_set():
            raise ConnectionError("GATT disconnected; reconnect to resume")
        self.submit(self.write(data), deadline - time.monotonic())

    def receive(self, deadline):
        while True:
            if self.closed.is_set():
                raise ConnectionError("GATT disconnected; reconnect to resume")
            raw = take_frame(self.buffer)
            if raw is not None:
                return raw
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("UFF GATT response timed out")
            try:
                chunk = self.rx.get(timeout=left)
            except queue.Empty:
                raise TimeoutError("UFF GATT response timed out") from None
            if chunk is None:
                raise ConnectionError("GATT disconnected")
            self.buffer.extend(chunk)

    async def disconnect(self):
        try:
            if self.client is not None and self.client.is_connected:
                try:
                    await self.client.disconnect()
                except Exception:
                    if not self.closed.is_set() and self.client.is_connected:
                        raise
        finally:
            self.disconnected()

    def close(self):
        try:
            self.submit(self.disconnect(), self.timeout)
        finally:
            self.loop.call_soon_threadsafe(self.loop.stop)
            self.thread.join()
            self.loop.close()
            self.buffer.clear()


@contextlib.contextmanager
def open_ble_transport(address, *, timeout=10.0, pair=False, factory=None):
    """Open one configured peer, retaining no partial frame across disconnects."""
    if not address:
        raise ValueError("BLE address or platform UUID is required")
    if factory is None:
        try:
            from bleak import BleakClient
        except ImportError as exc:
            raise RuntimeError("install universal-boot-host[ble] for BLE transport") from exc
        factory = BleakClient
    link = GattTransport(address, factory, pair, timeout)
    try:
        link.submit(link.connect(), timeout)
        yield link
    finally:
        link.close()
