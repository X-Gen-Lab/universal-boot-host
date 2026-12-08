"""Public workstation API. A station file is selected explicitly by its operator."""

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from filelock import FileLock, Timeout
from uff_tools.api import parse_semver
from uff_release import Deployment, verify

from .deployment.recovery import observes_transaction, readback_matches
from .transport import open_client, open_serial
from .protocol import DeviceError as DeviceError, ProtocolError as ProtocolError
from .update import TransferPaused as TransferPaused


class Rejected(ValueError):
    """Stable application code, translated by each presentation layer."""


@dataclass(frozen=True)
class Endpoint:
    kind: str
    address: str
    options: dict

    def resource(self):
        if self.kind == "native" or (self.kind == "serial" and os.name != "nt"):
            return f"{self.kind}/{Path(self.address).resolve()}"
        if self.kind == "tcp":
            return f"tcp/{self.address.lower()}:{int(self.options['port'])}"
        return f"{self.kind}/{self.address.casefold()}"

    def read_uid(self, client):
        """Check an explicitly bound UID using the same open protocol session."""
        uid = client.device_uid()
        if "expected_uid" in self.options and (not uid or uid != self.options["expected_uid"]):
            raise Rejected("BINDING")
        return uid

    def connect(self, native=None):
        opt = self.options
        if self.kind == "serial":
            return open_serial(self.address, int(opt.get("baud", 115200)))
        if self.kind == "tcp":
            return open_client(tcp=(self.address, int(opt["port"])), timeout=3)
        if self.kind == "can":
            return open_client(can=(self.address, opt["tx"], opt["rx"], opt.get("mtu", 8)), timeout=3)
        if self.kind == "ble":
            return open_client(ble={"address": self.address}, timeout=5)
        if self.kind == "native" and native:
            strategy = opt.get("strategy", "copy")
            test = opt.get("self_test", "manual")
            if strategy not in {"copy", "direct", "swap", "xip"} or test not in {
                "manual",
                "pass",
                "rollback",
            }:
                raise Rejected("STATION")
            argv = [
                str(Path(native).resolve(strict=True)),
                "--flash",
                self.address,
                "--public-key",
                opt["public"],
                "--strategy",
                strategy,
                "--self-test",
                test,
                "--maintenance",
            ]
            for field in ("vendor", "product", "component", "hardware", "key-id"):
                if field in opt:
                    argv.extend(("--" + field, str(int(opt[field]))))
            return open_client(command=argv, timeout=3)
        raise Rejected("STATION")


@contextmanager
def resource_lock(resource):
    name = hashlib.sha256(resource.encode()).hexdigest()
    root = Path(tempfile.gettempdir()) / ("uff-locks-" + str(getattr(os, "getuid", lambda: "user")()))
    root.mkdir(mode=0o700, exist_ok=True)
    lock = FileLock(root / (name + ".lock"), timeout=0)
    try:
        lock.acquire()
    except Timeout as exc:
        raise Rejected("BUSY") from exc
    try:
        yield
    finally:
        lock.release()


class Station:
    def __init__(self, config, native=None):
        path = Path(config).resolve(strict=True)
        self.config_path = path
        data = json.loads(path.read_text(encoding="utf-8"))
        self.policy = (path.parent / data["policy"]).resolve()
        self.interlock = data.get("interlock")
        # Reopening a different Studio workspace must not reset fleet anti-replay state.
        self.journal = path.parent / data.get("journal", path.stem + ".fleet-journal.json")
        self.instance = data["instance"]
        if not isinstance(self.instance, str) or not self.instance:
            raise Rejected("STATION")
        self.native = native
        self.endpoints = {}
        for name, row in data["endpoints"].items():
            kind, addr = row["kind"], row["address"]
            opt = dict(row.get("options", {}))
            if kind == "native":
                addr = str((path.parent / addr).resolve())
                opt["public"] = str((path.parent / opt["public"]).resolve())
            if kind not in {"native", "tcp", "serial", "can", "ble"} or not isinstance(addr, str) or not addr:
                raise Rejected("STATION")
            self.endpoints[name] = Endpoint(kind, addr, opt)

    @contextmanager
    def write_scope(self):
        """Exclude legacy fleet or station writers for a device session or scheduler."""
        from .fleet import load_state

        with resource_lock("fleet/" + self.instance):
            reject_managed_fleet(self.journal)
            journal = load_state(self.journal)
            if journal is not None and journal.get("phase") != "COMPLETE":
                raise Rejected("FLEET_HELD")
            yield

    def require_legacy_authority(self):
        managed = {"qualification", "power_domain", "power_effect", "safety_domain"}
        if any(ep.kind != "native" and not managed.isdisjoint(ep.options) for ep in self.endpoints.values()):
            raise Rejected("STATION_PROVIDER_REQUIRED")

    @contextmanager
    def write_session(self, target):
        self.require_legacy_authority()
        with self.write_scope(), self.session(target) as client:
            endpoint = self.endpoints[target]
            if "expected_uid" in endpoint.options:
                endpoint.read_uid(client)
            yield client

    @contextmanager
    def session(self, target):
        ep = self.endpoints[target]
        with resource_lock(ep.resource()), ep.connect(self.native) as client:
            yield client


def managed_fleet_marker(journal):
    return Path(str(journal) + ".managed")


def reject_managed_fleet(journal):
    if os.path.lexists(managed_fleet_marker(journal)):
        raise Rejected("FLEET_MANAGED")


def query(client):
    return dict(identity=client.device_info(), capabilities=client.capabilities(), status=client.status())


def preflight(snapshot, fields, length):
    identity, caps, state = (snapshot[k] for k in ("identity", "capabilities", "status"))
    if any(fields[k] != identity[k] for k in ("vendor_id", "product_id", "component_id")):
        raise Rejected("TARGET")
    if not fields["hardware_min"] <= identity["hardware_revision"] <= fields["hardware_max"]:
        raise Rejected("HARDWARE")
    if parse_semver(identity["boot_version"]) < parse_semver(fields["minimum_boot"]):
        raise Rejected("BOOT")
    if fields["security_counter"] < state["security_floor"]:
        raise Rejected("COUNTER")
    if length > caps["max_image"]:
        raise Rejected("CAPACITY")
    if state["phase"] not in {"IDLE", "RECOVERY"} and state["manifest_digest"] != fields["manifest_digest"]:
        raise Rejected("CONFLICT")


def check_result(client, tid, fields):
    state = client.status()
    if not observes_transaction(state, tid, fields["manifest_digest"]):
        raise Rejected("CONFLICT")
    if state["phase"] in {"RECOVERY", "IDLE"}:
        if state["last_result"] in {"ROLLED_BACK", "ABORTED", "FAILED"}:
            return state["last_result"].lower()
        if state["phase"] == "RECOVERY":
            return "recovery"
    if state["phase"] != "IDLE" or state["last_result"] != "CONFIRMED":
        return "waiting"
    result = client.last_result()
    confirmed = client.query_image()
    if (
        result != {"transaction": tid, "result": "CONFIRMED"}
        or state["confirmed_manifest_digest"] != fields["manifest_digest"]
        or not readback_matches(confirmed, fields)
    ):
        raise Rejected("CONFIRMATION")
    return "success"


def fleet_pass(station, release, on_checkpoint=None):
    """Only the explicitly registered station can provide endpoints and an interlock."""
    from .fleet import confirmed, load_state, reconcile, validate_state

    from .deployment.legacy_owner import has_pending

    station.require_legacy_authority()
    bundle = verify(Path(release), Deployment.load(station.policy))
    argv = station.interlock
    if (
        not isinstance(argv, list)
        or not argv
        or not all(isinstance(x, str) and x for x in argv)
        or not Path(argv[0]).is_absolute()
    ):
        raise Rejected("INTERLOCK")
    addresses = set()
    for name in bundle.order:
        ep = station.endpoints[name]
        address = (ep.resource(), ep.options.get("rx") if ep.kind == "can" else None)
        if address in addresses:
            raise Rejected("STATION")
        addresses.add(address)

    def interlock(verb, fleet, digest):
        return subprocess.run([*argv, verb, fleet, digest], timeout=30, check=False).returncode == 0

    from contextlib import ExitStack

    with resource_lock("fleet/" + station.instance), ExitStack() as stack:
        reject_managed_fleet(station.journal)
        if has_pending(station, single_only=True):
            raise Rejected("PENDING_JOB")
        for resource in sorted({station.endpoints[n].resource() for n in bundle.order}):
            stack.enter_context(resource_lock(resource))

        @contextmanager
        def open_device(name):
            endpoint = station.endpoints[name]
            with endpoint.connect(station.native) as client:
                if "expected_uid" in endpoint.options:
                    endpoint.read_uid(client)
                yield client

        journal = load_state(station.journal)
        if journal and journal.get("phase") == "COMPLETE" and journal.get("digest") == bundle.digest:
            validate_state(journal, bundle)
            for name in bundle.order:
                with open_device(name) as client:
                    identity = client.device_info()
                    fields = bundle.fields[name]
                    if any(
                        identity[k] != fields[k] for k in ("vendor_id", "product_id", "component_id")
                    ) or not confirmed(client, client.status(), fields):
                        raise Rejected("CONFIRMATION")
        return reconcile(bundle, station.journal, open_device, interlock, on_checkpoint=on_checkpoint)
