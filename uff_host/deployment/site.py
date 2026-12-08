"""Qualified station integration point. Providers are installed by the site operator."""

from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from time import monotonic
from typing import Protocol
import re

from uff_release import Deployment
from ..api import Station, query
from .executor import DeviceExecutor, _digest, _file_digest, _resources
from .models import DeviceRef, Mode, Resource, identifier
from .scheduler import TaskBlocked


@dataclass(frozen=True)
class SiteObservation:
    station_id: str
    uid: str
    power_domain: str
    safety_domain: str
    stable_power: bool
    motion_inhibited: bool
    sampled_at: float
    valid_until: float
    evidence_digest: str


class StationProvider(Protocol):
    """Trusted site code supplies controller observations independently of the device link."""

    qualification_digest: str
    station_database: Path

    def admit(self, plan, operation): ...
    def observe(self, station_id, uid, power_domain, safety_domain) -> SiteObservation: ...


class SiteDeviceExecutor(DeviceExecutor):
    """Independent deployments with an explicitly injected, site-qualified hardware provider."""

    planner_version = "qualified-station-1"

    def __init__(self, project_id, workspace, station_path, *, revision, provider, clock=monotonic):
        super().__init__(project_id, workspace, station_path, revision=revision)
        if not re.fullmatch("[a-f0-9]{64}", provider.qualification_digest):
            raise TaskBlocked("invalid site qualification binding")
        self.provider, self.clock = provider, clock

    def _coordinator_scope(self, store, *, independent=True):
        if store.path != Path(self.provider.station_database).resolve():
            raise TaskBlocked("station provider owns a different authoritative database")
        return super()._coordinator_scope(store, independent=independent)

    def _station(self):
        station = Station(self.station_path)
        policy = Deployment.load(station.policy)
        routes = set()
        for ep in station.endpoints.values():
            if ep.kind not in {"serial", "can"} or ep.options.get("power_effect") != "stable":
                raise TaskBlocked("site requires a qualified stable-power route")
            if not re.fullmatch(r"(?:[a-f0-9]{2}){1,32}", str(ep.options.get("expected_uid", ""))):
                raise TaskBlocked("site requires a device UID")
            identifier(ep.options["power_domain"])
            identifier(ep.options["safety_domain"])
            addresses = ({ep.options["tx"], ep.options["rx"]} if ep.kind == "can" else {None})
            identities = {(ep.resource(), addr) for addr in addresses}
            if identities & routes or (ep.kind == "can" and len(identities) != 2):
                raise TaskBlocked("conflicting station addresses")
            routes.update(identities)
        def keys(ring):
            return {k: _digest(list(policy.key(ring, int(k)))) for k, entry in ring.items() if not entry["revoked"]}
        config = _digest({"station": _file_digest(station.config_path), "policy": _file_digest(station.policy),
                          "keys": {target: keys(info["keys"]) for target, info in policy.targets.items()},
                          "release_keys": keys(policy.release_keys),
                          "qualification": self.provider.qualification_digest})
        topology = _digest({target: (ep.kind, ep.address, ep.options) for target, ep in station.endpoints.items()})
        return station, config, topology

    @staticmethod
    def channels(endpoint):
        transport, _ = _resources(endpoint)
        return transport, Resource("power/" + identifier(endpoint.options["power_domain"]), Mode.SHARED)

    def observe(self, client, endpoint):
        snapshot = query(client)
        uid = client.device_uid()
        if uid is None or uid != endpoint.options["expected_uid"]:
            raise TaskBlocked("device UID changed")
        snapshot["identity"]["uid"] = uid
        return snapshot

    @staticmethod
    def _device_ref(station, target, snapshot):
        role = DeviceExecutor._device_ref(station, target, snapshot)
        return DeviceRef(station.instance, "site", "uid/" + snapshot["identity"]["uid"], target,
                         role.hardware_revision, role.identity_digest)

    def authorize(self, plan, operation):
        # The deployment authority checks exact qualified revisions, software, route, artifact,
        # approval and allowed operation. An absent or revoked qualification fails closed.
        if self.provider.admit(plan, operation) != self.provider.qualification_digest:
            raise TaskBlocked("site qualification is absent or revoked")

    def _fresh(self, observation):
        return (isfinite(observation.sampled_at) and isfinite(observation.valid_until)
                and observation.sampled_at <= self.clock() < observation.valid_until)

    def _feedback(self, station_id, endpoint):
        opt = endpoint.options
        expected = (station_id, opt["expected_uid"], opt["power_domain"], opt["safety_domain"])
        evidence = self.provider.observe(*expected)
        if (not isinstance(evidence, SiteObservation) or
            (evidence.station_id, evidence.uid, evidence.power_domain, evidence.safety_domain) != expected
            or not self._fresh(evidence) or evidence.stable_power is not True or evidence.motion_inhibited is not True
            or not re.fullmatch("[a-f0-9]{64}", evidence.evidence_digest)):
            raise TaskBlocked("site power or independent safety feedback is unavailable")
        return evidence

    def mutation_guard(self, plan, endpoint, journal):
        def check(operation):
            self.authorize(plan, operation)
            evidence = self._feedback(plan.station_id, endpoint)
            journal.check_lease()
            journal.site_evidence(operation, evidence)
            if not self._fresh(evidence):
                raise TaskBlocked("site feedback expired before transmission")
        return check

    def verify_release(self, plan, station):
        self.authorize(plan, "release")
        samples = [self._feedback(plan.station_id, station.endpoints[role]) for role in plan.release_order]
        if not all(self._fresh(sample) for sample in samples):
            raise TaskBlocked("cohort feedback expired before release")
