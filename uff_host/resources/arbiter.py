"""Coordinate temporary claims and durable ownership in a single station domain."""

from collections import defaultdict
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
import json

from filelock import FileLock, Timeout

from ..deployment.models import Mode, Resource, ResourceClaim, encode, identifier, integer, unique
from ..persistence.migrations import StationStoreError


@dataclass(frozen=True, slots=True)
class Lease:
    id: str
    owner: str
    generation: int


@dataclass(frozen=True, slots=True)
class Blocker:
    resource_id: str
    owner: str
    reason: str


@dataclass(frozen=True, slots=True)
class Admission:
    lease: Lease | None = None
    blockers: tuple[Blocker, ...] = ()
    expired: bool = False


def _claims(raw):
    return [ResourceClaim(**claim) for claim in json.loads(raw)]


def _serialize(claims):
    return encode([asdict(claim) for claim in sorted(claims, key=lambda entry: entry.resource_id)])


class ResourceArbiter:
    """Works inside the controlling process; the OS lock guards its lifetime."""

    def __init__(self, store, *, aging_seconds=5):
        self.store = store
        self.aging_seconds = integer(aging_seconds, 1)
        self.generation = None

    @contextmanager
    def coordinate(self):
        if self.generation is not None:
            raise StationStoreError("coordinator is already active")
        lock = FileLock(str(self.store.path) + ".coordinator.lock", timeout=0, mode=0o600)
        try:
            lock.acquire()
        except Timeout as exc:
            raise StationStoreError("station coordinator already active") from exc
        try:
            with self.store._connection(write=True) as db:
                generation = db.execute("UPDATE coordinator SET generation=generation+1 RETURNING generation").fetchone()[0]
                db.execute("DELETE FROM leases")
            self.generation = generation
            yield self
        finally:
            self.generation = None
            lock.release()

    @contextmanager
    def _write(self):
        with self.store._connection(write=True) as db:
            self._verify_generation(db)
            yield db

    def _verify_generation(self, db):
        if self.generation is None or db.execute("SELECT generation FROM coordinator").fetchone()[0] != self.generation:
            raise StationStoreError("operation requires the active coordinator")

    def register(self, *resources):
        with self._write() as db:
            for resource in resources:
                if not isinstance(resource, Resource):
                    raise StationStoreError("expected Resource records")
                key = identifier(resource.id)
                integer(resource.capacity, 1)
                mode = Mode(resource.mode)
                if mode != Mode.CAPACITY and resource.capacity != 1:
                    raise StationStoreError("shared and exclusive resources have one unit")
                prior = db.execute("SELECT mode, capacity FROM resources WHERE id=?", (key,)).fetchone()
                if prior is None:
                    db.execute("INSERT INTO resources VALUES (?,?,?)", (key, mode, resource.capacity))
                elif tuple(prior) != (mode, resource.capacity):
                    raise StationStoreError("resource definition conflicts with the station registry")

    @staticmethod
    def _resources(db):
        return {row["id"]: Resource(row["id"], Mode(row["mode"]), row["capacity"])
                for row in db.execute("SELECT * FROM resources")}

    def _validate(self, resources, claims):
        if not claims or any(not isinstance(claim, ResourceClaim) for claim in claims):
            raise StationStoreError("request requires resource claims")
        normalized = []
        for key, claim in unique(claims, lambda item: identifier(item.resource_id), "claim").items():
            if key not in resources:
                raise StationStoreError(f"unregistered resource {key}")
            mode = Mode(claim.mode)
            resource = resources[key]
            integer(claim.units, 1, resource.capacity)
            if mode not in {Mode.EXCLUSIVE, resource.mode} or (mode != Mode.CAPACITY and claim.units != 1):
                raise StationStoreError("incompatible resource mode or units")
            normalized.append(replace(claim, mode=mode))
        return normalized

    def try_acquire(self, request_id, owner, claims, *, priority=0, wait_seconds=120):
        with self._write() as db:
            return self._try_acquire(db, request_id, owner, claims, priority, wait_seconds)

    def _try_acquire(self, db, request_id, owner, claims, priority, wait_seconds):
        self._verify_generation(db)
        identifier(request_id)
        identifier(owner)
        integer(priority, 0, 3)
        integer(wait_seconds, 1, 3600)
        resources = self._resources(db)
        claims = self._validate(resources, tuple(claims))
        canonical = _serialize(claims)
        leased = db.execute("SELECT * FROM leases WHERE id=?", (request_id,)).fetchone()
        if leased is not None:
            if (leased["owner"], leased["claims"]) != (owner, canonical):
                raise StationStoreError("lease id already used with different input")
            return Admission(Lease(request_id, owner, self.generation))
        now = self.store.now()
        queued = self._enqueue(db, request_id, owner, canonical, priority, wait_seconds, now)
        if queued["expires_at"] <= now:
            return Admission(expired=True)
        blockers = self._blockers(db, resources, claims, owner)
        if not blockers:
            blockers = self._reservations(db, queued, claims, now)
        if blockers:
            return Admission(blockers=tuple(blockers))
        db.execute("DELETE FROM resource_requests WHERE id=?", (request_id,))
        db.execute("INSERT INTO leases VALUES (?,?,?,?)", (request_id, owner, canonical, self.generation))
        return Admission(Lease(request_id, owner, self.generation))

    @staticmethod
    def _enqueue(db, request_id, owner, claims, priority, wait_seconds, now):
        queued = db.execute("SELECT * FROM resource_requests WHERE id=?", (request_id,)).fetchone()
        if queued is None:
            db.execute("""INSERT INTO resource_requests(id, owner, claims, priority, created_at, expires_at)
                          VALUES (?,?,?,?,?,?)""", (request_id, owner, claims, priority, now, now + wait_seconds))
            queued = db.execute("SELECT * FROM resource_requests WHERE id=?", (request_id,)).fetchone()
        elif (queued["owner"], queued["claims"], queued["priority"]) != (owner, claims, priority):
            raise StationStoreError("request id already used with different input")
        return queued

    @staticmethod
    def _blockers(db, resources, claims, owner):
        used = defaultdict(list)
        for lease in db.execute("SELECT owner, claims FROM leases ORDER BY id"):
            for claim in _claims(lease["claims"]):
                used[claim.resource_id].append((claim, lease["owner"], "lease"))
        for record in db.execute("SELECT device, owner FROM device_owners WHERE owner!=? ORDER BY device", (owner,)):
            key = record["device"]
            used[key].append((ResourceClaim(key, Mode.EXCLUSIVE), record["owner"], "transaction"))
        for record in db.execute("SELECT * FROM hazards ORDER BY resource, owner"):
            key = record["resource"]
            used[key].append((ResourceClaim(key, record["mode"]), record["owner"], "hazard"))
        blockers = []
        for claim in claims:
            held = [(prior, holder, reason) for prior, holder, reason in used[claim.resource_id]
                    if (reason, holder, prior.mode) != ("hazard", owner, claim.mode)]
            units_in_use = sum(prior.units for prior, _, _ in held)
            if claim.mode == Mode.CAPACITY and claim.units + units_in_use > resources[claim.resource_id].capacity:
                conflicting = held
            else:
                conflicting = [(prior, holder, reason) for prior, holder, reason in held
                               if Mode.EXCLUSIVE in {prior.mode, claim.mode}]
            blockers.extend(Blocker(claim.resource_id, holder, reason) for _, holder, reason in conflicting)
        return blockers

    def _reservations(self, db, queued, claims, now):
        def rank(row):
            return (row["priority"] + (now - row["created_at"]) // self.aging_seconds, -row["sequence"])

        requested = {claim.resource_id: claim.mode for claim in claims}
        blockers = []
        for ahead in db.execute("SELECT * FROM resource_requests WHERE expires_at>? AND id!=? ORDER BY sequence",
                                (now, queued["id"])):
            if rank(ahead) <= rank(queued):
                continue
            for claim in _claims(ahead["claims"]):
                if claim.resource_id in requested and (claim.mode, requested[claim.resource_id]) != (Mode.SHARED, Mode.SHARED):
                    blockers.append(Blocker(claim.resource_id, ahead["owner"], "reservation"))
        return blockers

    def release(self, lease):
        with self._write() as db:
            self._release(db, lease)

    def _release(self, db, lease):
        if lease.generation != self.generation:
            raise StationStoreError("cannot release another coordinator generation")
        removed = db.execute("DELETE FROM leases WHERE id=? AND owner=? AND generation=?",
                             (lease.id, lease.owner, lease.generation))
        if not removed.rowcount:
            raise StationStoreError("execution lease is no longer active")

    def cancel_request(self, request_id, owner):
        with self._write() as db:
            db.execute("DELETE FROM resource_requests WHERE id=? AND owner=?", (request_id, owner))

    def hold_transaction(self, lease, device, transaction=None):
        """Promote a leased device claim to ownership across attempts and process exits."""
        tid = None if transaction is None else integer(transaction, 0, (1 << 64) - 1).to_bytes(8, "big")
        with self._write() as db:
            self._hold_transaction(db, lease, device, tid)

    def _hold_transaction(self, db, lease, device, tid):
        self._require_claim(db, lease, device, Mode.EXCLUSIVE)
        prior = db.execute("SELECT owner, transaction_id FROM device_owners WHERE device=?", (device,)).fetchone()
        if prior is None:
            db.execute("INSERT INTO device_owners VALUES (?,?,?)", (device, lease.owner, tid))
        elif (prior["owner"] != lease.owner or
              (prior["transaction_id"] is not None and prior["transaction_id"] != tid)):
            raise StationStoreError("device already has a different transaction owner")
        elif tid is not None:
            db.execute("UPDATE device_owners SET transaction_id=? WHERE device=?", (tid, device))

    def clear_transaction(self, lease, device, transaction, *, evidence):
        """Called after reconciliation has established a releasable checkpoint."""
        identifier(evidence)
        tid = None if transaction is None else integer(transaction, 0, (1 << 64) - 1).to_bytes(8, "big")
        with self._write() as db:
            self._clear_transaction(db, lease, device, tid, evidence)

    def _clear_transaction(self, db, lease, device, tid, evidence):
        self._require_claim(db, lease, device, Mode.EXCLUSIVE)
        if not db.execute("""DELETE FROM device_owners
                             WHERE device=? AND owner=? AND transaction_id IS ?""",
                          (device, lease.owner, tid)).rowcount:
            raise StationStoreError("transaction ownership does not match")
        self._record_evidence(db, "transaction_cleared", lease.owner, device, evidence)

    def hold_hazard(self, lease, resource, mode):
        mode = Mode(mode)
        if mode == Mode.CAPACITY:
            raise StationStoreError("hazard reservations require shared or exclusive mode")
        with self._write() as db:
            self._hold_hazard(db, lease, resource, mode)

    def _hold_hazard(self, db, lease, resource, mode):
        self._require_claim(db, lease, resource, mode)
        prior = db.execute("SELECT mode FROM hazards WHERE resource=? AND owner=?",
                           (resource, lease.owner)).fetchone()
        if prior is None:
            db.execute("INSERT INTO hazards VALUES (?,?,?)", (resource, lease.owner, mode))
        elif prior["mode"] != mode:
            raise StationStoreError("hazard mode cannot be replaced without reconciliation")

    def clear_hazard(self, lease, resource, *, evidence):
        identifier(evidence)
        with self._write() as db:
            self._clear_hazard(db, lease, resource, evidence)

    def _clear_hazard(self, db, lease, resource, evidence):
        hold = self.store._row(db, "SELECT mode FROM hazards WHERE resource=? AND owner=?",
                               (resource, lease.owner), "hazard")
        self._require_claim(db, lease, resource, Mode(hold["mode"]))
        db.execute("DELETE FROM hazards WHERE resource=? AND owner=?", (resource, lease.owner))
        self._record_evidence(db, "hazard_cleared", lease.owner, resource, evidence)

    def _record_evidence(self, db, kind, owner, resource, evidence):
        db.execute("INSERT INTO resource_evidence(generation,kind,owner,resource,evidence) VALUES (?,?,?,?,?)",
                   (self.generation, kind, owner, resource, evidence))

    def _require_claim(self, db, lease, resource, mode):
        row = self.store._row(db, "SELECT * FROM leases WHERE id=? AND owner=? AND generation=?",
                              (lease.id, lease.owner, self.generation), "execution lease")
        if lease.generation != self.generation or not any(
                claim.resource_id == resource and claim.mode == mode for claim in _claims(row["claims"])):
            raise StationStoreError("execution lease does not cover the resource")
