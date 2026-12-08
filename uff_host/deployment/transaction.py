"""Transaction identity and checkpoint rules shared by legacy and managed journals."""

import json
from ..api import Rejected, check_result
from .models import Evidence
from .recovery import RecoveryAction, ResetObservation, reconcile, require_transaction
from .scheduler import RetryLater, TaskBlocked, TaskResult


class DeviceTransactionEngine:
    fields = ("transaction", "phase", "manifest_digest", "confirmed_manifest_digest", "last_result")

    @classmethod
    def checkpoint(cls, status):
        return {key: status[key] for key in cls.fields}

    @classmethod
    def admit(cls, status, manifest):
        if status["phase"] not in {"IDLE", "RECOVERY"}:
            raise Rejected("PENDING_JOB")
        confirmed = (status["phase"] == "IDLE" and status["last_result"] == "CONFIRMED"
                     and status["manifest_digest"] == status["confirmed_manifest_digest"] == manifest)
        number = status["transaction"] + (0 if confirmed else 1)
        if number >= 1 << 64:
            raise Rejected("CONFLICT")
        return number, cls.checkpoint(status)

    @classmethod
    def require_original(cls, status, transaction, manifest, before):
        if status["transaction"] == transaction and status["manifest_digest"] == manifest:
            return
        if (status["phase"] in {"IDLE", "RECOVERY"} and status["transaction"] + 1 == transaction
                and before == cls.checkpoint(status)):
            return
        raise Rejected("CONFLICT")

    @staticmethod
    def advance(operation, client, journal, job, path, fields, live):
        if job.transaction is None:
            raise TaskBlocked("no durable device intent")
        before = json.loads(job.before)
        reset = ResetObservation.UNKNOWN if journal.has("reset_intent") else ResetObservation.NONE
        decision = reconcile(live, transaction=job.transaction, before=before,
                             manifest_digest=job.manifest_digest, size=path.stat().st_size, reset=reset)
        if decision.action in {RecoveryAction.BLOCK, RecoveryAction.FAILED}:
            raise TaskBlocked(decision.reason)
        if operation == "prepare":
            if decision.action in {RecoveryAction.BEGIN, RecoveryAction.CONTINUE_TRANSFER}:
                journal.intent("prepare")
                live = client.prepare(path, job.transaction)
                journal.observe("prepared", live)
                if live["phase"] != "READY":
                    raise TaskBlocked("device did not reach READY")
            elif decision.action not in {RecoveryAction.PREPARED, RecoveryAction.READBACK}:
                raise TaskBlocked("unexpected state before prepare")
            return TaskResult((Evidence.READY,))
        if operation == "activate":
            if decision.action == RecoveryAction.PREPARED:
                journal.intent("activate")
                client.activate(job.transaction)
                observed = require_transaction(client.status(), job.transaction, job.manifest_digest)
                journal.observe("activated", observed)
                if observed["phase"] not in {"INSTALLING", "TRIAL", "CONFIRMING", "IDLE"}:
                    raise TaskBlocked("device did not acknowledge activation in its state")
            elif decision.action not in {RecoveryAction.FIRST_RESET, RecoveryAction.WAIT_DEVICE,
                                        RecoveryAction.READBACK}:
                raise TaskBlocked("candidate is not ready for activation")
            return TaskResult()
        if operation == "reset":
            if decision.action == RecoveryAction.FIRST_RESET:
                journal.intent("reset", once=True)
                client.reboot(job.transaction)
                observed = require_transaction(client.status(), job.transaction, job.manifest_digest)
                journal.observe("reset_acknowledged", observed)
            elif decision.action not in {RecoveryAction.WAIT_DEVICE, RecoveryAction.READBACK}:
                raise TaskBlocked("candidate is not ready for first reset")
            return TaskResult()
        if decision.action == RecoveryAction.READBACK:
            if check_result(client, job.transaction, fields) != "success":
                return RetryLater(1)
            journal.verified(fields)
            return TaskResult((Evidence.CONFIRMED,))
        if decision.action == RecoveryAction.WAIT_DEVICE:
            return RetryLater(1)
        raise TaskBlocked("APP confirmation or reset requires reconciliation")

