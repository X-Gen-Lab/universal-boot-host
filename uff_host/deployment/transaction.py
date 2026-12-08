"""Transaction identity and checkpoint rules shared by legacy and managed journals."""

from ..api import Rejected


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
