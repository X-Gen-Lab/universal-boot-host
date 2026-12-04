"""Read-only recovery decisions for staged Host executors."""

from dataclasses import dataclass
from enum import StrEnum

from ..protocol import ProtocolError

IMAGE_FIELDS = ("manifest_digest", "payload_digest", "version", "security_counter")
TERMINAL_RESULT = {"ABORTED", "ROLLED_BACK", "FAILED"}


def reset_eligible(status):
    """Return the device protocol's reset predicate, without authorizing a reset."""
    return status["phase"] == "INSTALLING" or (status["phase"] == "TRIAL" and status["attempts"] == 0)


def readback_matches(image, fields):
    return all(image[name] == fields[name] for name in IMAGE_FIELDS)


def observes_transaction(status, transaction, manifest):
    return status["transaction"] == transaction and status["manifest_digest"] == manifest


class ResetObservation(StrEnum):
    NONE = "none"
    UNKNOWN = "unknown"
    FIRST_RESET_STILL_REQUIRED = "first_reset_still_required"


class RecoveryAction(StrEnum):
    BEGIN = "begin"
    CONTINUE_TRANSFER = "continue_transfer"
    PREPARED = "prepared"
    FIRST_RESET = "first_reset"
    WAIT_DEVICE = "wait_device"
    READBACK = "readback"
    FAILED = "failed"
    BLOCK = "block"


@dataclass(frozen=True, slots=True)
class RecoveryDecision:
    action: RecoveryAction
    reason: str


def reconcile(status, *, transaction, manifest_digest, before=None, size=None,
              reset=ResetObservation.UNKNOWN):
    """Classify observations without issuing a command or allocating a transaction ID.

    NONE is a durable record showing no reboot intent. FIRST_RESET_STILL_REQUIRED
    requires independent evidence that excludes prior effects or an in-flight reset.
    """
    reset = ResetObservation(reset)
    if status is None:
        return RecoveryDecision(RecoveryAction.WAIT_DEVICE, "device_unreachable")
    phase = status["phase"]
    if not observes_transaction(status, transaction, manifest_digest):
        checkpoint = ("transaction", "phase", "manifest_digest", "confirmed_manifest_digest", "last_result")
        if (phase in {"IDLE", "RECOVERY"} and before is not None
                and all(name in before and before[name] == status[name] for name in checkpoint)
                and status["transaction"] + 1 == transaction):
            return RecoveryDecision(RecoveryAction.BEGIN, "original_checkpoint")
        return RecoveryDecision(RecoveryAction.BLOCK, "transaction_or_manifest_changed")
    if phase == "DOWNLOADING":
        sane_offsets = 0 <= status["committed"] <= status["received"] <= status["total"]
        if not sane_offsets or size is None or status["total"] != size:
            return RecoveryDecision(RecoveryAction.BLOCK, "download_checkpoint_inconsistent")
        return RecoveryDecision(RecoveryAction.CONTINUE_TRANSFER, "committed_checkpoint")
    if phase == "READY":
        if size is None or (status["total"], status["received"], status["committed"]) != (size, size, size):
            return RecoveryDecision(RecoveryAction.BLOCK, "prepared_length_inconsistent")
        return RecoveryDecision(RecoveryAction.PREPARED, "candidate_is_ready")
    if phase == "IDLE" and status["last_result"] == "CONFIRMED":
        if status["confirmed_manifest_digest"] != manifest_digest:
            return RecoveryDecision(RecoveryAction.BLOCK, "confirmed_manifest_changed")
        return RecoveryDecision(RecoveryAction.READBACK, "app_reported_confirmation")
    if phase in {"IDLE", "RECOVERY"} and status["last_result"] in TERMINAL_RESULT:
        return RecoveryDecision(RecoveryAction.FAILED, status["last_result"].lower())
    if reset_eligible(status):
        if reset == ResetObservation.UNKNOWN:
            return RecoveryDecision(RecoveryAction.BLOCK, "reset_delivery_uncertain")
        return RecoveryDecision(RecoveryAction.FIRST_RESET, "first_reset_permitted")
    if phase in {"TRIAL", "CONFIRMING", "REVERTING"}:
        return RecoveryDecision(RecoveryAction.WAIT_DEVICE, "device_progress")
    return RecoveryDecision(RecoveryAction.BLOCK, "unexpected_phase")


def require_transaction(status, transaction, manifest_digest):
    if not observes_transaction(status, transaction, manifest_digest):
        raise ProtocolError("device transaction changed during activation")
    return status
