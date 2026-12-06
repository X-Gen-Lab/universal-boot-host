"""Recovery classification is independent of mutating transport calls."""

import unittest

from uff_host.deployment.recovery import (
    RecoveryAction, ResetObservation, reconcile, require_transaction,
)
from uff_host.protocol import ProtocolError

MANIFEST = "1" * 64
TID = 9


def observe(phase, **fields):
    return {
        "phase": phase, "transaction": TID, "manifest_digest": MANIFEST,
        "last_result": "NONE", "confirmed_manifest_digest": None,
        "attempts": 0, "total": 20, "received": 20, "committed": 20,
        **fields,
    }


class RecoveryTests(unittest.TestCase):
    def decide(self, status, **options):
        return reconcile(status, transaction=TID, manifest_digest=MANIFEST, size=20, **options)

    def test_before_begin_requires_exact_saved_checkpoint(self):
        before = observe("IDLE", transaction=TID - 1, manifest_digest=None)
        self.assertEqual(self.decide(before, before=before).action, RecoveryAction.BEGIN)
        self.assertEqual(self.decide({**before, "last_result": "FAILED"}, before=before).action,
                         RecoveryAction.BLOCK)
        with self.assertRaises(ProtocolError):
            require_transaction(before, TID, MANIFEST)

    def test_download_and_ready_require_matching_bounds_and_identity(self):
        down = observe("DOWNLOADING", committed=8, received=16)
        self.assertEqual(self.decide(down).action, RecoveryAction.CONTINUE_TRANSFER)
        self.assertEqual(self.decide({**down, "committed": 17}).action, RecoveryAction.BLOCK)
        self.assertEqual(self.decide(observe("READY")).action, RecoveryAction.PREPARED)
        self.assertEqual(self.decide(observe("READY", transaction=TID + 1)).action, RecoveryAction.BLOCK)
        self.assertEqual(self.decide(observe("READY", committed=19)).action, RecoveryAction.BLOCK)

    def test_lost_reset_reply_does_not_prove_reset_is_safe(self):
        for phase in ("INSTALLING", "TRIAL"):
            device = observe(phase)
            self.assertEqual(self.decide(device).reason, "reset_delivery_uncertain")
            self.assertEqual(self.decide(device, reset=ResetObservation.NONE).action, RecoveryAction.FIRST_RESET)
            replay = self.decide(device, reset=ResetObservation.FIRST_RESET_STILL_REQUIRED)
            self.assertEqual(replay.action, RecoveryAction.FIRST_RESET)
        once = observe("TRIAL", attempts=1)
        self.assertEqual(self.decide(once, reset=ResetObservation.NONE).action, RecoveryAction.WAIT_DEVICE)
        self.assertEqual(self.decide(None).action, RecoveryAction.WAIT_DEVICE)

    def test_local_app_result_requires_readback_and_rollback_stops(self):
        confirmed = observe("IDLE", last_result="CONFIRMED", confirmed_manifest_digest=MANIFEST)
        self.assertEqual(self.decide(confirmed).action, RecoveryAction.READBACK)
        self.assertEqual(self.decide({**confirmed, "confirmed_manifest_digest": None}).action, RecoveryAction.BLOCK)
        failed = observe("IDLE", last_result="ROLLED_BACK")
        self.assertEqual(self.decide(failed).action, RecoveryAction.FAILED)
