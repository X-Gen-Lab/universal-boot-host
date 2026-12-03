"""Headless runtime contracts for checkpoints and process ownership."""
import tempfile
import unittest
from uff_host.api import Rejected, resource_lock
from uff_host.runtime import RuntimeStore


class JobRuntimeTests(unittest.TestCase):
    def test_live_and_interrupted_owner_and_incremental_event_read(self):
        with tempfile.TemporaryDirectory() as folder:
            store = RuntimeStore(folder)
            with resource_lock("sdk-contract-test"):
                job = store.create_job("sdk-contract-test", {"target": "bench"})
                store.record(job, "running", state="running")
                self.assertEqual(RuntimeStore(folder).job(job)["state"], "running")
                with self.assertRaisesRegex(Rejected, "PENDING_JOB"):
                    store.create_job("sdk-contract-test", {"target": "bench"})
            restored = RuntimeStore(folder)
            self.assertEqual(restored.job(job)["state"], "interrupted")
            events = restored.read_events(job, after=1)
            self.assertEqual([e.kind for e in events], ["running", "interrupted"])
            self.assertEqual([e.sequence for e in events], [2, 3])
