"""Software qualification of shared bus mapping and fresh independent controller evidence."""

import unittest
from types import SimpleNamespace
from uff_host.api import Endpoint
from uff_host.deployment.fleet import ProtectedFleetExecutor
from uff_host.deployment.interlock import NativeInterlock
from uff_host.deployment.site import SiteDeviceExecutor, SiteObservation
from uff_host.deployment.scheduler import TaskBlocked
from uff_host.deployment.models import Mode


class SiteTests(unittest.TestCase):
    def setUp(self):
        self.evidence = SiteObservation("cell", "aa", "main", "motion", True, True, 10, 12, "a" * 64)
        self.provider = SimpleNamespace(qualification_digest="b" * 64, admit=lambda plan, op: "b" * 64,
                                        observe=lambda *args: self.evidence)
        self.engine = SiteDeviceExecutor("project", None, __file__, revision=1,
                                        provider=self.provider, clock=lambda: 11)
        self.endpoint = Endpoint("can", "can0", {"power_domain": "main", "safety_domain": "motion",
                                                 "expected_uid": "aa", "tx": 10, "rx": 11})

    def test_site_guard_rejects_expiry_wrong_device_power_and_interlock_loss(self):
        from dataclasses import replace
        check = self.engine.mutation_guard(SimpleNamespace(station_id="cell"), self.endpoint,
                                           SimpleNamespace(check_lease=lambda: None, site_evidence=lambda *args: None))
        good = self.evidence
        check("WRITE")
        for changed in ({"valid_until": 11}, {"uid": "bb"}, {"power_domain": "aux"},
                        {"stable_power": False}, {"motion_inhibited": False}, {"sampled_at": 12}):
            self.evidence = replace(good, **changed)
            with self.subTest(changed=changed), self.assertRaises(TaskBlocked):
                check("WRITE")
        self.evidence = good
        self.provider.admit = lambda plan, op: None
        with self.assertRaises(TaskBlocked):
            check("ACTIVATE")

    def test_journal_delay_invalidates_feedback_before_transmission(self):
        clock = [11]
        self.engine.clock = lambda: clock[0]
        journal = SimpleNamespace(check_lease=lambda: None, site_evidence=lambda *args: clock.append(13))
        self.engine.clock = lambda: clock[-1]
        with self.assertRaisesRegex(TaskBlocked, "expired"):
            self.engine.mutation_guard(SimpleNamespace(station_id="cell"), self.endpoint, journal)("WRITE")

    def test_shared_can_and_power_map_to_the_same_resources(self):
        second = Endpoint("can", "CAN0", dict(self.endpoint.options, tx=20, rx=21, expected_uid="bb"))
        first_bus, first_power = self.engine.channels(self.endpoint)
        self.assertEqual((first_bus, first_power), self.engine.channels(second))
        self.assertEqual((first_bus.mode, first_power.id), (Mode.EXCLUSIVE, "power/main"))
        with self.assertRaisesRegex(TaskBlocked, "file-backed"):
            ProtectedFleetExecutor(self.engine, NativeInterlock("unused"))
