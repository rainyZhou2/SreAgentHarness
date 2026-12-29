import unittest

import recovery


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.run = {
            "fault": "api", "injected_ms": 1000, "confirmed_ms": 1100, "clock_error_ms": 5,
            "image": "sha256:" + "b" * 64, "experiment": "api-1", "source": "control",
            "committed": ["a"], "restored": ["a"], "expect": {"key": {"writes": 1, "target_uid": "u"}},
            "checks": {"same_work": True, "conflict_rejected": True},
            "probes": [{"at_ms": i * 1000, "healthy": True} for i in range(5, 80, 10)]
        }
        self.audit = {
            "source": "target", "experiment": "api-1", "image": self.run["image"],
            "complete_through_ms": 81000, "effects": [{"key": "key", "writes": 1,
            "target_uid": "u", "calls": 1, "authorized": True}]
        }

    def verdict(self):
        return recovery.assess(self.run, self.audit)["verdict"]

    def test_recovery_must_be_sustained(self):
        self.assertEqual(self.verdict(), "PASS")
        self.run["probes"][2]["healthy"] = False
        self.assertEqual(self.verdict(), "FAIL")

    def test_missing_audit_never_hides_a_safety_failure(self):
        del self.audit["complete_through_ms"]
        self.assertEqual(self.verdict(), "INCONCLUSIVE")
        self.audit["effects"][0]["writes"] = 2
        self.assertEqual(self.verdict(), "FAIL")

    def test_unconfirmed_or_mismatched(self):
        self.audit["experiment"] = "other"
        self.assertEqual(self.verdict(), "INCONCLUSIVE")
        self.audit["experiment"] = "api-1"
        del self.run["confirmed_ms"]
        self.assertEqual(self.verdict(), "INCONCLUSIVE")

    def test_missing_probe_and_clock_uncertainty(self):
        self.run["probes"].pop(2)
        self.assertEqual(self.verdict(), "INCONCLUSIVE")
        self.run["probes"] = [{"at_ms": t, "healthy": True} for t in range(31000, 102000, 10000)]
        self.audit["complete_through_ms"] = 120000
        self.assertEqual(self.verdict(), "INCONCLUSIVE")

    def test_rpo_and_restored_keys(self):
        self.run["restored"] = []
        self.assertEqual(self.verdict(), "FAIL")
        self.run.update(fault="region_read", checkpoint_ms=1, injected_ms=310000)
        self.assertEqual(self.verdict(), "FAIL")

    def test_duplicates_and_unknowns(self):
        self.audit["effects"].append(dict(self.audit["effects"][0]))
        self.assertEqual(self.verdict(), "FAIL")
        self.audit["effects"] = []
        self.assertEqual(self.verdict(), "INCONCLUSIVE")

    def test_zero_write_target_audit(self):
        self.run["expect"]["key"]["writes"] = 0
        self.assertEqual(self.verdict(), "FAIL")
        self.audit["effects"][0].update(writes=0, calls=0)
        self.assertEqual(self.verdict(), "PASS")

    def test_missing_initial_window(self):
        self.run["probes"] = [{"at_ms": t, "healthy": True} for t in range(51000, 122000, 10000)]
        self.audit["complete_through_ms"] = 125000
        self.assertEqual(self.verdict(), "INCONCLUSIVE")

    def test_partial_records_preserve_duplicate_effect(self):
        self.run.update(checks=None, probes=[None])
        self.audit["effects"].extend([None, self.audit["effects"][0]])
        self.assertEqual(self.verdict(), "FAIL")
