import unittest

import ha


class HandoffTests(unittest.TestCase):
    def test_selects_only_attempt_stalled_before_send(self):
        sample = dict(status="RUNNING", request="INFLIGHT")
        self.assertFalse(ha.matches_cut(sample, "held"))
        self.assertFalse(ha.matches_cut(dict(sample, gate=True, claim="SENDING"), "held"))
        self.assertTrue(ha.matches_cut(dict(sample, gate=True, claim="HELD"), "held"))
        self.assertTrue(ha.matches_cut(sample, "inflight"))

    def test_cannot_claim_recovery_without_release(self):
        lost = dict(run="r", step="s", attempt="a", status="LOST", worker="old-1",
                    error="LEASE_EXPIRED", fence=1, claim="HELD")
        new = dict(lost, attempt="b", status="SUCCEEDED", worker="new-1", fence=2)
        victim = dict(lost, gate=True)
        with self.assertRaises(RuntimeError):
            ha.takeover([lost, new], victim)
        self.assertEqual(ha.takeover([dict(lost, claim="RELEASED", request="FAILED"), new], victim), new)


class InspectionTests(unittest.TestCase):
    def test_inspection_binds_both_requests_and_the_committed_tool(self):
        from proof import check_inspection
        binding = dict(work_id="w", generation=1, stage_id="diagnose")
        route = dict(selected=True, status="SUCCEEDED", context=dict(estimate=12))
        view = dict(run_id="r", work_owner=binding, partial=False, steps=[
            dict(seq=1, models=[route]), dict(seq=2, calls=[dict(outcome="ok")]),
            dict(seq=3, models=[route])])
        cut = dict(schema_version=3, through_step=3, through_status="SUCCEEDED",
                   calls=[dict(step_seq=2, status="SUCCEEDED")])
        check_inspection(view, cut, "r", binding, 2)
        with self.assertRaises(RuntimeError):
            check_inspection(view, cut, "r", dict(binding, generation=2), 2)
        with self.assertRaises(RuntimeError):
            check_inspection(view, dict(cut, through_step=1), "r", binding, 2)
        route["selected"] = False
        with self.assertRaises(RuntimeError):
            check_inspection(view, cut, "r", binding, 2)
