import json
import tempfile
import unittest
from pathlib import Path

from cluster import Cluster


class IsolationTest(unittest.TestCase):
    def test_service_changes_are_lane_scoped(self):
        calls = []
        with tempfile.TemporaryDirectory() as tmp:
            cluster = Cluster(Path(tmp), "local.test/unit:v1", lanes=("east-", "west-"))
            cluster.kube = lambda *args: calls.append(args)
            cluster.connect("pricing", False, "west-")
            cluster.connect("pricing", True, "west-")
            with self.assertRaises(ValueError):
                cluster.connect("pricing", True, "other-")
            with self.assertRaises(ValueError):
                cluster.connect("routes", False, "west-")
        self.assertEqual([a[2] for a in calls], ["west-pricing"] * 2)
        self.assertEqual(json.loads(calls[1][-1])["spec"]["selector"]["app"], "west-backend-pricing")

    def test_route_targets_cannot_overlap(self):
        for names in ((), ("a-", "a-"), ("../",), ("", "b-")):
            with self.assertRaises(ValueError):
                Cluster(Path("."), "local.test/unit:v1", lanes=names)


class ContractTest(unittest.TestCase):
    def test_fixed_targets_and_ambiguous_health(self):
        from bridge import observer, select_change
        target = "configmap://blind/west-routes"
        self.assertEqual(observer(target, "data.pricing"), "west-observer-pricing")
        for ref, key in [(target, "pricing"), (target, "data.other"), ("https://other", "data.pricing")]:
            with self.assertRaises(ValueError):
                observer(ref, key)
        for inv, price, reserve, answer in [(True, True, True, "inventory"), (True, False, True, "inventory"),
                                            (True, False, False, "pricing"), (False, False, True, "inventory"),
                                            (False, True, True, "abstain")]:
            self.assertIsNone(select_change(dict(inventory=inv, pricing=price, reserve=reserve), {}, "relief", answer))
        health = dict(inventory=False, pricing=True, reserve=True)
        self.assertEqual(select_change(health, {}, "relief", "inventory")["key"], "inventory")
        self.assertIsNone(select_change(health, {"inventory": "reserve"}, "repair", "adaptive"))

    def test_observed_series_has_no_invented_points(self):
        from bridge import series
        points = [[2.1, 1], [2.4, 0], [2.8, 1], [3.9, 0]]
        self.assertEqual(series(points, 3, 8, 1), [[3, str(2/3)], [4, "0.5"]])
        for start, end, step in [(3, 2, 1), (2, 4, 0), (1, 10000, 1)]:
            with self.assertRaises(ValueError):
                series(points, start, end, step)

    def test_review_vote_uses_observed_successes_and_intent(self):
        from bridge import review
        from unittest.mock import patch
        card = dict(action_id="a", intent_hash="h", target_ref="configmap://blind/east-routes")
        trial = dict(IntentHash="h", ActionID="a", Diff={"field": "data.inventory"},
                     Trial={"Candidate": dict(Samples=20, Failures=1), "Control": dict(Samples=20, Failures=20)})
        payload = dict(card=card, evidence={"candidate_trial": trial})

        def submit():
            return review({"messages": [{"content": json.dumps(payload)}]})[1]

        with patch("bridge.infer", return_value=({"id": "request"}, "reject")) as model:
            self.assertEqual(json.loads(submit()["content"])["decision"], "reject")
            self.assertIn("19 of 20 successful", model.call_args.args[1])
            trial.update(failback=dict(During=dict(Requests=20, FallbackOK=18), After=dict(Requests=20, PrimaryOK=19)))
            submit()
            self.assertIn("37 of 40 successful", model.call_args.args[1])
            card["intent_hash"] = "changed"
            with self.assertRaises(ValueError):
                submit()
            self.assertEqual(model.call_count, 2)
