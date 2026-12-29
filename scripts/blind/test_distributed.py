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
        self.assertEqual([a[2] for a in calls], ["west-replay-pricing", "west-pricing", "west-pricing"])
        self.assertEqual(json.loads(calls[-1][-1])["spec"]["selector"]["app"], "west-backend-pricing")

    def test_route_targets_cannot_overlap(self):
        for names in ((), ("a-", "a-"), ("../",), ("", "b-")):
            with self.assertRaises(ValueError):
                Cluster(Path("."), "local.test/unit:v1", lanes=names)


class ContractTest(unittest.TestCase):
    def test_fixed_targets_and_ambiguous_health(self):
        from bridge import observer, observation, validate_change
        target = "configmap://blind/west-routes"
        self.assertEqual(observer(target, "data.pricing"), "west-observer-pricing")
        for ref, key in [(target, "pricing"), (target, "data.other"), ("https://other", "data.pricing")]:
            with self.assertRaises(ValueError):
                observer(ref, key)

        def labels(dep, probe="unreachable"):
            return dict(service="west-checkout", dependency=dep, route="primary", probe=probe,
                        http_code="none" if probe == "unreachable" else "200",
                        total={"unreachable": "unknown", "bad_response": "0", "healthy": "19"}[probe])

        def probe(*entries):
            result = {"series": [dict(value=1, labels=entry) for entry in entries], "total": len(entries)}
            return observation(["[observation step=2 tool=prometheus.query outcome=ok]\n"
                                "<<<DATA id=ab source=tool:prometheus.query trust=T4>>>\n" + json.dumps(result)], "west-")

        change = dict(key="inventory", before="primary", after="reserve", cause="Connection failed")
        inventory, pricing = labels("inventory"), labels("pricing", "bad_response")
        validate_change(probe(inventory), "relief", change)
        for events in ([], [pricing], [inventory, pricing], [pricing, labels("reserve")],
                       [labels("reserve")], [labels("inventory", "healthy")]):
            with self.assertRaises(ValueError):
                validate_change(probe(*events), "relief", change)
        for args in (dict(change, key="abstain"), dict(change, after="adaptive"), {}, dict(change, cause="healthy")):
            with self.assertRaises(ValueError):
                validate_change(probe(inventory), "relief", args)
        with self.assertRaises(ValueError):
            validate_change(probe(dict(inventory, route="reserve")), "repair",
                            dict(change, before="reserve", after="adaptive"))

    def test_observed_series_has_no_invented_points(self):
        from telemetry import Prometheus
        from unittest.mock import Mock
        prom = Prometheus.__new__(Prometheus)
        sample = dict(metric=dict(dependency="inventory", route="primary", service="west-checkout",
                                  probe="unreachable"), value=[123, "1"])
        prom.get = Mock(return_value={"result": [sample]})
        self.assertEqual(prom.signal("west-", "inventory", "unreachable"), sample)
        self.assertIsNone(prom.signal("east-", "inventory", "unreachable"))
        for rows in ([], [sample, sample], [dict(sample, value=[123, "0"])]):
            prom.get.return_value = {"result": rows}
            self.assertIsNone(prom.signal("west-", "inventory", "unreachable"))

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


class CompatibilityTest(unittest.TestCase):
    def test_only_single_lane_component_exposes_order_history(self):
        import os
        import runpy
        import threading
        from types import SimpleNamespace
        from unittest.mock import Mock, patch
        path = str(Path(__file__).with_name("checkout.py"))
        for lane, status in (("", 200), ("east-", 404), ("west-", 404)):
            with patch.dict(os.environ, MODE="live", LANE=lane), patch("ssl.create_default_context"):
                handler = runpy.run_path(path)["Checkout"]
                req = Mock()
                req.server = SimpleNamespace(lock=threading.Lock(), history=[(100, 1), (101, 0)])
                req.path = "/samples"
                handler.do_GET(req)
                self.assertEqual(req.reply.call_args.args[0], status)
                if not lane:
                    self.assertEqual(json.loads(req.reply.call_args.args[1]), [[100, 1], [101, 0]])
