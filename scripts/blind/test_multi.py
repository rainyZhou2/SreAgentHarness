import json
import unittest
from unittest.mock import patch

from bridge import LANES
from release_lab import runtime_config


class MultiTest(unittest.TestCase):
    def test_real_metric_sources_and_replication(self):
        runtime = runtime_config("unit")
        prom = runtime["plugins"]["work_extension"][0]["config"]["prometheus"]
        self.assertEqual(prom["url"], "https://prometheus.blind:8443")
        self.assertIn("rate(", prom["queries"]["checkout_errors"])
        self.assertIn("${service}", prom["queries"]["checkout_errors"])
        self.assertEqual(runtime["plugins"]["broker"]["config"]["max_batch"], 1)

    def test_scrapes_use_certificates_and_distinct_services(self):
        from telemetry import scrape_config
        cfg = scrape_config()
        jobs = cfg["scrape_configs"]
        self.assertEqual(cfg["global"]["scrape_interval"], "1s")
        targets = set()
        for job in jobs:
            self.assertEqual(job["scheme"], "https")
            self.assertEqual(job["tls_config"], {"ca_file": "/tls/tls.crt"})
            for target in job["static_configs"]:
                targets.update(target["targets"])
        self.assertEqual(targets, {lane + "live:8443" for lane in LANES})

    def test_injection_uses_two_different_mechanisms(self):
        from cluster import Cluster
        from pathlib import Path
        c = Cluster(Path("."), "local.test/x:v1", LANES)
        with patch.object(c, "kube") as k:
            c.connect("pricing", False, "east-", "bad_response")
            c.connect("inventory", False, "west-", "unreachable")
            selectors = {json.loads(call.args[-1])["spec"]["selector"]["app"] for call in k.call_args_list}
            self.assertEqual(selectors, {"none", "east-corrupt"})
            c.connect("inventory", False, "east-", "bad_response")
            self.assertEqual(json.loads(k.call_args.args[-1])["spec"]["selector"]["app"], "east-corrupt")
            with self.assertRaises(ValueError):
                c.connect("inventory", False, "east-", "unknown")

    def test_model_selects_tools_and_provides_all_change_fields(self):
        from bridge import propose

        def call(name, **args):
            return dict(id="native", function=dict(name=name, arguments=json.dumps(args)), type="function")

        body = dict(messages=[{"role": "user", "content": "Checkout relief for service://blind/east-checkout"}],
                    tools=[dict(function=dict(name=t)) for t in ("prometheus__query", "submit_conclusion")])
        with patch("bridge.infer") as model:
            model.return_value = ({"id": "req1"}, call("prometheus_query", query="east_checkout"))
            _, delta = propose(body)
            self.assertEqual(delta["tool_calls"][0]["function"]["name"], "prometheus__query")
            model.return_value = ({"id": "req2"}, call("submit_conclusion", key="pricing", before="primary",
                                                        after="reserve", cause="Order total was 0 instead of 19"))
            with self.assertRaises(ValueError):
                propose(body)
            result = {"series": [{"labels": {"dependency": "pricing", "route": "primary", "probe": "bad_response", "http_code": "200", "total": "0",
                                          "service": "east-checkout"}, "value": 1}]}
            body["messages"].append(dict(role="user", content="[observation step=2 tool=prometheus.query outcome=ok]\n" + json.dumps(result)))
            _, delta = propose(body)
            prompt = model.call_args.args[1]
            self.assertIn("received order total 0", prompt)
            self.assertNotIn("bad_response", prompt)
            self.assertNotIn('"enum"', json.dumps(model.call_args.args[2]))
            args = json.loads(delta["tool_calls"][0]["function"]["arguments"])
            self.assertEqual(args["proposed_action"]["args"], {"key": "pricing", "from": "primary", "to": "reserve"})
            model.return_value = ({"id": "req3"}, call("submit_conclusion", key="inventory", before="primary",
                                                        after="reserve", cause="Order total was 0 instead of 19"))
            with self.assertRaises(ValueError):
                propose(body)
            model.return_value = ({"id": "req4"}, call("prometheus_query", query="west_checkout"))
            with self.assertRaises(ValueError):
                propose(body)

    def test_takeover_requires_fencing_and_matching_redelivery(self):
        import hashlib
        from ha import takeover, deliveries
        lost = dict(run="run", step="r1", worker="a-1", fence=4, attempt="first", status="LOST", error="LEASE_EXPIRED")
        retry = dict(run="run", step="r1", worker="b-1", fence=5, attempt="second", status="SUCCEEDED")
        digest = hashlib.sha256(b"run").hexdigest()
        event = dict(msg="JetStream redelivery", stream="HARNESS_RUNS", consumer="harness-workers",
                     wake_digest=digest, stream_seq=12, deliveries=2)
        self.assertEqual(deliveries(json.dumps(event), "run"), [event])
        for change in ({"stream": "HARNESS_WORKS"}, {"wake_digest": "different"}, {"deliveries": 1}):
            self.assertFalse(deliveries(json.dumps(dict(event, **change)), "run"))
        self.assertEqual(takeover([lost, retry], lost), retry)
        for change in ({"step": "other"}, {"fence": 4}, {"worker": "a-1"}, {"status": "FAILED"}, {"run": "other"}):
            with self.assertRaises(RuntimeError):
                takeover([lost, dict(retry, **change)], lost)
        with self.assertRaises(RuntimeError):
            takeover([lost, retry, retry], lost)

    def test_replica_check_rejects_colocation_or_partial_readiness(self):
        from ha import placement

        def pod(role, i):
            return dict(metadata=dict(name=f"live-{role}-{i}", uid=role + str(i)),
                        spec=dict(nodeName=str(i), containers=[dict(image="local.test/unit:r1")]),
                        status=dict(containerStatuses=[dict(ready=True, imageID="sha256:" + "b" * 64,
                                                           containerID="containerd://" + "a" * 64)]))

        pods = [pod(role, i) for role in ("api", "worker", "scheduler") for i in range(2)]
        self.assertEqual(len(placement(pods)["worker"]), 2)
        pods[1]["spec"]["nodeName"] = "0"
        self.assertFalse(placement(pods))
        pods[1]["spec"]["nodeName"] = "1"
        pods[1]["status"]["containerStatuses"][0]["ready"] = False
        self.assertFalse(placement(pods))

    def test_sync_requires_both_followers_and_a_single_leader(self):
        from proof import synced
        replicas = [dict(name=p, current=True) for p in ("b", "c")]
        states = {p: dict(cluster=dict(leader="a", replicas=replicas)) for p in ("a", "b", "c")}
        self.assertTrue(synced(states, states))
        self.assertFalse(synced({"a": states["a"]}, states))
        states["b"]["cluster"]["leader"] = "c"
        self.assertFalse(synced(states, states))
        states["b"]["cluster"]["leader"] = "a"
        replicas[0]["lag"] = 1
        self.assertFalse(synced(states, states))
        replicas[0].update(lag=0, current=False)
        self.assertFalse(synced(states, states))

    def test_repair_cannot_query_before_injector_completion(self):
        from bridge import propose
        from unittest.mock import Mock
        body = dict(messages=[dict(role="user", content="Checkout repair for configmap://blind/east-routes")],
                    tools=[dict(function=dict(name=t)) for t in ("prometheus__query", "submit_conclusion")])
        signal = Mock()
        signal.wait.return_value = False
        with patch("bridge.infer") as infer, self.assertRaises(TimeoutError):
            propose(body, {"east-": signal})
        infer.assert_not_called()
        signal.wait.assert_called_once_with(timeout=15)

    def test_cross_replica_create_uses_one_idempotency_key(self):
        from distributed import Client
        with patch("distributed.call", return_value={"id": "one"}) as call:
            self.assertEqual(Client("b", "secret", "a").submit("west-"), "one")
        create, replay = call.call_args_list
        self.assertEqual((create.args[0], replay.args[0]), ("a", "b"))
        self.assertTrue(create.args[-1])
        self.assertEqual(create.args[-1], replay.args[-1])
        with patch("distributed.call", side_effect=[{"id": "one"}, {"id": "two"}]), self.assertRaises(RuntimeError):
            Client("b", "secret", "a").submit("west-")

    def test_review_cannot_approve_failed_samples(self):
        from bridge import review
        card = dict(action_id="a", intent_hash="hash", target_ref="configmap://blind/east-routes")
        trial = dict(IntentHash="hash", ActionID="a", Diff={"field": "data.inventory"},
                     Trial={"Candidate": dict(Samples=20, Failures=1), "Control": dict(Samples=20, Failures=20)})
        payload = dict(card=card, evidence=dict(candidate_trial=trial))
        with patch("bridge.infer", return_value=({"id": "result"}, "approve")):
            with self.assertRaises(ValueError):
                review({"messages": [{"content": json.dumps(payload)}]})
            trial.update(failback=dict(During=dict(Requests=20, FallbackOK=20), After=dict(Requests=20, PrimaryOK=19)))
            with self.assertRaises(ValueError):
                review({"messages": [{"content": json.dumps(payload)}]})

    def test_native_request_never_forces_tool_or_output(self):
        from bridge import infer, PROPOSER
        call = dict(id="native", type="function", function=dict(name="prometheus_query", arguments="{}"))
        reply = {"choices": [{"message": {"tool_calls": [call]}}]}
        with patch("bridge.request", return_value=(200, json.dumps(reply))) as send:
            _, actual = infer(PROPOSER, "Read telemetry", [{"type": "function"}])
        self.assertEqual(actual, call)
        payload = json.loads(send.call_args.args[3])
        self.assertNotIn("tool_choice", payload)
        self.assertNotIn("response_format", payload)
        self.assertIn("tools", payload)
        reply["choices"][0]["message"]["tool_calls"].append(call)
        with patch("bridge.request", return_value=(200, json.dumps(reply))), self.assertRaises(ValueError):
            infer(PROPOSER, "Read telemetry", [{"type": "function"}])
