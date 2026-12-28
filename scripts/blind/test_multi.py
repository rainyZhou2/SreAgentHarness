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
        self.assertEqual(targets, {lane+"live:8443" for lane in LANES})

    def test_injection_uses_two_different_mechanisms(self):
        from cluster import Cluster
        from pathlib import Path
        c = Cluster(Path("."), "local.test/x:v1", LANES)
        with patch.object(c,"kube") as k:
            c.connect("pricing",False,"east-")
            c.connect("inventory",False,"west-")
            selectors = {json.loads(call.args[-1])["spec"]["selector"]["app"] for call in k.call_args_list}
            self.assertEqual(selectors, {"none", "east-corrupt"})

    def test_model_selects_tools_and_provides_all_change_fields(self):
        from bridge import propose

        def call(name, **args):
            return dict(id="native", function=dict(name=name, arguments=json.dumps(args)), type="function")

        body = dict(messages=[{"role":"user","content":"Checkout relief for service://blind/east-checkout"}],
                    tools=[dict(function=dict(name=t)) for t in ("prometheus__query","submit_conclusion")])
        with patch("bridge.infer") as model:
            model.return_value = ({"id":"req1"}, call("prometheus_query",query="east_checkout"))
            _, delta = propose(body)
            self.assertEqual(delta["tool_calls"][0]["function"]["name"], "prometheus__query")
            model.return_value = ({"id":"req2"}, call("submit_conclusion",key="pricing",before="primary",
                                                        after="reserve",cause="bad_response"))
            with self.assertRaises(ValueError):
                propose(body)
            result = {"series":[{"labels":{"dependency":"pricing","route":"primary","probe":"bad_response",
                                          "service":"east-checkout"},"value":1}]}
            body["messages"].append(dict(role="user",content="[observation step=2 tool=prometheus.query outcome=ok]\n"+json.dumps(result)))
            _, delta = propose(body)
            args = json.loads(delta["tool_calls"][0]["function"]["arguments"])
            self.assertEqual(args["proposed_action"]["args"], {"key":"pricing","from":"primary","to":"reserve"})
            model.return_value = ({"id":"req3"}, call("submit_conclusion",key="inventory",before="primary",
                                                        after="reserve",cause="bad_response"))
            with self.assertRaises(ValueError):
                propose(body)
            model.return_value = ({"id":"req4"}, call("prometheus_query", query="west_checkout"))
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
        for change in ({"stream":"HARNESS_WORKS"}, {"wake_digest":"different"}, {"deliveries":1}):
            self.assertFalse(deliveries(json.dumps(dict(event, **change)), "run"))
        self.assertEqual(takeover([lost, retry], lost), retry)
        for change in ({"step":"other"}, {"fence":4}, {"worker":"a-1"}, {"status":"FAILED"}, {"run":"other"}):
            with self.assertRaises(RuntimeError):
                takeover([lost, dict(retry, **change)], lost)
        with self.assertRaises(RuntimeError):
            takeover([lost, retry, retry], lost)

    def test_replica_check_rejects_colocation_or_partial_readiness(self):
        from ha import placement
        def pod(role, i):
            return dict(metadata=dict(name=f"live-{role}-{i}", uid=role+str(i)),spec=dict(nodeName=str(i)),
                        status=dict(containerStatuses=[dict(ready=True, containerID="containerd://"+"a"*64)]))

        pods = [pod(role, i) for role in ("api","worker","scheduler") for i in range(2)]
        self.assertEqual(len(placement(pods)["worker"]), 2)
        pods[1]["spec"]["nodeName"] = "0"
        self.assertFalse(placement(pods))
        pods[1]["spec"]["nodeName"] = "1"
        pods[1]["status"]["containerStatuses"][0]["ready"] = False
        self.assertFalse(placement(pods))
