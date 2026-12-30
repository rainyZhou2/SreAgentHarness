import unittest

from vmlab import guests


def node(i):
    return {"metadata": {"name": f"lab-{i}", "uid": f"id-{i}"},
            "status": {"nodeInfo": {"machineID": f"vm-{i}", "bootID": f"boot-{i}"},
                       "conditions": [{"type": "Ready", "status": "True"}]}}


class MachineBoundaryTests(unittest.TestCase):
    def test_quorum_recovery_rejects_restarted_consumer(self):
        from copy import deepcopy
        from vmlab.partition import verify_processes
        before = {"scheduler": {"live-scheduler-a": {"uid": "same", "container": "old"}}}
        verify_processes(before, deepcopy(before))
        after = deepcopy(before)
        after["scheduler"]["live-scheduler-a"]["container"] = "new"
        for invalid in (after, {}, None):
            with self.assertRaises(RuntimeError):
                verify_processes(before, invalid)

    def setUp(self):
        self.nodes = [node(i) for i in range(3)]
        self.bindings = {f"lab-{i}": (f"vm-{i}", f"boot-{i}") for i in range(3)}

    def test_bind_node_to_both_guest_identifiers(self):
        self.assertEqual(len(guests.verify_nodes(self.nodes, self.bindings)), 3)
        for field in ("bootID", "machineID"):
            forged = node(1)
            forged["status"]["nodeInfo"][field] = self.nodes[0]["status"]["nodeInfo"][field]
            with self.assertRaises(ValueError):
                guests.verify_nodes([self.nodes[0], forged, self.nodes[2]], self.bindings)

    def test_same_kernel_is_not_three_machines(self):
        for n in self.nodes:
            n["status"]["nodeInfo"]["bootID"] = "one"
        with self.assertRaises(ValueError):
            guests.verify_nodes(self.nodes, {k: (v[0], "one") for k, v in self.bindings.items()})

    def test_reject_foreign_member_or_missing_readiness(self):
        with self.assertRaises(ValueError):
            guests.verify_nodes(self.nodes + [node(3)], self.bindings)
        duplicate = node(1)
        duplicate["metadata"]["uid"] = "id-0"
        with self.assertRaises(ValueError):
            guests.verify_nodes([self.nodes[0], duplicate, self.nodes[2]], self.bindings)
        self.nodes[0]["status"]["conditions"] = []
        with self.assertRaises(ValueError):
            guests.verify_nodes(self.nodes, self.bindings)

    def test_never_target_sibling_context_or_unscoped_names(self):
        for name in ["prod", "-f", "../lab", "ha-abcd-5", "ha-abcde1-1;anything"]:
            with self.assertRaises(ValueError):
                guests.machine_name(name)


class RelayTests(unittest.TestCase):
    def test_relay_limits_models_payload_and_requests(self):
        from bridge import PROPOSER
        from vmlab.relay import permitted
        request = dict(model=PROPOSER, messages=[dict(role="user", content="diagnose")], max_tokens=180, temperature=0)
        self.assertTrue(permitted(request))
        for change in (dict(model="remote"), dict(temperature=1), dict(max_tokens=999), dict(stream=True),
                       dict(messages=[]), dict(messages=[dict(role="system", content="unsafe")])):
            self.assertFalse(permitted(dict(request, **change)))

    def test_worker_must_be_owned(self):
        from cluster import Cluster
        from pathlib import Path
        instance = Cluster(Path("/not-a-cluster"), "test")
        with self.assertRaises(ValueError):
            instance.stop_worker("foreign", "a"*64)


class ServiceTests(unittest.TestCase):
    def test_scrapes_and_checkouts_have_separate_bounded_slots(self):
        from workload_server import Workload
        with Workload(("127.0.0.1", 0), None, None) as server:
            self.assertGreater(server.request_queue_size, 1)
            self.assertTrue(server.slots.acquire(False))
            try:
                self.assertTrue(server.slots.acquire(False))
                server.slots.release()
            finally:
                server.slots.release()
            with self.assertRaises(ValueError):
                server.slots.release()


class IsolationTests(unittest.TestCase):
    def test_only_partition_distinct_owned_pods(self):
        from vmlab.partition import peers
        pods = [dict(metadata=dict(name=f"jet-{i}"), spec=dict(nodeName=f"n{i}"),
                     status=dict(podIP=f"10.42.{i}.2")) for i in range(3)]
        nodes = ["n0", "n1", "n2"]
        self.assertEqual(len(peers(pods, nodes)), 3)
        for other in ("192.168.1.2", "10.42.5.4;exit", "10.42.2.2"):
            pods[0]["status"]["podIP"] = other
            with self.assertRaises(ValueError):
                peers(pods, nodes)
        pods[0]["status"]["podIP"] = "10.42.0.2"
        pods[0]["spec"]["nodeName"] = "n1"
        with self.assertRaises(ValueError):
            peers(pods, nodes)

    def test_reject_unverified_network_namespaces(self):
        from vmlab.partition import route_namespace
        row = dict(containerID="containerd://" + "a" * 64, ready=True)
        for change in (dict(containerID="a" * 64), dict(containerID=row["containerID"] + ";exit"),
                       dict(ready=False)):
            with self.assertRaises(ValueError):
                route_namespace(dict(status=dict(containerStatuses=[dict(row, **change)])), "10.42.0.5")
        script = route_namespace(dict(status=dict(containerStatuses=[row])), "10.42.0.5")
        self.assertIn("/proc/1/ns/net", script)
        self.assertIn("10.42.0.5/", script)

    def test_unconfirmed_fence_cannot_promote(self):
        from vmlab.postgres import fenced
        self.assertTrue(fenced([dict(name="n", status="Stopped")], "n"))
        for state in ("Running", "Broken", "", None):
            self.assertFalse(fenced([dict(name="n", status=state)], "n"))
        self.assertFalse(fenced([dict(name="other", status="Stopped")], "n"))
