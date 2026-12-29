import json
import re
from pathlib import Path

from bridge import LANES
from cluster import Cluster
from .control import inspect, local_config
from .relay import Relay


class GuestCluster(Cluster):
    def __init__(self, lab, root, image):
        super().__init__(root, image, LANES)
        self.lab = lab
        self.services = {}
        self.name = self.context = lab.nodes[0][:-2]
        self.guests = {node: lab.identity(node) for node in lab.nodes}
        self.identity = inspect(lab, self.guests)
        gateways = {info["gateway"] for info in self.guests.values()}
        gateway, = gateways
        self.model_relay = Relay(gateway, Path.home() / "Library/Containers/com.docker.docker/Data/inference.sock")
        self.use_node(lab.nodes[1])

    def network_options(self, lane):
        if lane not in self.services:
            services = json.loads(self.kube("get", "service", "-o", "json"))["items"]
            bindings = [dict(ip=s["spec"]["clusterIP"], hostnames=[s["metadata"]["name"]])
                        for s in services if s["metadata"]["name"].startswith(lane)]
            api = self.kube("get", "service", "kubernetes", "-n", "default", "-o", "jsonpath={.spec.clusterIP}")
            bindings.append(dict(ip=api, hostnames=["kubernetes.default.svc"]))
            self.services[lane] = bindings
        return dict(hostAliases=self.services[lane])

    def use_node(self, node):
        config = local_config(self.lab, node)
        target = Path(self.env["KUBECONFIG"])
        target.write_text(json.dumps(config))
        raw = json.loads(self.kube("get", "nodes", "-o", "json"))
        if {n["metadata"]["name"]: n["metadata"]["uid"] for n in raw["items"]} != {
                name: info["uid"] for name, info in self.identity.items()}:
            raise ValueError("unexpected control plane")

    def stop_worker(self, node, container):
        if (node not in self.guests or not re.fullmatch("[0-9a-f]{64}", container)
                or self.lab.identity(node) != self.guests[node]):
            raise ValueError("worker not on an owned guest")
        self.lab.shell(node, "k3s ctr -n k8s.io tasks kill --signal SIGKILL " + container, timeout=10)
