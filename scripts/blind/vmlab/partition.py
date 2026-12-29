import ipaddress
import json
import re
import secrets
import subprocess
import time
from contextlib import ExitStack
from urllib.parse import urlsplit

from distributed import call, until
from proof import streams, synced
from release_lab import NS
from run import require


def peers(pods, nodes):
    mapping = {}
    subnet = ipaddress.ip_network("10.42.0.0/16")
    for pod in pods:
        ip = ipaddress.IPv4Address(pod["status"]["podIP"])
        name = pod["metadata"]["name"]
        node = pod["spec"]["nodeName"]
        if ip not in subnet or node not in nodes or name != f"jet-{nodes.index(node)}":
            raise ValueError("unexpected peer placement")
        mapping[name] = node, str(ip)
    if len(pods) != 3 or len(mapping) != 3 or len({ip for _, ip in mapping.values()}) != 3:
        raise ValueError("three isolated peers required")
    return mapping


def route_namespace(pod, ip):
    status, = pod["status"]["containerStatuses"]
    match = re.fullmatch(r"containerd://([a-f0-9]{64})", status["containerID"])
    if not match or not status["ready"]:
        raise ValueError("missing live peer")
    return f"""pid=$(k3s ctr -n k8s.io tasks list | awk '$1=="{match[1]}" {{print $2}}')
        test "$pid" -gt 1
        test "$(readlink /proc/$pid/ns/net)" != "$(readlink /proc/1/ns/net)"
        exec 8</proc/$pid/ns/net
        peer() {{ nsenter --net=/proc/self/fd/8 "$@"; }}
        peer ip -4 -o addr show eth0 | grep -Fq ' {ip}/'
        """


def partition(release, report):
    cluster = release.c
    lab = cluster.lab
    pods = json.loads(release.k("get", "pods", "-l", "app=nats", "-o", "json"))["items"]
    members = peers(pods, lab.nodes)
    report["probe"] = cluster.name + "-" + secrets.token_hex(4)
    monitors = {name: cluster.forward(name, NS, 8222, "pod", "http") for name in members}
    port = urlsplit(cluster.forward("jet-0", NS, 4222, "pod", "nats")).port

    def snapshot():
        return streams({name: call(url, "/jsz?streams=true&consumers=true&config=true")
                        for name, url in monitors.items()})

    def probe_ready():
        if min(route_counts().values()) < 2:
            return None
        details = {}
        for name, url in monitors.items():
            js = call(url, "/jsz?streams=true&config=true")
            for account in js.get("account_details", []):
                for stream in account.get("stream_detail", []):
                    if stream["name"] == "PROBE_" + report["probe"]:
                        details[name] = stream
        if synced(details, monitors):
            return {name: row["cluster"]["leader"] for name, row in details.items()}

    def route_counts():
        return {name: call(url, "/routez")["num_routes"] for name, url in monitors.items()}

    def disconnected():
        counts = route_counts()
        return counts if not any(counts.values()) else None

    def probe(phase):
        result = subprocess.run([str(lab.root / "jetprobe"), report["probe"], str(port), phase], check=True,
                                text=True, stdout=subprocess.PIPE, timeout=17)
        return result.stdout.strip()

    report.update(before=until("before partition", snapshot, 45), routes=route_counts(),
                  baseline=probe("baseline"))
    require(min(report["routes"].values()) >= 2, "missing routes")
    report["probe_before"] = until("probe replication", probe_ready, 40)
    with ExitStack() as rules:
        report["started"] = time.time()
        for pod in pods:
            node, ip = members[pod["metadata"]["name"]]
            require(lab.identity(node) == cluster.guests[node], "guest changed")
            scope = route_namespace(pod, ip)
            for chain in ("INPUT", "OUTPUT"):
                rule = chain + " -p tcp -m multiport --ports 6222 -j REJECT --reject-with tcp-reset"
                lab.shell(node, scope + "peer iptables -w 4 -I " + rule)
                rules.callback(lab.shell, node, scope + "peer iptables -w 4 -D " + rule)
            lab.shell(node, scope + "peer ss -K -t '( sport = :6222 or dport = :6222 )'")
        report["disconnected"] = until("partition failed", disconnected, 45)
        report["publish"] = probe("partition")
        require(not any(route_counts().values()), "unstable partition")
    report["restored"] = time.time()
    report["probe_after"] = until("probe recovery", probe_ready, 90)
    report["after"] = until("quorum recovery", snapshot, 90)
    report["readback"] = probe("recover")
    for name, state in report["before"].items():
        current = report["after"][name]
        require(current["seq"] >= state["seq"] and current["ack"] >= state["ack"], "position regressed")
    report["completed"] = time.time()
