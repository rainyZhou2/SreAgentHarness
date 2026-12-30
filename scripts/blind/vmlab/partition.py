import ipaddress
import json
import re
import secrets
import subprocess
import time
from contextlib import ExitStack
from urllib.parse import urlsplit

import ha
from distributed import Client, call, until
from proof import streams, synced
from release_lab import NS
from run import require
from . import receipts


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


def verify_processes(before, after):
    require(before and before == after, "API, scheduler or worker changed during quorum recovery")


def recovery_check(ready, probe, report):
    leaders = ready()
    if not leaders:
        return None
    try:
        result = probe("recover")
    except subprocess.CalledProcessError as exc:
        if exc.returncode != 75:
            raise
        report.setdefault("unavailable_at", []).append(time.time())
        return None
    require(result == "three_unique", "incomplete JetStream readback")
    report["readback"] = result
    return leaders


def partition(release, report):
    cluster = release.c
    lab = cluster.lab
    pods = json.loads(release.k("get", "pods", "-l", "app=nats", "-o", "json"))["items"]
    members = peers(pods, lab.nodes)
    report["probe"] = cluster.name + "-" + secrets.token_hex(4)
    monitors = {name: cluster.forward(name, NS, 8222, "pod", "http") for name in members}
    port = urlsplit(cluster.forward("jet-0", NS, 4222, "pod", "nats")).port
    report["processes_before"] = ha.replicas(release)
    require(report["processes_before"], "unready replicas before isolation")
    report["apis"] = sorted(report["processes_before"]["api"])
    read, write = (cluster.forward(pod, NS, 8080, "pod", "http") for pod in report["apis"])
    client = Client(read, release.token, write)
    queued, fresh = secrets.token_hex(16), secrets.token_hex(16)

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
    report["outbox_before"] = receipts.backlog(release.sql)
    replay = secrets.token_hex(16)
    report["replay"] = receipts.interrupt_mark(release, client, replay)
    def acknowledged():
        current = snapshot()
        if current:
            stream = current["HARNESS_WORKS"]
            if stream["seq"] > report["before"]["HARNESS_WORKS"]["seq"] and stream["ack"] == stream["seq"]:
                return current

    report["before_cut"] = until("initial work acknowledgement", acknowledged, 12)
    with ExitStack() as rules:
        report["started"] = time.time()
        start = time.monotonic()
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
        report["queued"] = receipts.submit(client, release.sql, queued)
        report["samples"] = []
        while True:
            row = receipts.wake(release.sql, queued)
            sample = dict(at=time.time(), wake=row, queues=receipts.backlog(release.sql))
            report["samples"].append(sample)
            require(not row["published"] and sample["queues"]["work"]["pending"] > 0,
                    "unconfirmed work notification not retained")
            require(not any(route_counts().values()), "quorum isolation lost")
            remaining = 300 - (time.monotonic() - start)
            if remaining <= 0:
                break
            time.sleep(min(15, remaining))
        require(row["attempts"] > 0, "work publication was never attempted")
        report["replay"]["isolated"] = receipts.wake(release.sql, replay)
        require(not report["replay"]["isolated"]["published"], "work marker recovered before isolation")
        require(not any(route_counts().values()), "unstable partition")
    report["restored"] = time.time()
    report["probe_after"] = until("probe recovery", lambda: recovery_check(probe_ready, probe, report), 90)
    report["fresh"] = receipts.submit(client, release.sql, fresh)
    for name, key in (("old_wake", queued), ("new_wake", fresh), ("replayed_wake", replay)):
        report[name] = until(name, lambda: receipts.completed(release.sql, key), 100)
    require(report["old_wake"]["id"] == row["id"], "unknown pending notification")

    def drained():
        current = snapshot()
        if not current:
            return None
        stream = current["HARNESS_WORKS"]
        if (stream["seq"] >= report["before_cut"]["HARNESS_WORKS"]["seq"] + 3
                and stream["ack"] == stream["seq"] and stream["pending"] == 0):
            queues = receipts.backlog(release.sql)
            if not any(q["pending"] for q in queues.values()):
                report["outbox_after"] = queues
                return current

    report["after"] = until("quorum recovery", drained, 90)
    report["processes_after"] = ha.replicas(release)
    verify_processes(report["processes_before"], report["processes_after"])
    receipts.verify_replay(report["replay"]["first"], receipts.wake(release.sql, replay),
                           report["samples"][-1]["at"] - report["replay"]["observed"])
    for name, state in report["before"].items():
        current = report["after"][name]
        require(current["seq"] >= state["seq"] and current["ack"] >= state["ack"], "position regressed")
    report["completed"] = time.time()
    report["elapsed_seconds"] = time.monotonic() - start
    require(report["elapsed_seconds"] <= 600, "quorum recovery exceeded ten minutes")
