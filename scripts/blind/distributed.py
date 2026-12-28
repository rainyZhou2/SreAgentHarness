"""Drive concurrent incidents through a disposable Helm installation's public API."""

import argparse
import hashlib
import http.client
import json
import os
import secrets
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlencode, urlsplit

import proof
from cluster import Cluster, KEYS
from release_lab import IMAGES, LANES, NS, Release, incident, target
from run import Traffic, require


def call(base, path, token=None, body=None, expected=(200,), key=None):
    url = urlsplit(base)
    require(url.hostname == "127.0.0.1" and url.scheme == "http", "expected local port forward")
    attempts = 3 if body is None else 1
    for index in range(attempts):
        try:
            status, raw = exchange(url, path, token, body, key)
        except (TimeoutError, ConnectionError, http.client.RemoteDisconnected) as exc:
            if index + 1 == attempts:
                raise
            reason = type(exc).__name__
        else:
            if status in expected:
                return json.loads(raw) if status < 400 else None
            reason = f"HTTP {status}"
            require(status in (502, 503, 504) and index + 1 < attempts, f"{path}: {reason}")
        print("retrying GET", path, reason, "attempt", index + 2, flush=True)
        time.sleep(0.5 * (2 ** index) + secrets.randbelow(250) / 1000)


def exchange(url, path, token, body, key):
    conn = http.client.HTTPConnection(url.hostname, url.port, timeout=8)
    try:
        headers = {"Authorization": "Bearer " + token} if token else {}
        if body is not None:
            headers.update({"Content-Type": "application/json"})
            headers["Idempotency-Key"] = key or secrets.token_hex(16)
        conn.request("GET" if body is None else "POST", path,
                     body=None if body is None else json.dumps(body), headers=headers)
        result = conn.getresponse()
        raw = result.read(4_194_305)
        require(len(raw) <= 4_194_304, "oversize reply")
        return result.status, raw
    finally:
        conn.close()


def until(label, probe, timeout=120):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = probe()
        if result:
            return result
        time.sleep(0.8)
    raise TimeoutError(label)


class Client:
    def __init__(self, api, token):
        self.api = api
        self.token = token

    def collected(self, lane, cfg):
        query = urlencode(dict(subject=target(lane), predicate="resource_version"))
        facts = call(self.api, "/api/world/facts?" + query, self.token)["items"]
        if not facts or not any(f["source"] == "kubernetes" and f["value"] == cfg["version"] for f in facts):
            return False
        entity = call(self.api, "/api/world/entities?" + urlencode(dict(ref=target(lane))), self.token)
        return entity["attributes"]["uid"] == cfg["uid"]

    def submit(self, lane):
        key = secrets.token_hex(16)
        first, replay = [call(self.api, "/api/works", self.token, incident(lane), (status,), key)
                         for status in (201, 200)]
        require(first["id"] == replay["id"], "duplicate incident")
        print(lane, first["id"], flush=True)
        return first["id"]

    def get(self, work, resource=""):
        return call(self.api, "/api/works/" + work + resource, self.token)

    def closed(self, work, phase):
        previous = None

        def probe():
            nonlocal previous
            current = self.get(work)
            state = current["status"]
            if previous != state:
                print(work, state, current.get("reason"), flush=True)
                previous = state
            require(state not in ("FAILED", "CANCELLED", "BLOCKED"), "work terminated " + work)
            if state != "SUCCEEDED":
                return None
            events = self.get(work, "/events?limit=1000")["items"]
            closed = [e["payload"] for e in events if e["type"] == "work.lifecycle.closed"]
            if not closed:
                return None
            require(len(closed) == 1 and closed[0]["phase"] == phase, "conflicting closure " + work)
            return closed[0]
        return until(work, probe, 150)


def routes(cluster, lane, key=None, mode="primary"):
    obj = json.loads(cluster.kube("get", "configmap", lane + "routes", "-o", "json"))
    require(obj["data"] == {k: mode if k == key else "primary" for k in KEYS}, "wrong route change")
    return dict(uid=obj["metadata"]["uid"], version=obj["metadata"]["resourceVersion"], data=obj["data"])


def exercise(release, client, lane, key, url, sync, report):
    cluster = release.c
    traffic = Traffic(url, cluster.root / "tls.crt")
    initial = routes(cluster, lane)
    until("uncollected " + lane, lambda: client.collected(lane, initial), 30)
    report.update(initial=initial, traffic=traffic.samples)
    nonce = secrets.token_hex(16)
    report["commitment"] = hashlib.sha256((nonce + key).encode()).hexdigest()
    print(lane, report["commitment"], flush=True)
    with traffic.running():
        traffic.converge()
        report["baseline"] = traffic.verify(lane + "baseline", 200, "primary")
        sync.wait(30)
        try:
            cluster.connect(key, False, lane)
            traffic.converge(key)
            report["fault"] = traffic.verify(lane + "fault", 503, "primary")
            sync.wait(30)
            work = client.submit(lane)
            report["work"] = work
            receipt = client.closed(work, "correction_opened")
            report["receipt"] = receipt
            report["mitigated"] = routes(cluster, lane, key, "reserve")
            report["recovery"] = traffic.verify(lane + "recovery", 200, "fallback")
        finally:
            cluster.connect(key, True, lane)
        traffic.converge()
        repair = receipt["correction_id"]
        report["repair_id"] = repair
        print(lane, "repair", repair, flush=True)
        report["accepted"] = client.closed(repair, "accepted")
        report["corrected"] = routes(cluster, lane, key, "adaptive")
        report["return"] = traffic.verify(lane + "return", 200, "primary")
        sync.wait(120)
        try:
            cluster.connect(key, False, lane)
            traffic.converge(key)
            sync.wait(30)
            report["repeat"] = traffic.verify(lane + "repeat", 200, "fallback")
            sync.wait(30)
        finally:
            cluster.connect(key, True, lane)
        traffic.converge()
        report["restored"] = traffic.verify(lane + "restored", 200, "primary")
    report.update(key=key, nonce=nonce)
    require(routes(cluster, lane, key, "adaptive") == report["corrected"], "recurrence changed configuration")


def validate(client, lane, report):
    key, uid = report["key"], report["initial"]["uid"]
    for field, groups in (("initial", ("baseline", "fault")), ("mitigated", ("recovery",)),
                          ("corrected", ("return", "repeat", "restored"))):
        obj = report[field]
        require(obj["uid"] == uid and all(p["version"] == obj["version"] for group in groups for p in report[group]),
                "wrong observed ConfigMap")
    healthy = [p for p in report["traffic"] if p["at"] >= report["recovery"][0]["at"]]
    require(healthy and all(p["status"] == 200 for p in healthy), "availability regressed after recovery")
    for phase, work, before, after, old, new in (
            ("relief", report["work"], "initial", "mitigated", "primary", "reserve"),
            ("repair", report["repair_id"], "mitigated", "corrected", "reserve", "adaptive")):
        item = proof.action_evidence(client, work, target(lane), uid, report[before]["version"],
                                     {"key": key, "from": old, "to": new})
        require(item["action"]["inspect"]["observed_version"] == report[after]["version"],
                "action did not produce observed version")
        report[phase] = item
    receipt = report["receipt"]
    require(receipt["claim"] and receipt["breach"]["ratio"] > 0.01
            and receipt["action_id"] == report["relief"]["action"]["id"]
            and report["accepted"]["verdict"] == "passed", "incomplete evidence")
    proof.check_trials(receipt["trials"])
    events = client.get(report["repair_id"], "/events?limit=1000")["items"]
    observations = [e["payload"] for e in events if e["type"] == "work.lifecycle"
                    and e["payload"]["phase"] == "observed"]
    require(observations, "missing replay")
    report["observation"] = observations[-1]
    proof.check_replay(observations[-1], report["repair"]["action"], report["repair"]["outcome"])


def collect(futures):
    for lane, future in futures.items():
        error = future.exception()
        if error and not isinstance(error, threading.BrokenBarrierError):
            print("failed lane", lane, type(error).__name__, flush=True)
            future.result()
    for future in futures.values():
        future.result()


def concurrent(release, api, endpoints, lanes):
    client = Client(api, release.token)
    sync = threading.Barrier(len(LANES))
    draws = list(KEYS)
    secrets.SystemRandom().shuffle(draws)
    with ThreadPoolExecutor(max_workers=len(LANES)) as pool:
        futures = {lane: pool.submit(exercise, release, client, lane, key, endpoints[lane + "live"], sync, lanes[lane])
                   for lane, key in zip(LANES, draws)}
        for f in futures.values():
            f.add_done_callback(lambda done: sync.abort() if done.exception() else None)
        collect(futures)


def measure_round(cluster, report):
    endpoints = cluster.deploy()
    release = Release(cluster)
    release.adapter()
    release.setup()
    api = release.install()
    nats = cluster.forward("nats", NS, 8222, "pod", "http")

    def snapshot():
        return proof.streams(call(nats, "/jsz?streams=true&consumers=true&config=true"))

    call(api, "/api/works", body=incident(LANES[0]), expected=(401,))
    report["before"] = snapshot()
    lanes = {lane: {} for lane in LANES}
    report["lanes"] = lanes
    try:
        concurrent(release, api, endpoints, lanes)
    finally:
        lines = cluster.kube("logs", "bridge", "--limit-bytes=1048576").splitlines()
        report["model_calls"] = [json.loads(line) for line in lines if line.startswith('{"kind":')]
    client = Client(api, release.token)
    for lane, result in lanes.items():
        validate(client, lane, result)
    proof.check_overlap(lanes)
    rows = proof.executions(release)
    records = [lane[stage]["action"] for lane in lanes.values() for stage in ("relief", "repair")]
    expected = {item["work_id"]: item["run_id"] for item in records}
    require(len(expected) == len({item["effect_key"] for item in records}) == 4, "duplicate work or effect")
    pods = json.loads(release.k("get", "pods", "-o", "json"))["items"]
    workers = {p["metadata"]["name"] for p in pods if p["metadata"]["name"].startswith("live-worker-")}
    report.update(executions=rows, workers=sorted(workers))
    proof.check_runs(rows, expected, workers)
    proof.check_models(report["model_calls"], lanes)

    def acknowledged():
        after = snapshot()
        return after if proof.progressed(report["before"], after) else None

    report["after"] = until("JetStream acknowledgement", acknowledged, 20)
    print("verified", cluster.name, sorted(workers), flush=True)


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("image")
    args.add_argument("output", type=Path)
    args.add_argument("--rounds", type=int, choices=range(1, 11), default=2)
    options = args.parse_args()
    require(not options.image.startswith("-") and ":" in options.image.rsplit("/", 1)[-1],
            "specify a tagged local image")
    os.umask(0o077)
    out = options.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    for index in range(1, options.rounds + 1):
        report = dict(image=options.image, started=time.time(), passed=False, round=index)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                cluster = Cluster(Path(tmp), options.image, LANES)
                report["cluster"] = cluster.name
                print("round", index, cluster.name, flush=True)
                with cluster.isolated(IMAGES):
                    report["image_id"] = cluster.run("docker", "image", "inspect", options.image,
                                                     "--format", "{{.Id}}")
                    measure_round(cluster, report)
            report["passed"] = True
        finally:
            report["ended"] = time.time()
            (out / f"round-{index}.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
