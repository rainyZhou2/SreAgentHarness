"""Drive concurrent incidents through a disposable Helm installation's public API."""

import argparse
import hashlib
import http.client
import json
import os
import secrets
import ssl
import tempfile
import threading
import time
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlencode, urlsplit

import ha
import proof
import telemetry
from bridge import request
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


@contextmanager
def sending(url, path, token, body, key):
    require(url.hostname == "127.0.0.1" and url.scheme == "http", "expected local port forward")
    conn = http.client.HTTPConnection(url.hostname, url.port, timeout=8)
    try:
        headers = {"Authorization": "Bearer " + token} if token else {}
        if body is not None:
            headers.update({"Content-Type": "application/json"})
            headers["Idempotency-Key"] = key or secrets.token_hex(16)
        conn.request("GET" if body is None else "POST", path,
                     body=None if body is None else json.dumps(body), headers=headers)
        yield conn
    finally:
        conn.close()


def exchange(url, path, token, body, key):
    with sending(url, path, token, body, key) as conn:
        result = conn.getresponse()
        raw = result.read(4_194_305)
        require(len(raw) <= 4_194_304, "oversize reply")
        return result.status, raw


def until(label, probe, timeout=120):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = probe()
        if result:
            return result
        time.sleep(0.8)
    raise TimeoutError(label)


class Client:
    def __init__(self, api, token, ingress=None):
        self.api = api
        self.ingress = ingress or api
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
        first = call(self.ingress, "/api/works", self.token, incident(lane), (201,), key)
        replay = call(self.api, "/api/works", self.token, incident(lane), (200,), key)
        require(first["id"] == replay["id"], "duplicate incident")
        print(lane, first["id"], flush=True)
        return first["id"]

    def get(self, work, resource=""):
        return call(self.api, "/api/works/" + work + resource, self.token)

    def inspect(self, work, run, tool_step):
        owner = dict(work_id=work, stage_id="diagnose", generation=1)
        path = "/api/runs/" + run + "/inspection?"
        call(self.api, path + urlencode(dict(owner, generation=2)), self.token, expected=(404,))
        view = call(self.api, path + urlencode(owner), self.token)
        prefix = dict(owner, version=view["version"], through_step=tool_step + 1)
        cut = call(self.api, path + urlencode(prefix), self.token)
        proof.check_inspection(view, cut, run, owner, tool_step)
        return dict(view=view, recording=cut)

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
            summary = [(item.get("phase"), item.get("cause")) for item in closed]
            require(len(closed) == 1 and closed[0]["phase"] == phase, f"conflicting closure {work} {summary}")
            return closed[0]
        return until(work, probe, 150)


def routes(cluster, lane, key=None, mode="primary"):
    obj = json.loads(cluster.kube("get", "configmap", lane + "routes", "-o", "json"))
    require(obj["data"] == {k: mode if k == key else "primary" for k in KEYS}, "wrong route change")
    return dict(uid=obj["metadata"]["uid"], version=obj["metadata"]["resourceVersion"], data=obj["data"])


def recovered(cluster, adapter, lane):
    conn = http.client.HTTPSConnection("127.0.0.1", urlsplit(adapter).port, timeout=5,
                                       context=ssl.create_default_context(cafile=str(cluster.root / "tls.crt")))
    status, _ = request(conn, "POST", "/restored", json.dumps(dict(lane=lane)),
                        {"Authorization": "Bearer " + (cluster.root / "token").read_text()})
    require(status == 204, "repair barrier failed")


def exercise(release, client, lane, key, fault, url, sync, report, prom, adapter):
    cluster = release.c
    traffic = Traffic(url, cluster.root / "tls.crt")
    initial = routes(cluster, lane)
    until("uncollected " + lane, lambda: client.collected(lane, initial), 30)
    report.update(initial=initial, traffic=traffic.samples)
    nonce = secrets.token_hex(16)
    report["commitment"] = hashlib.sha256((nonce + key + fault).encode()).hexdigest()
    print(lane, report["commitment"], flush=True)
    with traffic.running():
        traffic.converge()
        report["baseline"] = traffic.verify(lane + "baseline", 200, "primary")
        sync.wait(30)
        try:
            cluster.connect(key, False, lane, fault)
            traffic.converge(key)
            report["fault"] = traffic.verify(lane + "fault", 503, "primary")
            report["signal"] = until("missing incident series", lambda: prom.signal(lane, key, fault), 15)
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
        report["fresh"] = until("fresh primary probe", lambda: prom.signal(lane, key, "healthy", "reserve"), 12)
        recovered(cluster, adapter, lane)
        repair = receipt["correction_id"]
        report["repair_id"] = repair
        print(lane, "repair", repair, flush=True)
        report["accepted"] = client.closed(repair, "accepted")
        report["corrected"] = routes(cluster, lane, key, "adaptive")
        report["return"] = traffic.verify(lane + "return", 200, "primary")
        sync.wait(120)
        try:
            cluster.connect(key, False, lane, fault)
            traffic.converge(key)
            sync.wait(30)
            report["repeat"] = traffic.verify(lane + "repeat", 200, "fallback")
            sync.wait(30)
        finally:
            cluster.connect(key, True, lane)
        traffic.converge()
        report["restored"] = traffic.verify(lane + "restored", 200, "primary")
    report.update(key=key, fault_kind=fault, nonce=nonce)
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


def concurrent(release, client, endpoints, prom, report):
    lanes = report["lanes"]
    sync = threading.Barrier(len(LANES))
    adapter = release.c.forward("bridge")
    draws = list(KEYS)
    faults = ["unreachable", "bad_response"]
    secrets.SystemRandom().shuffle(draws)
    secrets.SystemRandom().shuffle(faults)
    if report["crash_at"] == "held":
        ha.stall_first_send(release)
    with ThreadPoolExecutor(max_workers=len(LANES)) as pool:
        futures = {lane: pool.submit(exercise, release, client, lane, key, fault, endpoints[lane + "live"],
                                    sync, lanes[lane], prom, adapter)
                   for lane, key, fault in zip(LANES, draws, faults)}
        for f in futures.values():
            f.add_done_callback(lambda done: sync.abort() if done.exception() else None)
        try:
            report["victim"] = ha.crash(release, report["initial"], futures.values(), report["crash_at"])
            until("both API replicas", lambda: all(lanes[lane].get("work") for lane in LANES), 12)
            for role in ("api", "scheduler"):
                _, victim = sorted(report["initial"][role])
                release.k("delete", "pod", victim, "--wait=false")
            work = lanes[LANES[0]]["work"]
            require(client.get(work)["id"] == work, "surviving API did not serve incident")
            report["survivor_read"] = work
        except Exception:
            sync.abort()
            raise
        collect(futures)


def measure_round(cluster, report, release=None):
    endpoints = cluster.deploy()
    telemetry.install(cluster, report["prometheus_image"])
    prom = telemetry.Prometheus(cluster)
    report["prometheus"] = prom.get("status/buildinfo")
    report["targets"] = until("Prometheus scrapes", prom.ready, 20)
    release = release or Release(cluster)
    release.adapter()
    release.setup()
    release.install()
    initial = until("initial placement", lambda: ha.replicas(release), 20)
    report["initial"] = initial
    api = cluster.forward(sorted(initial["api"])[0], NS, 8080, "pod", "http")
    ingress = cluster.forward(sorted(initial["api"])[1], NS, 8080, "pod", "http")
    client = Client(api, release.token, ingress)
    peers = {name: cluster.forward(name, NS, 8222, "pod", "http") for name in ("jet-0", "jet-1", "jet-2")}

    def snapshot():
        return proof.streams({name: call(url, "/jsz?streams=true&consumers=true&config=true")
                              for name, url in peers.items()})

    call(api, "/api/works", body=incident(LANES[0]), expected=(401,))
    report["before"] = until("JetStream replication", snapshot, 30)
    lanes = {lane: {} for lane in LANES}
    report["lanes"] = lanes
    try:
        concurrent(release, client, endpoints, prom, report)
    finally:
        lines = cluster.kube("logs", "bridge", "--limit-bytes=1048576").splitlines()
        report["model_calls"] = [json.loads(line) for line in lines if line.startswith("{") and '"kind":' in line]
    for lane, result in lanes.items():
        validate(client, lane, result)
    proof.check_overlap(lanes)
    rows = proof.executions(release)
    records = [lane[stage]["action"] for lane in lanes.values() for stage in ("relief", "repair")]
    expected = {item["work_id"]: item["run_id"] for item in records}
    require(len(expected) == len({item["effect_key"] for item in records}) == 4, "duplicate work or effect")
    final = until("restored placement", lambda: ha.replicas(release), 30)
    report["final"] = final
    for role in initial:
        survivors = set(initial[role]) & set(final[role])
        require(len(survivors) == 1 and all(initial[role][name] == final[role][name] for name in survivors),
                "expected one unchanged replica for " + role)
    workers = set(final["worker"])
    report.update(executions=rows, workers=sorted(workers))
    proof.check_runs(rows, expected, workers)
    report["queries"] = proof.instrumented_runs(release, rows, expected)
    if report.get("inspect"):
        report["inspections"] = {work: client.inspect(work, run, next(q["seq"] for q in report["queries"]
                                                                      if q["run"] == run))
                                 for work, run in expected.items()}
    proof.check_models(report["model_calls"], lanes, interrupted=int(report["crash_at"] == "inflight"))
    victim = report["victim"]
    require(victim["run"] in expected.values(), "lost an unrelated run")
    report["attempts"] = ha.attempts(release)
    report["takeover"] = ha.takeover(report["attempts"], victim)
    report["redelivery"] = until("JetStream redelivery", lambda: ha.redelivery(release, workers, victim["run"]), 65)
    report["last_scrapes"] = until("Prometheus recovery", prom.ready, 15)

    def acknowledged():
        after = snapshot()
        return after if (after and proof.progressed(report["before"], after)
                         and all(not stream["pending"] for stream in after.values())
                         and after["HARNESS_RUNS"]["deliveries"] > after["HARNESS_RUNS"]["seq"]) else None

    report["after"] = until("JetStream acknowledgement", acknowledged, 20)
    print("verified", cluster.name, sorted(workers), flush=True)


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("image")
    args.add_argument("output", type=Path)
    args.add_argument("--rounds", type=int, choices=range(1, 11), default=2)
    args.add_argument("--inspect", action="store_true")
    args.add_argument("--crash-at", choices=("held", "inflight"), default="inflight")
    args.add_argument("--prometheus-image", default=telemetry.IMAGE)
    options = args.parse_args()
    require(all(not tag.startswith("-") and ":" in tag.rsplit("/", 1)[-1]
                for tag in (options.image, options.prometheus_image)),
            "specify a tagged local image")
    os.umask(0o077)
    out = options.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    for index in range(1, options.rounds + 1):
        report = dict(inspect=options.inspect, crash_at=options.crash_at, image=options.image, prometheus_image=options.prometheus_image, started=time.time(), passed=False, round=index)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                cluster = Cluster(Path(tmp), options.image, LANES)
                report["cluster"] = cluster.name
                print("round", index, cluster.name, flush=True)
                with cluster.isolated(IMAGES + (options.prometheus_image,)):
                    report["prometheus_image_id"] = cluster.run("docker", "image", "inspect", options.prometheus_image,
                                                                "--format", "{{.Id}}")
                    report["image_id"] = cluster.run("docker", "image", "inspect", options.image,
                                                     "--format", "{{.Id}}")
                    measure_round(cluster, report)
            report["passed"] = True
        finally:
            report["ended"] = time.time()
            (out / f"round-{index}.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
