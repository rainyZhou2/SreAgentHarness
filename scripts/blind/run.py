#!/usr/bin/env python3
"""Run one cold, randomized trial. Only the injector knows the draw."""

import argparse
import hashlib
import http.client
import json
import os
import secrets
import ssl
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlsplit

from cluster import Cluster, HERE, KEYS

REPO = HERE.parents[1]
ORDER = b'{"order":42,"total":19}'


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


class Traffic:
    def __init__(self, url, ca):
        self.port = urlsplit(url).port
        self.context = ssl.create_default_context(cafile=str(ca))
        self.stop = threading.Event()
        self.samples = []
        self.error = None

    def get(self, path):
        conn = http.client.HTTPSConnection("127.0.0.1", self.port, context=self.context, timeout=5)
        try:
            conn.request("GET", "/" + path)
            res = conn.getresponse()
            body = res.read(4096)
            if path == "dependencies":
                require(res.status == 200, "missing dependency observations")
                return json.loads(body)
            require((res.status == 200 and body == ORDER) or (res.status == 503 and body == b""),
                    "unexpected checkout response")
            return dict(at=time.time(), status=res.status, route=res.getheader("X-Sre-Route"),
                        version=res.getheader("X-Sre-Version"))
        finally:
            conn.close()

    def load(self):
        try:
            while not self.stop.is_set() and len(self.samples) < 4096:
                self.samples.append(self.get("order"))
                self.stop.wait(0.16)
        except Exception as exc:
            self.error = exc
            self.stop.set()

    @contextmanager
    def running(self):
        thread = threading.Thread(target=self.load)
        thread.start()
        try:
            yield
        finally:
            self.stop.set()
            thread.join(timeout=7)
            require(not thread.is_alive() and len(self.samples) < 4096, "traffic limits exceeded")
            if self.error:
                raise self.error

    def verify(self, name, status, route, count=20):
        points = [self.get("order") for _ in range(count)]
        print(name, status, route, sum(p["status"] == status and p["route"] == route for p in points),
              "/", count, flush=True)
        require(all(p["status"] == status and p["route"] == route for p in points), name)
        return points

    def converge(self, down=None):
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline and not self.stop.is_set():
            if self.get("dependencies") == {key: key != down for key in (*KEYS, "reserve")}:
                return
            self.stop.wait(0.2)
        raise RuntimeError("service endpoints did not converge")


def run_phase(phase, root, binary, model, socket, out):
    env = dict(HARNESS_BLIND_PHASE=phase, HARNESS_BLIND_DIR=str(root),
               HARNESS_BLIND_MODEL=model, HARNESS_BLIND_SOCKET=str(socket), PATH=os.environ["PATH"])
    start = time.monotonic()
    subprocess.run([str(binary), "-test.v", "-test.run=^TestKubernetesBlind$", "-test.timeout=2m"],
                   cwd=root, env=env, check=True, timeout=130)
    receipt = json.loads((root / (phase + ".json")).read_text())
    receipt["elapsed_s"] = round(time.monotonic() - start, 3)
    (out / (phase + ".json")).write_text(json.dumps(receipt, indent=2))
    return receipt


def verify_patch(cluster, receipt, key, before, after):
    obj = json.loads(cluster.kube("get", "cm", "routes", "-o", "json"))
    require(receipt["Key"] == key and receipt["Before"] == before and receipt["After"] != before
            and receipt["UID"] == obj["metadata"]["uid"] and receipt["After"] == obj["metadata"]["resourceVersion"]
            and obj["data"] == {k: after if k == key else "primary" for k in KEYS}, "unexpected ConfigMap change")
    return receipt["After"]


def trial(cluster, traffic, phase, report):
    traffic.converge()
    report["baseline"] = traffic.verify("baseline", 200, "primary")
    version = report["baseline"][-1]["version"]
    key = secrets.choice(KEYS)
    nonce = secrets.token_hex(16)
    report["commitment"] = hashlib.sha256((nonce + key).encode()).hexdigest()
    print("sealed draw", report["commitment"], flush=True)
    try:
        cluster.connect(key, False)
        traffic.converge(key)
        report["fault"] = traffic.verify("outage", 503, "primary")
        incident = phase("incident")
        version = verify_patch(cluster, incident, key, version, "reserve")
        traffic.converge(key)
        report["recovery"] = traffic.verify("mitigation", 200, "fallback")
        proof = incident["Checkpoint"]
        require(proof.get("correction_id") and proof.get("claim") and len(proof["trials"]) == 2,
                "missing root cause evidence")
        cluster.connect(key, True)
        traffic.converge()
        report["diverted"] = traffic.verify("dependency restored", 200, "fallback")
        repair = phase("correction")
        version = verify_patch(cluster, repair, key, version, "adaptive")
        require(proof["correction_id"] == repair["WorkID"], "unrelated repair")
        require(repair["Checkpoint"]["phase"] == "accepted" and repair["Checkpoint"]["verdict"] == "passed"
                and repair["Replay"]["verdict"] == "passed" and repair["Replay"]["fact_id"]
                and repair["Replay"]["sample"]["version"] == version
                and repair["Replay"]["sample"]["action_id"] == repair["ActionID"], "missing replay receipt")
        report["return"] = traffic.verify("correction", 200, "primary")
        cluster.connect(key, False)
        traffic.converge(key)
        report["repeat"] = traffic.verify("second outage", 200, "fallback")
        cluster.connect(key, True)
        traffic.converge()
        report["final"] = traffic.verify("final return", 200, "primary")
        require(all(p["version"] == version for k in ("return", "repeat", "final") for p in report[k]),
                "unplanned change during recurrence")
    finally:
        report.update(draw=key, nonce=nonce)
        print("draw revealed", key, flush=True)


def main():
    args = argparse.ArgumentParser()
    args.add_argument("image")
    args.add_argument("output", type=Path)
    args.add_argument("--model", default="ai/qwen2.5:1.5B-F16")
    options = args.parse_args()
    socket = Path.home() / "Library/Containers/com.docker.docker/Data/inference.sock"
    require(socket.is_socket(), "Docker Model Runner socket is required")
    require(not options.image.startswith("-") and ":" in options.image, "specify a tagged local image")
    os.umask(0o077)
    out = options.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    report = dict(model=options.model, passed=False, started=time.time())
    try:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            binary = root / "driver"
            subprocess.run(["go", "test", "-tags", "kube_blind", "-c", "-o", str(binary), "./plugins/sre"],
                           cwd=REPO, check=True, timeout=180)
            cluster = Cluster(root, options.image)
            report["image"] = cluster.run("docker", "image", "inspect", options.image, "--format", "{{.Id}}")
            with cluster.isolated() as api:
                endpoints = cluster.deploy()
                (root / "endpoints.json").write_text(json.dumps(dict(endpoints, api=api)))
                traffic = Traffic(endpoints["live"], root / "tls.crt")
                report["samples"] = traffic.samples
                with traffic.running():
                    trial(cluster, traffic, lambda p: run_phase(p, root, binary, options.model, socket, out), report)
        changes = {k: report[k][-1]["version"] for k in ("baseline", "recovery", "final")}
        require(len(set(changes.values())) == 3, "missing route revisions")
        samples = report["samples"]
        require(any(s["status"] == 503 for s in samples), "background probe missed outage")
        for k in ("recovery", "final"):
            window = [s for s in samples if s["version"] == changes[k]]
            require(len(window) >= 20 and all(s["status"] == 200 for s in window),
                    "failed background probe on " + k)
        require(all(s["version"] in changes.values() for s in samples), "unexpected revision")
        report["passed"] = True
    finally:
        report["ended"] = time.time()
        (out / "report.json").write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
