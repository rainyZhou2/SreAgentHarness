"""Exercise live incidents, quorum loss and fenced primary replacement in three disposable Lima VMs."""

import argparse
import json
import os
import re
import secrets
import shutil
import subprocess
from pathlib import Path

import distributed
import telemetry
from cluster import HERE
from release_lab import Release
from vmlab import control, images, partition, postgres
from vmlab.cluster import GuestCluster
from vmlab.guests import Lab, sha


def copy_inputs(root, inputs):
    digests = json.loads((inputs / "sha256.json").read_text())
    names = {"guest.raw.gz", "k3s", "images.tar.zst", "bundle.tar"}
    if set(digests) != names:
        raise ValueError("unexpected input manifest")
    (root / "in").mkdir()
    (root / "data").mkdir()
    (root / "data").chmod(0o777)
    for name in sorted(names):
        target = root / name if name == "guest.raw.gz" else root / "in" / name
        shutil.copyfile(inputs / name, target)
        if sha(target) != digests[name]:
            raise ValueError(f"wrong digest for {name}")
        target.chmod(0o444)
    return digests


def exercise(lab, image, report):
    lab.initialize(lab.root / "guest.raw.gz")
    lab.start()
    report["nodes"] = control.install(lab)
    report["images"] = images.inventory(lab, image, report["config_digest"])
    report["clocks"] = control.clock_bounds(lab)
    root = lab.root / "run"
    root.mkdir()
    cluster = GuestCluster(lab, root, image)
    with cluster.stack:
        cluster.kube("scale", "deployment", "coredns", "-n", "kube-system", "--replicas=3")
        cluster.kube("rollout", "status", "deployment/coredns", "-n", "kube-system", "--timeout=40s")
        cluster.prepare()
        release = Release(cluster)
        report["blind"] = dict(inspect=True, crash_at="held", cluster=cluster.name, image=image,
                               prometheus_image=telemetry.IMAGE)
        distributed.measure_round(cluster, report["blind"], release)
        images.verify(report["blind"], report["images"])
        report["quorum"] = {}
        partition.partition(release, report["quorum"])
        report["postgres"] = {}
        postgres.standby(release, report["postgres"])
        postgres.failover(release, report["postgres"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image")
    parser.add_argument("inputs", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"local\.test/[a-z0-9._/-]+:[a-zA-Z0-9._-]+", args.image):
        parser.error("expected local.test image with a fixed tag")
    os.umask(0o077)
    args.output.mkdir(parents=True, exist_ok=False)
    root = Path("/private/tmp") / ("sre-vm." + secrets.token_hex(3))
    root.mkdir(mode=0o700)
    lab = Lab(root)
    report = dict(passed=False, topology="3 Lima VMs on one host")
    try:
        report["inputs"] = copy_inputs(root, args.inputs)
        report["config_digest"] = images.identity(root / "in" / "bundle.tar", args.image)
        subprocess.run(["go", "build", "-o", str(root / "jetprobe"), "./scripts/blind/jetprobe"],
                       cwd=HERE.parents[1], timeout=180, check=True)
        exercise(lab, args.image, report)
        report["passed"] = True
    finally:
        try:
            lab.destroy()
            shutil.rmtree(root)
        finally:
            (args.output / "result.json").write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
