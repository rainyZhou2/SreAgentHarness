import hashlib
import json
import re
import shlex
import tarfile


def read_entry(archive, name):
    entries = [item for item in archive if item.name == name]
    if len(entries) != 1 or not entries[0].isfile() or entries[0].size > 2 * 1024 * 1024:
        raise ValueError("missing, duplicate or invalid bundle entry")
    with archive.extractfile(entries[0]) as src:
        return src.read()


def identity(bundle, image):
    with tarfile.open(bundle, "r:") as archive:
        manifest = json.loads(read_entry(archive, "manifest.json"))
        configs = [record["Config"] for record in manifest if image in (record.get("RepoTags") or [])]
        if len(configs) != 1 or not re.fullmatch("blobs/sha256/[0-9a-f]{64}", configs[0]):
            raise ValueError("expected one fixed OCI image")
        raw = read_entry(archive, configs[0])
        digest = hashlib.sha256(raw).hexdigest()
        config = json.loads(raw)
        if (configs[0] != "blobs/sha256/" + digest or config.get("os") != "linux"
                or config.get("architecture") != "arm64"):
            raise ValueError("bundle configuration does not match the platform or digest")
        return "sha256:" + digest


def imported(status, image, expected):
    if expected != status["id"] or image not in status["repoTags"]:
        raise ValueError("node image mismatch")
    return [expected, *(status.get("repoDigests") or [])]


def inventory(lab, image, expected):
    result = {}
    for node in lab.nodes:
        raw = lab.shell(node, "k3s crictl inspecti " + shlex.quote(image)).stdout
        result[node] = imported(json.loads(raw)["status"], image, expected)
    return result


def check(pod, image, identifiers):
    if pod["image"] != image or pod["image_id"] not in identifiers:
        raise ValueError("unexpected image on live replica")


def verify(report, inventory):
    for phase in ("initial", "final"):
        for replicas in report[phase].values():
            for pod in replicas.values():
                check(pod, report["image"], inventory[pod["node"]])
