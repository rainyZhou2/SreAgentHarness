"""Own an isolated Lima home and three hardware-virtualized Kubernetes nodes."""

import concurrent.futures
import hashlib
import ipaddress
import json
import os
import re
import secrets
import subprocess
import time
from pathlib import Path


def machine_name(name):
    if not re.fullmatch(r"ha-[0-9a-f]{6}-[012]", name):
        raise ValueError("unknown lab machine")
    return name


def verify_nodes(nodes, bindings):
    ids = {n["metadata"]["uid"] for n in nodes}
    if (len(nodes) != 3 or len(bindings) != 3 or len(ids) != 3 or not all(ids)
            or {n["metadata"]["name"] for n in nodes} != set(bindings)):
        raise ValueError("expected exactly three owned nodes")
    for ids in zip(*bindings.values()):
        if len(set(ids)) != 3 or not all(ids):
            raise ValueError("machine or kernel shared between nodes")
    result = {}
    for node in nodes:
        name = node["metadata"]["name"]
        status = node["status"]
        info = status["nodeInfo"]
        if (info["machineID"], info["bootID"]) != bindings[name]:
            raise ValueError("unverified VM identity")
        if not any(c["type"] == "Ready" and c["status"] == "True" for c in status["conditions"]):
            raise ValueError("node unavailable")
        result[name] = dict(uid=node["metadata"]["uid"], machine=info["machineID"], boot=info["bootID"])
    return result


def wait_for(check, timeout, label):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = check()
        if value:
            return value
        time.sleep(1)
    raise TimeoutError(label)


def sha(path):
    h = hashlib.sha256()
    with path.open("rb") as src:
        for block in iter(lambda: src.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


class Lab:
    def __init__(self, root):
        self.root = Path(root).resolve(strict=True)
        if self.root.parent != Path("/private/tmp") or not re.fullmatch(r"sre-vm\.[A-Za-z0-9]{6}", self.root.name):
            raise ValueError("private lab root required")
        st = self.root.stat()
        if st.st_uid != os.getuid() or st.st_mode & 0o077:
            raise ValueError("unsafe directory")
        self.home = self.root / "lm"
        if self.home.is_symlink():
            raise ValueError("unexpected Lima home")
        self.env = {k: os.environ[k] for k in ("HOME", "PATH")}
        self.env["LIMA_HOME"] = str(self.home)
        self.state = self.root / "machines.json"

    def initialize(self, image):
        if self.home.exists() and any(self.home.iterdir()):
            raise ValueError("use a new Lima home")
        image = Path(image).resolve(strict=True)
        if self.root not in image.parents:
            raise ValueError("use a local verified guest image")
        name = "ha-" + secrets.token_hex(3)
        self.home.mkdir(mode=0o700, exist_ok=True)
        with self.state.open("x") as f:
            json.dump(dict(name=name, image=str(image)), f)
        for node in self.nodes:
            self.config(node).write_text(self.template(image, node))

    @property
    def nodes(self):
        prefix = json.loads(self.state.read_text())["name"]
        return [machine_name(f"{prefix}-{i}") for i in range(3)]

    def config(self, node):
        return self.root / (machine_name(node) + ".yaml")

    def template(self, image, node):
        return f"""vmType: vz
cpus: 3
memory: 3500MiB
disk: 9GiB
images:
- location: {json.dumps(str(image))}
  arch: aarch64
networks:
- lima: user-v2
ssh:
  loadDotSSHPubKeys: false
containerd:
  system: false
  user: false
mounts:
- location: "{self.root}/in"
  mountPoint: /opt/lab
  writable: false
- location: "{self.root}/data"
  mountPoint: /srv/blind-artifacts
  writable: true
portForwards:
- guestPort: 6443
  hostPort: {16443 + self.nodes.index(node)}
  hostIP: 127.0.0.1
- guestIP: 0.0.0.0
  proto: any
  ignore: true
provision:
- mode: dependency
  skipDefaultDependencyResolution: true
  script: |
    #!/bin/sh
    set -eu
    test -s /opt/lab/k3s
    command -v iptables
- mode: system
  script: |
    #!/bin/sh
    set -eu
    echo "127.0.1.1 $(hostname)" >> /etc/hosts
    systemctl disable --now docker.socket docker.service containerd.service
    echo {node} > /etc/harness-lab
"""

    def lima(self, *args, data=None, timeout=40, check=True):
        return subprocess.run(["limactl", *args], cwd=self.root, env=self.env, input=data, timeout=timeout,
                              text=True, stdout=subprocess.PIPE, check=check)

    def shell(self, node, script, data=None, timeout=60, check=True):
        if node not in self.nodes:
            raise ValueError("unknown lab member")
        cmd = 'set -eu; test "$(cat /etc/harness-lab)" = ' + node + '; ' + script
        return self.lima("shell", "--workdir=/", node, "sudo", "bash", "-c", cmd, data=data,
                         timeout=timeout, check=check)

    def boot(self, node):
        self.lima("start", "--tty=false", "--timeout=240s", str(self.config(node)), timeout=275)
        return self.identity(node)

    def identity(self, node):
        result = self.shell(node, "cat /etc/machine-id /proc/sys/kernel/random/boot_id; ip -j -4 route show default")
        machine, boot, routes = result.stdout.strip().split("\n", 2)
        route = json.loads(routes)[0]
        ip = ipaddress.ip_address(route["prefsrc"])
        if not ip.is_private or ip.is_loopback:
            raise ValueError("private VM network required")
        return dict(machine=machine, boot=boot, ip=str(ip), gateway=route["gateway"], iface=route["dev"])

    def start(self):
        first, *rest = self.nodes
        ids = {first: self.boot(first)}
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            ids.update(zip(rest, pool.map(self.boot, rest)))
        return ids

    def destroy(self):
        if not self.state.is_file():
            return
        for node in reversed(self.nodes):
            if not (self.home / node).is_dir():
                continue
            self.lima("delete", "--force", node, timeout=120)
        if self.lima("list", "--json").stdout.strip():
            raise RuntimeError("unexpected remaining guests")
