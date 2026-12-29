import json
import time

from .guests import verify_nodes, wait_for


UNIT = """[Unit]
After=network-online.target
Wants=network-online.target
[Service]
Type=notify
ExecStart=/usr/local/bin/k3s server
Delegate=yes
KillMode=process
Restart=on-failure
RestartSec=5
TimeoutStartSec=180
LimitNOFILE=1048576
[Install]
WantedBy=multi-user.target
"""


def configure(lab, node, ip, upstream=None, token=None):
    common = {"node-name": node, "node-ip": ip, "advertise-address": ip,
              "disable": ["traefik", "servicelb", "metrics-server", "local-storage"],
              "flannel-backend": "vxlan", "write-kubeconfig-mode": "0600",
              "secrets-encryption": True, "etcd-snapshot-retention": 2,
              "kubelet-arg": ["image-gc-high-threshold=85", "image-gc-low-threshold=75"]}
    if upstream:
        common.update(server="https://" + upstream + ":6443", token=token)
    else:
        common["cluster-init"] = True
    script = """umask 077
        test ! -e /etc/rancher/k3s/config.yaml
        install -m 755 /opt/lab/k3s /usr/local/bin/k3s
        mkdir -p /var/lib/rancher/k3s/agent/images /etc/rancher/k3s
        ln -s /opt/lab/images.tar.zst /var/lib/rancher/k3s/agent/images/core.tar.zst
        cat > /etc/rancher/k3s/config.yaml
        printf '%s' '""" + UNIT + """' > /etc/systemd/system/k3s.service
        systemctl daemon-reload
        systemctl enable --now k3s"""
    lab.shell(node, script, data=json.dumps(common), timeout=210)
    wait_for(lambda: lab.shell(node, "k3s kubectl get --raw /readyz", check=False).stdout.strip() == "ok",
             120, "Kubernetes readiness")


def preload(lab, node):
    lab.shell(node, "k3s ctr images import --platform linux/arm64 /opt/lab/bundle.tar", timeout=180)


def local_config(lab, node):
    result = lab.shell(node, "k3s kubectl config view --raw -o json")
    config = json.loads(result.stdout)
    server, = config["clusters"]
    context, = config["contexts"]
    if server["cluster"]["server"] != "https://127.0.0.1:6443":
        raise ValueError("expected loopback kubeconfig")
    server["cluster"]["server"] = "https://127.0.0.1:" + str(16443 + lab.nodes.index(node))
    context["name"] = config["current-context"] = lab.nodes[0][:-2]
    return config


def inspect(lab, identities):
    bound = {k: (v["machine"], v["boot"]) for k, v in identities.items()}

    def check():
        raw = lab.shell(lab.nodes[0], "k3s kubectl get nodes -o json").stdout
        try:
            return verify_nodes(json.loads(raw)["items"], bound)
        except ValueError:
            return None

    return wait_for(check, 80, "node identity and readiness")


def install(lab):
    ids = {node: lab.identity(node) for node in lab.nodes}
    if any(len({info[key] for info in ids.values()}) != 3 for key in ("machine", "boot", "ip")):
        raise ValueError("VM identities overlap")
    first, *others = lab.nodes
    configure(lab, first, ids[first]["ip"])
    token = lab.shell(first, "cat /var/lib/rancher/k3s/server/node-token").stdout.strip()
    if not token.startswith("K10"):
        raise ValueError("unverified join configuration")
    for node in others:
        configure(lab, node, ids[node]["ip"], ids[first]["ip"], token)
    identity = inspect(lab, ids)
    for node in lab.nodes:
        preload(lab, node)
    if identity != inspect(lab, ids):
        raise ValueError("identity changed while loading images")
    return identity


def clock_bounds(lab):
    result = {}
    for node in lab.nodes:
        intervals = []
        for _ in range(3):
            start = time.time_ns()
            sample = int(lab.shell(node, "date +%s%N", timeout=8).stdout)
            end = time.time_ns()
            intervals.append((sample - end, sample - start))
        lower = max(pair[0] for pair in intervals)
        upper = min(pair[1] for pair in intervals)
        if lower > upper:
            raise RuntimeError("unstable guest clock")
        result[node] = {"offset_ns": [lower, upper], "observations": intervals}
    return result
