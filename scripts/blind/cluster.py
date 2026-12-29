"""Own a single-use local kind context, its credentials and port forwards."""

import base64
import hashlib
import json
import os
import secrets
import re
import time
import subprocess
from contextlib import ExitStack, contextmanager
from pathlib import Path

HERE = Path(__file__).resolve().parent
KEYS = ("inventory", "pricing")
MODES = ("primary", "reserve", "adaptive")
PORT = 8443
PYTHON = "python:3.12-slim"


def sha(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


class Cluster:
    def __init__(self, root, image, lanes=("",)):
        if (not lanes or len(set(lanes)) != len(lanes) or len(lanes) > 4
                or lanes != ("",) and not all(re.fullmatch("[a-z]{1,12}-", lane) for lane in lanes)):
            raise ValueError("invalid checkout lanes")
        self.lanes = lanes
        self.root = root
        self.image = image
        self.name = "sre-blind-" + secrets.token_hex(6)
        self.env = {k: os.environ[k] for k in ("HOME", "PATH")}
        self.env.update(KUBECONFIG=str(root / "config"), KIND_EXPERIMENTAL_PROVIDER="docker")
        self.stack = ExitStack()
        self.context = "kind-" + self.name
        self.model_relay = None

    def run(self, *args, data=None, timeout=50):
        return subprocess.run(args, input=data, env=self.env, cwd=self.root, check=True,
                              text=True, stdout=subprocess.PIPE, timeout=timeout).stdout.strip()

    def kube(self, *args, data=None):
        return self.run("kubectl", "--context", self.context, "-n", "blind",
                        "--request-timeout=45s", *args, data=data)

    def apply(self, kind, name, **fields):
        resource = dict(apiVersion="v1", kind=kind, metadata=dict(name=name), **fields)
        self.kube("create", "-f", "-", data=json.dumps(resource))

    def topology(self):
        if self.lanes == ("",):
            return []
        # Share only a fresh artifact directory between the two disposable kind nodes.
        artifacts = self.root / "artifacts"
        artifacts.mkdir()
        artifacts.chmod(0o777)
        worker = dict(role="worker", extraMounts=[dict(hostPath=str(artifacts), containerPath="/srv/blind-artifacts")])
        spec = dict(kind="Cluster", apiVersion="kind.x-k8s.io/v1alpha4",
                    nodes=[{"role":"control-plane"}, worker, worker])
        (self.root / "kind.json").write_text(json.dumps(spec))
        return ["--config", "kind.json"]

    @contextmanager
    def isolated(self, images=()):
        with self.stack:
            endpoint = self.run("docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
            if not endpoint.startswith("unix:///") or self.name in self.run("kind", "get", "clusters").split():
                raise RuntimeError("Requires a local Docker socket and fresh kind cluster")
            node = "kindest/node:v1.35.0"
            platform = self.run("docker", "image", "inspect", node, "--format", "{{.Os}}/{{.Architecture}}")
            self.run("docker", "image", "save", "--platform", platform, "-o", "images.tar",
                     PYTHON, self.image, *images, timeout=120)
            self.stack.callback(self.run, "kind", "delete", "cluster", "--name", self.name, timeout=150)
            self.run("kind", "create", "cluster", "--name", self.name, "--image", node, *self.topology(),
                     "--kubeconfig", self.env["KUBECONFIG"], "--wait", "150s", timeout=230)
            cfg = json.loads(self.kube("config", "view", "--minify", "--raw", "-o", "json"))
            api = cfg["clusters"][0]["cluster"]
            if cfg["current-context"] != self.context or not api["server"].startswith("https://127.0.0.1:"):
                raise RuntimeError("unexpected Kubernetes context")
            (self.root / "api.crt").write_bytes(base64.b64decode(api["certificate-authority-data"]))
            self.run("kind", "load", "image-archive", "--name", self.name, "images.tar", timeout=240)
            self.prepare()
            yield api["server"]

    def stop_worker(self, node, container):
        if node not in (self.name + "-worker", self.name + "-worker2") or not re.fullmatch("[0-9a-f]{64}", container):
            raise ValueError("worker not on a disposable node")
        self.run("docker", "exec", node, "ctr", "-n", "k8s.io", "tasks", "kill",
                 "--signal", "SIGKILL", container, timeout=10)

    def prepare(self):
        self.kube("create", "namespace", "blind")
        self.kube("label", "namespace", "blind", "pod-security.kubernetes.io/enforce=restricted")
        for lane in self.lanes:
            reader = lane + "reader"
            self.kube("create", "serviceaccount", reader)
            self.kube("create", "role", reader, "--resource=configmaps", "--resource-name=" + lane + "routes", "--verb=get")
            self.kube("create", "rolebinding", reader, "--role=" + reader, "--serviceaccount=blind:" + reader)
        if self.lanes == ("",):
            self.kube("create", "serviceaccount", "writer")
            self.bind_writer("blind:writer")
            (self.root / "writer").write_text(self.kube("create", "token", "writer", "--duration=15m"))

    def bind_writer(self, account):
        self.kube("create", "role", "writer", "--resource=configmaps", "--verb=get,patch",
                  *("--resource-name=" + lane + "routes" for lane in self.lanes))
        self.kube("create", "rolebinding", "writer", "--role=writer", "--serviceaccount=" + account)

    def service(self, name, target):
        self.apply("Service", name, spec=dict(selector=dict(app=target), ports=[dict(port=PORT)]))

    def connect(self, key, up, lane="", fault="unreachable"):
        if key not in KEYS or lane not in self.lanes:
            raise ValueError("unknown dependency")
        if fault not in ("unreachable", "bad_response") or (not lane and fault != "unreachable"):
            raise ValueError("unknown fault")
        faulty = lane + "corrupt" if fault == "bad_response" else "none"
        patch = {"spec": {"selector": {"app": lane + "backend-" + key if up else faulty}}}
        if lane and not up:
            self.kube("patch", "service", lane + "replay-" + key, "--type=merge", "-p", json.dumps(patch))
        self.kube("patch", "service", lane + key, "--type=merge", "-p", json.dumps(patch))

    def pod(self, name, mode, mounts, env, lane=""):
        observer = mode == "observer"
        security = dict(allowPrivilegeEscalation=False, readOnlyRootFilesystem=True, capabilities={"drop": ["ALL"]})
        container = dict(name="app", securityContext=security, image=self.image if observer else PYTHON,
                         imagePullPolicy="Never", command=["/harness-observer"] if observer else
                         ["python", "-B", "/src/bridge.py" if mode == "bridge" else "/src/checkout.py"], env=env,
                         readinessProbe=dict(httpGet=dict(scheme="HTTPS", path="/readyz" if observer else "/ready",
                                                          port=PORT), periodSeconds=2, timeoutSeconds=2),
                         volumeMounts=[dict(name=k, mountPath="/" + k, readOnly=k != "data") for k in mounts])
        spec = dict(automountServiceAccountToken=mode == "live",
                    serviceAccountName=lane + "reader" if mode == "live" else "default",
                    securityContext=dict(runAsUser=65532, runAsGroup=65532, runAsNonRoot=True,
                                         fsGroup=65532, seccompProfile={"type": "RuntimeDefault"}),
                    containers=[container], volumes=[dict(name=k, **v) for k, v in mounts.items()])
        spec.update(self.network_options(lane))
        self.kube("create", "-f", "-", data=json.dumps(dict(apiVersion="v1", kind="Pod",
                  metadata=dict(name=name, labels=dict(app=name)), spec=spec)))

    def network_options(self, lane):
        return {}

    def deploy(self):
        names = [mode + str(i) for mode in MODES for i in range(2)]
        hosts = ["live", "history", "reserve", "disconnected", *KEYS, *names]
        if self.lanes != ("",):
            hosts.extend(["corrupt", *("replay-" + k for k in KEYS)])
        services = [lane + name for lane in self.lanes for name in [*hosts, *("observer-" + k for k in KEYS)]]
        sans = "IP:127.0.0.1,DNS:bridge.blind,DNS:prometheus.blind," + ",".join("DNS:" + name for name in services)
        if self.model_relay:
            sans += ",IP:" + self.model_relay.gateway
        (self.root / "openssl.cnf").write_text(
            "[req]\ndistinguished_name=dn\nx509_extensions=ext\n[dn]\n[ext]\nsubjectAltName=" + sans + "\n")
        self.run("openssl", "req", "-config", "openssl.cnf", "-x509", "-newkey", "ec",
                 "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-subj", "/CN=blind",
                 "-keyout", "tls.key", "-out", "tls.crt", "-days", "1")
        self.kube("create", "secret", "tls", "tls", "--key=tls.key", "--cert=tls.crt")
        self.kube("create", "configmap", "trust", "--from-file=ca.crt=tls.crt")
        self.kube("create", "configmap", "src", "--from-file=" + str(HERE / "checkout.py"),
                    "--from-file=" + str(HERE / "workload_server.py"))
        (self.root / "token").write_text(secrets.token_hex(32))
        self.kube("create", "secret", "generic", "auth", "--from-file=token")
        for lane in self.lanes:
            self.deploy_lane(lane, hosts, names)
        self.wait_ready()
        endpoints = {lane + "live": self.forward(lane + "live") for lane in self.lanes}
        if self.lanes == ("",):
            for k in KEYS:
                endpoints["observer-" + k] = self.forward("observer-" + k)
        return endpoints

    def wait_ready(self):
        try:
            self.kube("wait", "--for=condition=Ready", "--timeout=40s", "pods", "--all")
        except subprocess.CalledProcessError:
            print(self.kube("get", "pods"))
            raise

    def deploy_lane(self, lane, hosts, names):
        self.apply("ConfigMap", lane + "routes", data={k: "primary" for k in KEYS})
        uid = self.kube("get", "cm", lane + "routes", "-o", "jsonpath={.metadata.uid}")
        for host in hosts:
            target = "backend-" + host if host in (*KEYS, "reserve") else "live" if host == "history" else host
            self.service(lane + host, lane + target)
        tls = {"secret": {"secretName": "tls"}}
        backends = ["backend-" + k for k in (*KEYS, "reserve")]
        for name in [*backends, "live", *names, *(["corrupt"] if lane else [])]:
            mode = "backend" if name in backends else name.rstrip("01")
            self.pod(lane + name, mode, dict(tls=tls, src={"configMap": {"name": "src"}}), [
                dict(name="LANE", value=lane), dict(name="MODE", value=mode), dict(name="DIGEST", value=sha(mode.encode())),
                dict(name="POD_UID", valueFrom={"fieldRef": {"fieldPath": "metadata.uid"}})], lane)
        for key in KEYS:
            name = lane + "observer-" + key
            self.service(name, name)
            config = dict(tenant="blind", actor="verifier", environment="staging", subject=f"service://blind/{lane}checkout",
                          target=f"configmap://blind/{lane}routes", target_uid=uid, field="data." + key, objective="errors",
                          review_stage="apply", metrics=f"https://{lane}history:8443", query="checkout_errors",
                          canary=f"https://{lane}live:8443", path="/" + key, samples=20,
                          expected=sha(b'{"order":42,"total":19}'),
                          variants=[dict(value=m, digest=sha(m.encode()),
                                         urls=[f"https://{lane}{m}{i}:8443" for i in range(2)]) for m in MODES])
            if lane:
                from telemetry import ORIGIN, error_query
                config.update(metrics=ORIGIN, query=error_query(lane + "checkout"))
            self.apply("ConfigMap", name, data={"config.json": json.dumps(config)})
            self.pod(name, "observer", dict(tls=tls, auth={"secret": {"secretName": "auth"}},
                     trust={"configMap": {"name": "trust"}}, config={"configMap": {"name": name}},
                     data={"emptyDir": {"sizeLimit": "32Mi"}}), [])

    def forward(self, name, namespace="blind", port=8443, resource="pod", scheme="https"):
        log = self.root / (name + "-" + secrets.token_hex(4) + ".log")
        output = self.stack.enter_context(log.open("w"))
        proc = subprocess.Popen(["kubectl", "--context", self.context, "-n", namespace,
                                 "port-forward", "--address=127.0.0.1", resource + "/" + name, ":" + str(port)],
                                env=self.env, stdout=output, text=True)

        def stop():
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)

        self.stack.callback(stop)
        deadline = time.monotonic() + 15
        while not log.stat().st_size and proc.poll() is None:
            if time.monotonic() >= deadline:
                raise TimeoutError(name)
            time.sleep(0.05)
        line = log.read_text().partition("\n")[0]
        if not line.startswith("Forwarding from 127.0.0.1:"):
            raise RuntimeError(name)
        port = int(line.split()[2].split(":")[1])
        return scheme + "://127.0.0.1:" + str(port)
