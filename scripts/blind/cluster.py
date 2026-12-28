"""Own a single-use local kind context, its credentials and port forwards."""

import base64
import hashlib
import json
import os
import secrets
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
    def __init__(self, root, image):
        self.root = root
        self.image = image
        self.name = "sre-blind-" + secrets.token_hex(6)
        self.env = {k: os.environ[k] for k in ("HOME", "PATH")}
        self.env.update(KUBECONFIG=str(root / "config"), KIND_EXPERIMENTAL_PROVIDER="docker")
        self.stack = ExitStack()

    def run(self, *args, data=None, timeout=50):
        return subprocess.run(args, input=data, env=self.env, cwd=self.root, check=True,
                              text=True, stdout=subprocess.PIPE, timeout=timeout).stdout.strip()

    def kube(self, *args, data=None):
        return self.run("kubectl", "--context", "kind-" + self.name, "-n", "blind",
                        "--request-timeout=30s", *args, data=data)

    def apply(self, kind, name, **fields):
        resource = dict(apiVersion="v1", kind=kind, metadata=dict(name=name), **fields)
        self.kube("create", "-f", "-", data=json.dumps(resource))

    @contextmanager
    def isolated(self):
        with self.stack:
            endpoint = self.run("docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
            if not endpoint.startswith("unix:///") or self.name in self.run("kind", "get", "clusters").split():
                raise RuntimeError("Requires a local Docker socket and fresh kind cluster")
            node = "kindest/node:v1.35.0"
            platform = self.run("docker", "image", "inspect", node, "--format", "{{.Os}}/{{.Architecture}}")
            self.run("docker", "image", "save", "--platform", platform, "-o", "images.tar",
                     PYTHON, self.image, timeout=120)
            self.stack.callback(self.run, "kind", "delete", "cluster", "--name", self.name, timeout=150)
            self.run("kind", "create", "cluster", "--name", self.name, "--image", node,
                     "--kubeconfig", self.env["KUBECONFIG"], "--wait", "150s", timeout=230)
            cfg = json.loads(self.kube("config", "view", "--minify", "--raw", "-o", "json"))
            api = cfg["clusters"][0]["cluster"]
            if cfg["current-context"] != "kind-" + self.name or not api["server"].startswith("https://127.0.0.1:"):
                raise RuntimeError("unexpected Kubernetes context")
            (self.root / "api.crt").write_bytes(base64.b64decode(api["certificate-authority-data"]))
            self.run("kind", "load", "image-archive", "--name", self.name, "images.tar", timeout=120)
            self.kube("create", "namespace", "blind")
            self.kube("label", "namespace", "blind", "pod-security.kubernetes.io/enforce=restricted")
            for role, verbs in (("reader", "get"), ("writer", "get,patch")):
                self.kube("create", "serviceaccount", role)
                self.kube("create", "role", role, "--resource=configmaps", "--resource-name=routes", "--verb=" + verbs)
                self.kube("create", "rolebinding", role, "--role=" + role, "--serviceaccount=blind:" + role)
            (self.root / "writer").write_text(self.kube("create", "token", "writer", "--duration=15m"))
            yield api["server"]

    def service(self, name, target):
        self.apply("Service", name, spec=dict(selector=dict(app=target), ports=[dict(port=PORT)]))

    def connect(self, key, up):
        if key not in KEYS:
            raise ValueError("unknown dependency")
        patch = {"spec": {"selector": {"app": "backend-" + key if up else "none"}}}
        self.kube("patch", "service", key, "--type=merge", "-p", json.dumps(patch))

    def pod(self, name, mode, mounts, env):
        observer = mode == "observer"
        security = dict(allowPrivilegeEscalation=False, readOnlyRootFilesystem=True, capabilities={"drop": ["ALL"]})
        container = dict(name="app", securityContext=security, image=self.image if observer else PYTHON,
                         imagePullPolicy="Never", command=["/harness-observer"] if observer else
                         ["python", "-B", "/src/checkout.py"], env=env,
                         readinessProbe=dict(httpGet=dict(scheme="HTTPS", path="/readyz" if observer else "/ready",
                                                          port=PORT), periodSeconds=2, timeoutSeconds=2),
                         volumeMounts=[dict(name=k, mountPath="/" + k, readOnly=k != "data") for k in mounts])
        spec = dict(automountServiceAccountToken=mode == "live",
                    serviceAccountName="reader" if mode == "live" else "default",
                    securityContext=dict(runAsUser=65532, runAsGroup=65532, runAsNonRoot=True,
                                         fsGroup=65532, seccompProfile={"type": "RuntimeDefault"}),
                    containers=[container], volumes=[dict(name=k, **v) for k, v in mounts.items()])
        self.kube("create", "-f", "-", data=json.dumps(dict(apiVersion="v1", kind="Pod",
                  metadata=dict(name=name, labels=dict(app=name)), spec=spec)))

    def deploy(self):
        self.apply("ConfigMap", "routes", data={k: "primary" for k in KEYS})
        uid = self.kube("get", "cm", "routes", "-o", "jsonpath={.metadata.uid}")
        names = [mode + str(i) for mode in MODES for i in range(2)]
        hosts = ["live", "history", "reserve", "disconnected", *KEYS, *names]
        sans = "IP:127.0.0.1," + ",".join("DNS:" + name for name in hosts)
        (self.root / "openssl.cnf").write_text(
            "[req]\ndistinguished_name=dn\nx509_extensions=ext\n[dn]\n[ext]\nsubjectAltName=" + sans + "\n")
        self.run("openssl", "req", "-config", "openssl.cnf", "-x509", "-newkey", "ec",
                 "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-subj", "/CN=blind",
                 "-keyout", "tls.key", "-out", "tls.crt", "-days", "1")
        self.kube("create", "secret", "tls", "tls", "--key=tls.key", "--cert=tls.crt")
        self.kube("create", "configmap", "trust", "--from-file=ca.crt=tls.crt")
        self.kube("create", "configmap", "src", "--from-file=" + str(HERE / "checkout.py"))
        (self.root / "token").write_text(secrets.token_hex(32))
        self.kube("create", "secret", "generic", "auth", "--from-file=token")
        for host in hosts:
            target = "backend-" + host if host in (*KEYS, "reserve") else "live" if host == "history" else host
            self.service(host, target)
        tls = {"secret": {"secretName": "tls"}}
        backends = ["backend-" + k for k in (*KEYS, "reserve")]
        for name in [*backends, "live", *names]:
            mode = "backend" if name in backends else name.rstrip("01")
            self.pod(name, mode, dict(tls=tls, src={"configMap": {"name": "src"}}), [
                dict(name="MODE", value=mode), dict(name="DIGEST", value=sha(mode.encode())),
                dict(name="POD_UID", valueFrom={"fieldRef": {"fieldPath": "metadata.uid"}})])
        for key in KEYS:
            name = "observer-" + key
            config = dict(tenant="blind", actor="verifier", environment="staging", subject="service://blind/checkout",
                          target="configmap://blind/routes", target_uid=uid, field="data." + key, objective="errors",
                          review_stage="apply", metrics="https://history:8443", query="checkout_errors",
                          canary="https://live:8443", path="/" + key, samples=20,
                          expected=sha(b'{"order":42,"total":19}'),
                          variants=[dict(value=m, digest=sha(m.encode()),
                                         urls=[f"https://{m}{i}:8443" for i in range(2)]) for m in MODES])
            self.apply("ConfigMap", name, data={"config.json": json.dumps(config)})
            self.pod(name, "observer", dict(tls=tls, auth={"secret": {"secretName": "auth"}},
                     trust={"configMap": {"name": "trust"}}, config={"configMap": {"name": name}},
                     data={"emptyDir": {"sizeLimit": "32Mi"}}), [])
        try:
            self.kube("wait", "--for=condition=Ready", "--timeout=28s", "pods", "--all")
        except subprocess.CalledProcessError:
            print(self.kube("get", "pods"))
            raise
        return {n: self.forward(n) for n in ["live", *("observer-" + k for k in KEYS)]}

    def forward(self, name):
        log = self.root / (name + ".log")
        output = self.stack.enter_context(log.open("w"))
        proc = subprocess.Popen(["kubectl", "--context", "kind-" + self.name, "-n", "blind",
                                 "port-forward", "--address=127.0.0.1", "pod/" + name, ":8443"],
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
        return "https://127.0.0.1:" + str(port)
