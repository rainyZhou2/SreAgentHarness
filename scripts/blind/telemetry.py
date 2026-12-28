"""Prometheus scrape and query contracts for the disposable checkout services."""

import http.client
import json
import ssl
from urllib.parse import urlencode, urlsplit

from bridge import LANES, request

IMAGE = "prom/prometheus:v3.5.0"
ORIGIN = "https://prometheus.blind:8443"


def error_query(service):
    # A failed scrape or a zero request rate must not look like a healthy window.
    selector = 'service="' + service + '"'
    errors = 'rate(checkout_orders_total{' + selector + ',code="503"}[4s])'
    total = 'rate(checkout_orders_total{' + selector + '}[4s])'
    return 'sum(' + errors + ') / sum(' + total + ') and on() (up{' + selector + '} == 1)'


def scrape_config():
    targets = [dict(targets=[lane + "live:8443"], labels=dict(service=lane + "checkout")) for lane in LANES]
    return {"global": dict(scrape_interval="1s", scrape_timeout="900ms", evaluation_interval="1s"),
            "scrape_configs": [dict(job_name="checkout", scheme="https", tls_config={"ca_file": "/tls/tls.crt"},
                                    static_configs=targets)]}


def install(cluster, image=IMAGE):
    web = {"tls_server_config": dict(cert_file="/tls/tls.crt", key_file="/tls/tls.key")}
    cluster.apply("ConfigMap", "prometheus", data={"web.yml": json.dumps(web), "prom.yml": json.dumps(scrape_config())})
    cluster.service("prometheus", "prometheus")
    container = dict(name="prometheus", image=image, imagePullPolicy="Never",
                     args=["--web.config.file=/config/web.yml", "--web.listen-address=:8443",
                           "--config.file=/config/prom.yml", "--storage.tsdb.path=/data",
                           "--storage.tsdb.retention.time=1h", "--query.timeout=5s", "--query.max-concurrency=8"],
                     securityContext=dict(allowPrivilegeEscalation=False, capabilities={"drop": ["ALL"]},
                                          readOnlyRootFilesystem=True),
                     readinessProbe=dict(httpGet=dict(scheme="HTTPS", path="/-/ready", port=8443), periodSeconds=2),
                     volumeMounts=[dict(name=k, mountPath="/" + k, readOnly=k != "data") for k in ("config","tls","data")])
    cluster.apply("Pod", "prometheus", spec=dict(automountServiceAccountToken=False, containers=[container],
        securityContext=dict(runAsNonRoot=True, runAsUser=65532, fsGroup=65532, seccompProfile={"type":"RuntimeDefault"}),
        volumes=[dict(name="config", configMap={"name":"prometheus"}), dict(name="tls", secret={"secretName":"tls"}),
                 dict(name="data", emptyDir={"sizeLimit":"256Mi"})]))
    cluster.kube("label", "pod", "prometheus", "app=prometheus")
    cluster.wait_ready()


class Prometheus:
    def __init__(self, cluster):
        self.port = urlsplit(cluster.forward("prometheus")).port
        self.trust = ssl.create_default_context(cafile=str(cluster.root / "tls.crt"))

    def get(self, path):
        conn = http.client.HTTPSConnection("127.0.0.1", self.port, timeout=7, context=self.trust)
        status, raw = request(conn, "GET", "/api/v1/" + path)
        result = json.loads(raw)
        if status != 200 or result["status"] != "success" or result.get("warnings"):
            raise RuntimeError("Prometheus query failed")
        return result["data"]

    def ready(self):
        targets = self.get("targets?state=active")["activeTargets"]
        if len(targets) != len(LANES) or any(t["health"] != "up" or t["lastError"] for t in targets):
            return None
        live = {t["labels"]["service"]: t["lastScrape"] for t in targets}
        return live if set(live) == {lane + "checkout" for lane in LANES} else None

    def signal(self, lane, key, route="primary"):
        result = self.get("query?" + urlencode({"query": lane[:-1] + "_checkout"}))
        if len(result["result"]) != 1:
            return None
        sample = result["result"][0]
        labels = sample["metric"]
        expected = "bad_response" if key == "pricing" else "unreachable"
        if route == "reserve":
            expected = "healthy"
        if (labels.get("service") == lane + "checkout" and labels.get("dependency") == key
                and labels.get("route") == route and labels.get("probe") == expected
                and sample["value"][1] == "1"):
            return sample
        return None
