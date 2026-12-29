"""Read-only workload for the disposable kind cluster."""

import collections
import http.client
import json
import os
import ssl
import time
import threading
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from workload_server import Workload

LANE = os.environ["LANE"]
KEYS = ("inventory", "pricing")
ORDER = b'{"order":42,"total":19}'
CORRUPT = b'{"order":42,"total":0}'
SA = Path("/var/run/secrets/kubernetes.io/serviceaccount")
trust = ssl.create_default_context(cafile="/tls/tls.crt")
live = os.environ["MODE"] == "live"
if live:
    api_trust = ssl.create_default_context(cafile=SA / "ca.crt")


def routes():
    conn = http.client.HTTPSConnection("kubernetes.default.svc", context=api_trust, timeout=2)
    try:
        token = (SA / "token").read_text()
        conn.request("GET", f"/api/v1/namespaces/blind/configmaps/{LANE}routes",
                     headers={"Authorization": "Bearer " + token})
        res = conn.getresponse()
        if res.status != 200:
            raise ValueError("route unavailable")
        return json.loads(res.read(16384))
    finally:
        conn.close()


def probe(name):
    conn = http.client.HTTPSConnection(LANE + name, 8443, context=trust, timeout=0.2)
    try:
        conn.request("GET", "/record")
        res = conn.getresponse()
        body = res.read(128)
        if res.status == 200 and body == ORDER:
            return "healthy", "200", "19"
        if res.status == 200 and body == CORRUPT:
            return "bad_response", "200", "0"
        return "invalid", "other", "unknown"
    except (OSError, http.client.HTTPException):
        return "unreachable", "none", "unknown"
    finally:
        conn.close()


def available(name):
    return probe(name)[0] == "healthy"


def metrics(totals, config):
    lines = ["# TYPE checkout_orders_total counter"]
    for status in (200, 503):
        lines.append(f'checkout_orders_total{{code="{status}"}} {totals[status]}')
    for key in (*KEYS, "reserve"):
        state, code, total = probe(key)
        route = config.get(key, "standby")
        labels = f'dependency="{key}",probe="{state}",route="{route}"'
        labels += f',http_code="{code}",total="{total}"'
        lines.append(f'checkout_dependency{{{labels}}} 1')
        if state != "healthy" or route == "reserve":
            lines.append(f'{LANE[:-1]}_checkout{{{labels}}} 1')
    return ("\n".join(lines) + "\n").encode()


class Checkout(BaseHTTPRequestHandler):
    def reply(self, status, body=b"", **headers):
        self.send_response(status)
        if self.path == "/metrics":
            self.send_header("Content-Type", "text/plain; version=0.0.4")
        for k, v in headers.items():
            self.send_header("X-Sre-" + k.replace("_", "-"), v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlsplit(self.path)
        key = url.path[1:]
        if key == "ready":
            return self.reply(200)
        if live and key == "metrics":
            with self.server.lock:
                totals = self.server.totals.copy()
            return self.reply(200, metrics(totals, routes()["data"]))
        if os.environ["MODE"] == "corrupt":
            return self.reply(200, CORRUPT) if key == "record" else self.reply(404)
        if os.environ["MODE"] == "backend":
            return self.reply(200, ORDER) if key == "record" else self.reply(404)
        if live and key == "dependencies":
            return self.reply(200, json.dumps({k: available(k) for k in (*KEYS, "reserve")}).encode())
        if live and not LANE and key == "samples":
            with self.server.lock:
                samples = list(self.server.history)
            return self.reply(200, json.dumps(samples).encode())
        if live and not LANE and key == "api/v1/query":
            q = parse_qs(url.query)
            ts = q.get("time", [""])[0]
            if not ts.isdigit() or len(ts) > 11 or q.get("query") != ["checkout_errors"]:
                return self.reply(400)
            with self.server.lock:
                points = [err for at, err in self.server.history if int(ts)-2 < at <= int(ts)]
            if len(points) < 3:
                return self.reply(503)
            value = [int(ts), str(sum(points) / len(points))]
            return self.reply(200, json.dumps({"status": "success", "data": {
                "resultType": "vector", "result": [{"value": value}]}}).encode())
        if key not in KEYS and not (live and key == "order"):
            return self.reply(404)
        replay = self.headers.get("X-Sre-Replay") == "1"
        if live:
            try:
                cfg = routes()
            except (OSError, ValueError, http.client.HTTPException):
                return self.reply(503)
            data = cfg["data"]
            headers = dict(Target_Uid=cfg["metadata"]["uid"], Version=cfg["metadata"]["resourceVersion"])
        else:
            data = {key: os.environ["MODE"]}
            headers = dict(Unit=os.environ["POD_UID"], Digest=os.environ["DIGEST"])
        fallback = False
        ok = True
        for dep in KEYS:
            mode = data.get(dep, "primary")
            if mode not in ("primary", "reserve", "adaptive"):
                return self.reply(500)
            fault = "replay-" + dep if LANE else "disconnected"
            if mode != "reserve" and available(fault if replay and dep == key else dep):
                continue
            if mode == "primary" or not available("reserve"):
                ok = False
                break
            fallback = True
        if key == "order":
            with self.server.lock:
                self.server.totals[200 if ok else 503] += 1
                if not LANE:
                    self.server.history.append((time.time(), int(not ok)))
        self.reply(200 if ok else 503, ORDER if ok else b"", **headers,
                   Value=data.get(key, ""), Exposed=str(int(fallback)),
                   Route="fallback" if fallback else "primary")


if __name__ == "__main__":
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain("/tls/tls.crt", "/tls/tls.key")
    with Workload(("0.0.0.0", 8443), Checkout, context) as server:
        server.lock = threading.Lock()
        server.totals = collections.Counter()
        server.history = collections.deque(maxlen=4096)
        server.serve_forever()
