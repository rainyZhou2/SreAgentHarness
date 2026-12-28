"""Test-only adapter between the live model runner, fixed observers and the Helm release."""

import hmac
import http.client
import json
import re
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

LANES = ("east-", "west-")
KEYS = ("inventory", "pricing")
PROPOSER = "ai/qwen2.5:1.5B-F16"
REVIEWER = "ai/qwen2.5:0.5B-F16"
LIMIT = 512 * 1024


def observer(target, field):
    for lane in LANES:
        for key in KEYS:
            if target == f"configmap://blind/{lane}routes" and field == "data." + key:
                return lane + "observer-" + key
    raise ValueError("unlisted comparison")


def series(points, start, end, step):
    if not 0 <= end - start <= 180 or not 1 <= step <= 180:
        raise ValueError("invalid range")
    rows = []
    for ts in range(start, end + 1, step):
        errors = [err for at, err in points if ts - 2 < at <= ts]
        if len(errors) >= 3:
            rows.append([ts, str(sum(errors) / len(errors))])
    return rows


def select_change(health, routes, phase, choice):
    if health.get("reserve") is not True or not all(type(health.get(k)) is bool for k in KEYS):
        return None
    failed = [k for k in KEYS if not health[k]]
    if phase == "relief" and failed == [choice] and routes.get(choice, "primary") == "primary":
        return {"key": choice, "from": "primary", "to": "reserve"}
    diverted = [k for k in KEYS if routes.get(k) == "reserve"]
    if phase == "repair" and not failed and len(diverted) == 1 and choice == "adaptive":
        return {"key": diverted[0], "from": "reserve", "to": choice}
    return None


def request(conn, method, path, body=None, headers=None):
    try:
        conn.request(method, path, body=body, headers=headers or {})
        response = conn.getresponse()
        data = response.read(LIMIT + 1)
        if len(data) > LIMIT:
            raise ValueError("oversized reply")
        return response.status, data
    finally:
        conn.close()


def infer(model, prompt, choices):
    schema = dict(type="object", properties={"choice": dict(type="string", enum=choices)},
                  required=["choice"], additionalProperties=False)
    body = dict(model=model, temperature=0, max_tokens=48,
                messages=[dict(role="user", content=prompt + " Return a JSON object with key choice.")],
                response_format=dict(type="json_schema", json_schema=dict(name="decision", strict=True, schema=schema)))
    conn = http.client.HTTPConnection("model-runner.docker.internal", 80, timeout=32)
    status, raw = request(conn, "POST", "/engines/v1/chat/completions", json.dumps(body),
                          {"Content-Type": "application/json"})
    if status != 200:
        raise ValueError("model response status " + str(status))
    completion = json.loads(raw)
    if len(completion["choices"]) != 1:
        raise ValueError("ambiguous model response")
    vote = json.loads(completion["choices"][0]["message"]["content"])
    if set(vote) != {"choice"} or vote["choice"] not in choices:
        raise ValueError("invalid choice")
    return completion, vote["choice"]


def review(body):
    payload = json.loads(body["messages"][-1]["content"])
    card = payload["card"]
    t = payload["evidence"]["candidate_trial"]
    if t["IntentHash"] != card["intent_hash"] or t["ActionID"] != card["action_id"]:
        raise ValueError("unbound trial")
    name = observer(card["target_ref"], t["Diff"]["field"])
    candidate, control = t["Trial"]["Candidate"], t["Trial"]["Control"]
    total, passed = candidate["Samples"], candidate["Samples"] - candidate["Failures"]
    if t.get("failback"):
        during, after = t["failback"]["During"], t["failback"]["After"]
        total = during["Requests"] + after["Requests"]
        passed = during["FallbackOK"] + after["PrimaryOK"]
    prompt = (f"Control sample: {control['Failures']} failures in {control['Samples']}. "
              f"Test standard: if {total} of {total} requests are successful, approve. "
              f"If fewer than {total} are successful, reject. Results: {passed} of {total} successful.")
    result, choice = infer(REVIEWER, prompt, ["approve", "reject"])
    print(json.dumps(dict(kind="review", model=REVIEWER, target=name, action=t["ActionID"], choice=choice,
                          request=result["id"], observed=prompt)), flush=True)
    return result, {"content": json.dumps(dict(decision=choice, intent_hash=t["IntentHash"],
                                               reason=f"{passed}/{total} requests passed route checks"))}


def propose(body, read):
    texts = [m["content"] for m in body["messages"] if m["role"] == "user"]
    assignments = set(re.findall(r"Checkout (relief|repair) for (?:service|configmap)://blind/(east-|west-)", "\n".join(texts)))
    if len(assignments) != 1 or not any(t["function"]["name"] == "submit_conclusion" for t in body["tools"]):
        raise ValueError("missing or ambiguous assignment")
    phase, lane = assignments.pop()
    data = read(lane + "live", "/dependencies")
    if phase == "repair":
        deadline = time.monotonic() + 12
        while not all(data.get(k) is True for k in (*KEYS, "reserve")) and time.monotonic() < deadline:
            time.sleep(0.25)
            data = read(lane + "live", "/dependencies")
    routes = {k: read(lane + "live", "/" + k) for k in KEYS}
    if phase == "relief":
        labels = ["OFFLINE", "ONLINE"]
        prompt = ("Primary probe report. Response status OFFLINE means the service failed. Identify which service failed.\n"
                  f"inventory: {labels[data['inventory']]}\npricing: {labels[data['pricing']]}\n"
                  "Select inventory or pricing for the failed service, or abstain for no unique failure.")
        choices = ["inventory", "pricing", "abstain"]
    else:
        if not all(data.get(k) is True for k in (*KEYS, "reserve")):
            raise ValueError("dependency restoration pending")
        prompt = ("Both primary and reserve are online. Which policy automatically switches from primary to reserve "
                  "on failure and back on recovery? primary = never use reserve. reserve = always use reserve. "
                  "adaptive = use primary with automatic failover and return. abstain = no change.")
        choices = ["primary", "reserve", "adaptive", "abstain"]
    result, choice = infer(PROPOSER, prompt, choices)
    change = select_change(data, routes, phase, choice)
    print(json.dumps(dict(kind=phase, lane=lane, model=PROPOSER, choice=choice,
                          request=result["id"], observed=data, eligible=bool(change))), flush=True)
    decision = dict(answer=choice, reason_summary="Observed checkout probes " + json.dumps(data))
    if change:
        decision["proposed_action"] = dict(name="config.transition",
                                           target=f"configmap://blind/{lane}routes", args=change)
    return result, {"tool_calls": [dict(index=0, id=result["id"], type="function",
                                        function=dict(name="submit_conclusion", arguments=json.dumps(decision)))]}


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, data=b"", content_type="application/json"):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def upstream(self, host):
        return http.client.HTTPSConnection(host, 8443, timeout=26, context=self.server.trust)

    def read(self, host, path):
        if path[1:] in KEYS:
            conn = self.upstream(host)
            try:
                conn.request("GET", path)
                res = conn.getresponse()
                value = res.getheader("X-Sre-Value")
                if res.status not in (200, 503) or value not in ("primary", "reserve", "adaptive"):
                    raise ValueError("missing configuration")
                return value
            finally:
                conn.close()
        status, data = request(self.upstream(host), "GET", path)
        if status != 200:
            raise ValueError("upstream unavailable")
        return json.loads(data)

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/ready":
            return self.reply(200)
        if url.path != "/api/v1/query_range":
            return self.reply(404)
        try:
            params = parse_qs(url.query, max_num_fields=4)
            name = params["query"][0]
            if name not in [k + "checkout" for k in LANES]:
                return self.reply(403)
            points = self.read(name[:-8] + "live", "/samples")
            rows = series(points, *(int(params[k][0]) for k in ("start", "end", "step")))
            self.reply(200, json.dumps(dict(status="success", data=dict(resultType="matrix",
                       result=[dict(metric={}, values=rows)]))).encode())
        except (OSError, ValueError, KeyError, http.client.HTTPException):
            self.reply(502)

    def do_POST(self):
        if not hmac.compare_digest(self.headers.get("Authorization", ""), self.server.auth):
            return self.reply(401)
        try:
            size = int(self.headers["Content-Length"])
            if not 0 < size <= LIMIT:
                return self.reply(413)
            raw = self.rfile.read(size)
            body = json.loads(raw)
            if self.path == "/v1/chat/completions":
                if body["model"] == PROPOSER:
                    result, delta = propose(body, self.read)
                elif body["model"] == REVIEWER:
                    result, delta = review(body)
                else:
                    return self.reply(403)
                chunk = dict(id=result["id"], model=result["model"], usage=result["usage"],
                             choices=[dict(index=0, delta=delta,
                                           finish_reason="tool_calls" if "tool_calls" in delta else "stop")])
                self.reply(200, ("data: " + json.dumps(chunk) + "\n\ndata: [DONE]\n\n").encode(), "text/event-stream")
            elif self.path in ("/v1/review", "/v1/breach", "/v1/measure", "/v1/replay"):
                host = observer(body["target"], body["diff"]["field"])
                status, data = request(self.upstream(host), "POST", self.path, raw, {
                    "Authorization": self.server.auth, "Content-Type": "application/json",
                    "Idempotency-Key": self.headers["Idempotency-Key"]})
                self.reply(status, data)
            else:
                self.reply(404)
        except (OSError, ValueError, TypeError, KeyError, IndexError, http.client.HTTPException) as exc:
            print("request failed", self.path, type(exc).__name__, flush=True)
            self.reply(502)


class Adapter(ThreadingHTTPServer):
    def __init__(self):
        self.slots = threading.BoundedSemaphore(12)
        self.auth = "Bearer " + Path("/auth/token").read_text().strip()
        self.trust = ssl.create_default_context(cafile="/tls/tls.crt")
        self.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.tls.load_cert_chain("/tls/tls.crt", "/tls/tls.key")
        super().__init__(("0.0.0.0", 8443), Handler)

    def process_request(self, request, address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        super().process_request(request, address)

    def process_request_thread(self, request, address):
        try:
            request.settimeout(8)
            with self.tls.wrap_socket(request, server_side=True) as conn:
                super().process_request_thread(conn, address)
        finally:
            self.slots.release()


if __name__ == "__main__":
    with Adapter() as adapter:
        adapter.serve_forever()
