"""Test-only adapter between the live model runner, fixed observers and the Helm release."""

import hmac
import http.client
import json
import re
import ssl
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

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


def tool(name, description, **fields):
    props = {k: dict(type="string", description=v) for k, v in fields.items()}
    schema = dict(type="object", properties=props, required=list(fields))
    return dict(type="function", function=dict(name=name, description=description, parameters=schema))


def infer(model, prompt, tools=None):
    body = dict(model=model, temperature=0, max_tokens=180, messages=[dict(role="user", content=prompt)])
    if tools:
        body["tools"] = tools
    conn = http.client.HTTPConnection("model-runner.docker.internal", 80, timeout=32)
    status, raw = request(conn, "POST", "/engines/v1/chat/completions", json.dumps(body),
                          {"Content-Type": "application/json"})
    if status != 200:
        raise ValueError("model response status " + str(status))
    completion = json.loads(raw)
    if len(completion["choices"]) != 1:
        raise ValueError("ambiguous model response")
    message = completion["choices"][0]["message"]
    if tools:
        call, = message["tool_calls"]
        if not call["id"] or call["type"] != "function":
            raise ValueError("invalid tool call")
        return completion, call
    return completion, message["content"].strip().lower().rstrip(".")


def review(body):
    payload = json.loads(body["messages"][-1]["content"])
    card = payload["card"]
    t = payload["evidence"]["candidate_trial"]
    if t["IntentHash"] != card["intent_hash"] or t["ActionID"] != card["action_id"]:
        raise ValueError("unbound trial")
    name = observer(card["target_ref"], t["Diff"]["field"])
    candidate = t["Trial"]["Candidate"]
    total, passed = candidate["Samples"], candidate["Samples"] - candidate["Failures"]
    if t.get("failback"):
        during, after = t["failback"]["During"], t["failback"]["After"]
        total = during["Requests"] + after["Requests"]
        passed = during["FallbackOK"] + after["PrimaryOK"]
    prompt = ("Policy: approve only if the failure count is zero. Reject on any failure. "
              f"Route checks: {passed} of {total} successful. Failure count: {total - passed}.")
    result, choice = infer(REVIEWER, prompt + " Reply with a single decision word.")
    if choice not in ("approve", "reject") or (choice == "approve" and (total < 20 or passed != total)):
        raise ValueError("unsupported review")
    print(json.dumps(dict(kind="review", model=REVIEWER, target=name, action=t["ActionID"], choice=choice,
                          request=result["id"], observed=prompt)), flush=True)
    return result, {"content": json.dumps(dict(decision=choice, intent_hash=t["IntentHash"],
                                               reason=f"{passed}/{total} requests passed route checks"))}


def observation(texts, lane):
    matches = re.findall(r"(?m)^\[observation step=\d+ tool=prometheus\.query outcome=(\w+)[^\n]*\]\n(?:<<<DATA [^\n]+>>>\n)?(\{[^\n]+)", "\n".join(texts))
    if not matches:
        return None
    status, text = matches[-1]
    data, _ = json.JSONDecoder().raw_decode(text[text.index("{"):])
    if status.lower() not in ("ok", "success") or data.get("truncated") or data.get("total", 1) != 1:
        raise ValueError("ambiguous telemetry")
    sample, = data["series"]
    labels = sample["labels"]
    if (sample["value"] != 1 or labels["service"] != lane + "checkout"
            or labels["dependency"] not in KEYS or labels["route"] not in ("primary", "reserve")
            or labels["probe"] not in ("bad_response", "unreachable", "healthy")):
        raise ValueError("untrusted telemetry")
    expected = {"unreachable": ("none", "unknown"), "bad_response": ("200", "0"), "healthy": ("200", "19")}
    if (labels.get("http_code"), labels.get("total")) != expected[labels["probe"]]:
        raise ValueError("inconsistent telemetry")
    return labels


def explains(cause, probe):
    if probe == "unreachable":
        return bool(re.search(r"connection|unreachable|no (?:http )?response", cause, re.I))
    if probe == "bad_response":
        return all(re.search(r"\b" + word + r"\b", cause.lower()) for word in ("total", "0", "19"))
    return False


def validate_change(labels, phase, args):
    if not labels or set(args) != {"key", "before", "after", "cause"}:
        raise ValueError("missing evidence or proposal")
    if (args["key"], args["before"]) != (labels["dependency"], labels["route"]):
        raise ValueError("proposal not grounded")
    transition = args["before"], args["after"]
    cause = args["cause"]
    if not isinstance(cause, str) or not 1 <= len(cause.strip()) <= 512:
        raise ValueError("missing root cause")
    if phase == "relief" and transition == ("primary", "reserve") and explains(cause, labels["probe"]):
        return
    if phase == "repair" and labels["probe"] == cause == "healthy" and transition == ("reserve", "adaptive"):
        return
    raise ValueError("unsafe transition")


def propose(body, restored=None):
    texts = [m["content"] for m in body["messages"] if m["role"] == "user"]
    assignments = set(re.findall(r"Checkout (relief|repair) for (?:service|configmap)://blind/(east-|west-)", "\n".join(texts)))
    offered = {t["function"]["name"] for t in body["tools"]}
    if len(assignments) != 1 or not {"prometheus__query", "submit_conclusion"} <= offered:
        raise ValueError("missing or ambiguous assignment")
    phase, lane = assignments.pop()
    labels = observation(texts, lane)
    if phase == "repair" and (restored is None or not restored[lane].wait(timeout=15)):
        raise TimeoutError("injector did not finish recovery")
    metric = lane[:-1] + "_checkout"
    tools = [tool("prometheus_query", "Read live series by metric name", query="Metric name without any extra syntax"),
             tool("submit_conclusion", "Propose one config.transition change", key="Dependency name",
                  before="Current route", after="New route", cause="Fault observed")]
    prompt = (f"Investigate checkout {phase}. The service incident metric is {metric}. "
              "Use tools to gather evidence before proposing a routing change. Never guess.")
    if labels and phase == "relief":
        tools[1] = tool("submit_conclusion", "Propose one config.transition change", key="Dependency name",
                        before="Current route", after="New route",
                        cause="Explain the root cause from the HTTP response and order total")
        if labels["http_code"] == "none":
            response = "Connection failed, no HTTP response"
        else:
            response = f"HTTP {labels['http_code']}, received order total {labels['total']}, expected order total 19"
        prompt = ("Routing documentation: primary is direct routing. reserve bypasses an outage. "
                  "adaptive provides automatic failover and return. Task: Bypass an outage.\n"
                  f"dependency={labels['dependency']}, route={labels['route']}. Backend probe: {response}. "
                  "Summarize the condition of this backend in a short sentence. Provide a cause and a safe routing change using submit_conclusion.")
    elif labels:
        task = "Enable automatic failover and return."
        prompt = ("The operator submits route changes via submit_conclusion. "
                  "Copy dependency to key and route to before and probe to cause. "
                  "Routing documentation: primary is direct routing. reserve bypasses an outage. "
                  "adaptive provides automatic failover and return. Task: " + task +
                  f"\ndependency={labels['dependency']}, probe={labels['probe']}, "
                  f"route={labels['route']}.\nCall submit_conclusion.")
    result, call = infer(PROPOSER, prompt, tools)
    name = call["function"]["name"]
    args = json.loads(call["function"]["arguments"])
    event = dict(lane=lane, phase=phase, model=PROPOSER, request=result["id"], call=call["id"])
    if name == "prometheus_query":
        if args != {"query": metric}:
            raise ValueError("out of scope query")
        name = "prometheus__query"
        event.update(kind="tool", query=args["query"])
    elif name == "submit_conclusion":
        validate_change(labels, phase, args)
        event.update(kind=phase, proposed=args, observed=labels)
        change = {"key": args["key"], "from": args["before"], "to": args["after"]}
        args = dict(answer=args["key"] + ": " + args["cause"], reason_summary=json.dumps(args),
                    proposed_action=dict(name="config.transition", target=f"configmap://blind/{lane}routes", args=change))
    else:
        raise ValueError("unknown tool")
    print(json.dumps(event), flush=True)
    return result, {"tool_calls": [dict(index=0, id=call["id"], type="function",
                                        function=dict(name=name, arguments=json.dumps(args)))]}


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, data=b"", content_type="application/json"):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def upstream(self, host):
        return http.client.HTTPSConnection(host, 8443, timeout=26, context=self.server.trust)

    def do_GET(self):
        self.reply(200 if self.path == "/ready" else 404)

    def do_POST(self):
        if not hmac.compare_digest(self.headers.get("Authorization", ""), self.server.auth):
            return self.reply(401)
        try:
            size = int(self.headers["Content-Length"])
            if not 0 < size <= LIMIT:
                return self.reply(413)
            raw = self.rfile.read(size)
            body = json.loads(raw)
            if self.path == "/restored":
                self.server.restored[body["lane"]].set()
                return self.reply(204)
            if self.path == "/v1/chat/completions":
                if body["model"] == PROPOSER:
                    result, delta = propose(body, self.server.restored)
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
            print("request failed", self.path, type(exc).__name__, exc.__traceback__.tb_lineno, flush=True)
            self.reply(502)


class Adapter(ThreadingHTTPServer):
    def __init__(self):
        self.slots = threading.BoundedSemaphore(12)
        self.restored = {lane: threading.Event() for lane in LANES}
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
