import json
from http.server import BaseHTTPRequestHandler, HTTPServer


class ChatProvider(BaseHTTPRequestHandler):
    def do_POST(self):
        size = int(self.headers.get("Content-Length", 0))
        if self.path != "/v1/chat/completions" or not 0 < size <= 1 << 20:
            return self.send_error(400)
        request = json.loads(self.rfile.read(size))
        if request.get("model") != "smoke" or not request.get("stream"):
            return self.send_error(400)
        names = {tool["function"]["name"] for tool in request.get("tools", [])}
        if "submit_flow" in names:
            plan = {"mode": "react", "rationale": "Single read-only question"}
            call = {"name": "submit_flow", "arguments": json.dumps(plan)}
            delta = {"tool_calls": [{"index": 0, "id": "plan", "type": "function", "function": call}]}
            reason = "tool_calls"
        else:
            delta, reason = {"content": "smoke-response"}, "stop"
        choice = {"index": 0, "delta": delta, "finish_reason": reason}
        chunk = json.dumps({"id": "chat", "model": "smoke", "choices": [choice]})
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.wfile.write(f"data: {chunk}\n\ndata: [DONE]\n\n".encode())


with HTTPServer(("127.0.0.1", 0), ChatProvider) as server:
    print(f"http://127.0.0.1:{server.server_port}/v1", flush=True)
    server.serve_forever()
