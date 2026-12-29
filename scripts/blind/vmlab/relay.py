import hmac
import http.client
import ipaddress
import json
import socket
import ssl
import threading
from http.server import BaseHTTPRequestHandler

from workload_server import Workload
from bridge import PROPOSER, REVIEWER, LIMIT


def permitted(body):
    if not isinstance(body, dict) or set(body) - {"model", "max_tokens", "temperature", "tools", "messages"}:
        return False
    messages = body.get("messages")
    return (body.get("model") in (PROPOSER, REVIEWER) and body.get("max_tokens") == 180
            and body.get("temperature") == 0 and isinstance(messages, list) and len(messages) == 1
            and isinstance(messages[0], dict) and messages[0].get("role") == "user"
            and isinstance(messages[0].get("content"), str))


class Request(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if (self.path != "/engines/v1/chat/completions" or not hmac.compare_digest(
                self.headers.get("Authorization", "").encode(), self.server.auth)):
            return self.send_error(403)
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= LIMIT or self.headers.get("Transfer-Encoding"):
                return self.send_error(413)
            body = self.rfile.read(size)
            if not permitted(json.loads(body)):
                return self.send_error(400)
        except (ValueError, OSError):
            return self.send_error(400)
        conn = http.client.HTTPConnection("localhost", timeout=30)
        conn.sock = socket.socket(socket.AF_UNIX)
        conn.sock.settimeout(30)
        try:
            conn.sock.connect(str(self.server.endpoint))
            conn.request("POST", self.path, body, {"Content-Type": "application/json"})
            upstream = conn.getresponse()
            data = upstream.read(LIMIT + 1)
            if upstream.status != 200 or len(data) > LIMIT:
                return self.send_error(502)
        except (OSError, http.client.HTTPException):
            return self.send_error(502)
        finally:
            conn.close()
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class Relay:
    def __init__(self, gateway, endpoint):
        ip = ipaddress.IPv4Address(gateway)
        if not ip.is_private or ip.is_loopback or not endpoint.is_socket():
            raise ValueError("private guest gateway and local runner required")
        self.gateway = str(ip)
        self.endpoint = endpoint

    def start(self, cluster):
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cluster.root / "tls.crt", cluster.root / "tls.key")
        server = Workload(("127.0.0.1", 0), Request, tls)
        cluster.stack.callback(server.server_close)
        server.endpoint = self.endpoint
        server.auth = b"Bearer " + (cluster.root / "token").read_bytes().strip()
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        cluster.stack.callback(worker.join, 37)
        cluster.stack.callback(server.shutdown)
        return self.gateway + ":" + str(server.server_port)
