import threading
from http.server import ThreadingHTTPServer


class Workload(ThreadingHTTPServer):
    request_queue_size = 16
    daemon_threads = False

    def __init__(self, address, handler, tls):
        self.slots = threading.BoundedSemaphore(12)
        self.tls = tls
        super().__init__(address, handler)

    def process_request(self, request, address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except Exception:
            self.slots.release()
            raise

    def process_request_thread(self, request, address):
        try:
            request.settimeout(8)
            with self.tls.wrap_socket(request, server_side=True) as conn:
                super().process_request_thread(conn, address)
        finally:
            self.slots.release()
