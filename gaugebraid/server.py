from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import BoundedSemaphore

from .faults import Rejected, invalid
from .http_body import json_read, send
from .routes import route_request


class Request(BaseHTTPRequestHandler):
    timeout = 5

    def do_GET(self):
        self.handle_route("GET")

    def do_POST(self):
        self.handle_route("POST")

    def handle_route(self, method):
        try:
            if not self.path.startswith("/") or self.path.startswith("//"):
                raise invalid("request_path", "请使用本地路径")
            response = route_request(self.server.station, method, self.path, lambda: json_read(self))
        except Rejected as rejected:
            response = rejected.status, rejected.body(), None
        except OSError as error:
            self.log_error("local I/O failed: %s", error)
            response = HTTPStatus.SERVICE_UNAVAILABLE, {"error": "io_unavailable", "detail": "本地介质暂不可用"}, None
        try:
            send(self, *response)
        except (ConnectionError, TimeoutError):
            self.close_connection = True

    def log_request(self, code="-", size="-"):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 64
    daemon_threads = True

    def __init__(self, address, station):
        self.station = station
        self.connections = BoundedSemaphore(32)
        super().__init__(address, Request)

    def process_request(self, request, client_address):
        if not self.connections.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.connections.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.connections.release()
