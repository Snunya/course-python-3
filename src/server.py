"""Threaded HTTP Server with background worker and SSE endpoint."""

import json
import queue
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
from src.config import load_config
from src.constants import (
    CACHE_NO_CACHE,
    DEFAULT_CONFIG_PATH,
    EVENT_CONNECTED,
    EXPECTED_ROUTE_PARTS,
    HEADER_ACCEPT,
    HEADER_CACHE_CONTROL,
    HEADER_CONTENT_LEN,
    HEADER_CONTENT_TYPE,
    HEADER_LANGUAGE,
    LANG_EN,
    MEDIA_JSON,
    MEDIA_SSE,
    MIN_HTTP_LOG_ARGS,
    ONE_VALUE,
    ROUTE_PREFIX_LEN,
    SSE_KEEPALIVE_SEC,
    STATUS_NOT_ACCEPTABLE,
    STATUS_NOT_FOUND,
    STATUS_OK,
    STATUS_UNSUPPORTED_MEDIA,
    ZERO_VALUE,
)
from src.events import EventBroker
from src.storage.base import BaseStorage
from src.storage.orm_storage import PonyOrmStorage
from src.worker import BackgroundWorker


class ApiRequestHandler(BaseHTTPRequestHandler):
    """Custom request handler implementing REST API and SSE stream."""

    storage: BaseStorage
    broker: EventBroker | None = None
    stop_event: threading.Event | None = None

    def log_message(self, format_str: str, *args: object) -> None:
        """Writes concise HTTP access log line to stdout."""
        if len(args) >= MIN_HTTP_LOG_ARGS:
            sys.stdout.write(
                f"[HTTP] {self.command} {self.path} -> {args[ONE_VALUE]}\n"
            )
            sys.stdout.flush()

    def _expected_media(self) -> str:
        """Determines expected Accept media type for the request path."""
        path = urlparse(self.path).path
        if self.command == "GET" and path == "/rest/api/v1.0/events":
            return MEDIA_SSE
        return MEDIA_JSON

    def _validate_headers(self) -> int | None:
        """Verifies required HTTP headers."""
        if self.command in ("POST", "PUT", "PATCH"):
            ctype = self.headers.get(HEADER_CONTENT_TYPE, "")
            if MEDIA_JSON not in ctype:
                return STATUS_UNSUPPORTED_MEDIA
        accept = self.headers.get(HEADER_ACCEPT, "")
        if self._expected_media() not in accept:
            return STATUS_NOT_ACCEPTABLE
        lang = self.headers.get(HEADER_LANGUAGE, "")
        if lang != LANG_EN:
            return STATUS_NOT_ACCEPTABLE
        return None

    def _send_json(self, status_code: int, data: dict | list) -> None:
        """Writes JSON response body to client stream."""
        body = json.dumps(data).encode("utf-8")
        self.send_response(status_code)
        self.send_header(HEADER_CONTENT_TYPE, MEDIA_JSON)
        self.send_header(HEADER_CONTENT_LEN, str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_body_json(self) -> dict:
        """Reads payload from request input stream."""
        content_length = int(self.headers.get(HEADER_CONTENT_LEN, ZERO_VALUE))
        if content_length == ZERO_VALUE:
            return {}
        payload = self.rfile.read(content_length)
        return json.loads(payload.decode("utf-8"))

    def _write_sse_chunk(self, text: str) -> bool:
        """Writes SSE chunk and returns False on client disconnect."""
        try:
            self.wfile.write(text.encode("utf-8"))
            self.wfile.flush()
            return True
        except OSError:
            return False

    def _next_sse_frame(self, subscriber: queue.Queue[str]) -> str:
        """Waits for next published SSE frame or produces keepalive."""
        try:
            return subscriber.get(timeout=SSE_KEEPALIVE_SEC)
        except queue.Empty:
            return ": keepalive\n\n"

    def _stream_events(self) -> None:
        """Streams Server-Sent Events until client disconnects or stop."""
        self.send_response(STATUS_OK)
        self.send_header(HEADER_CONTENT_TYPE, MEDIA_SSE)
        self.send_header(HEADER_CACHE_CONTROL, CACHE_NO_CACHE)
        self.end_headers()
        init_frame = f"event: {EVENT_CONNECTED}\ndata: {{}}\n\n"
        if not self._write_sse_chunk(init_frame) or self.broker is None:
            return
        sub = self.broker.subscribe()
        try:
            while not (self.stop_event and self.stop_event.is_set()):
                if not self._write_sse_chunk(self._next_sse_frame(sub)):
                    break
        finally:
            self.broker.unsubscribe(sub)

    def do_PUT(self) -> None:
        """Handles PUT API endpoints without synchronous task execution."""
        code = self._validate_headers()
        if code:
            self._send_json(code, {"error": "Invalid headers"})
            return

        path_parts = urlparse(self.path).path.strip("/").split("/")
        if len(path_parts) == EXPECTED_ROUTE_PARTS:
            prefix = path_parts[:ROUTE_PREFIX_LEN]
            uid = int(path_parts[ROUTE_PREFIX_LEN])
            if prefix == ["rest", "api", "v1.0", "session", "submit"]:
                res = self.storage.session_submit(uid, self._read_body_json())
                self._send_json(STATUS_OK, res)
                return
            if prefix == ["rest", "api", "v1.0", "instruction", "submit"]:
                res = self.storage.instruction_submit(
                    uid, self._read_body_json()
                )
                self._send_json(STATUS_OK, res)
                return

        self._send_json(STATUS_NOT_FOUND, {"error": "Not found"})

    def do_DELETE(self) -> None:
        """Handles DELETE API endpoints."""
        code = self._validate_headers()
        if code:
            self._send_json(code, {"error": "Invalid headers"})
            return

        path_parts = urlparse(self.path).path.strip("/").split("/")
        if len(path_parts) == EXPECTED_ROUTE_PARTS:
            prefix = path_parts[:ROUTE_PREFIX_LEN]
            uid = int(path_parts[ROUTE_PREFIX_LEN])
            if prefix == ["rest", "api", "v1.0", "session", "pop"]:
                ok = self.storage.session_pop(uid)
                self._send_json(STATUS_OK, {"deleted": ok})
                return
            if prefix == ["rest", "api", "v1.0", "instruction", "pop"]:
                ok = self.storage.instruction_pop(uid)
                self._send_json(STATUS_OK, {"deleted": ok})
                return

        self._send_json(STATUS_NOT_FOUND, {"error": "Not found"})

    def _handle_indexed_get(
        self, path_parts: list[str], query: dict[str, str]
    ) -> bool:
        """Routes parameterized GET search endpoints."""
        if len(path_parts) != EXPECTED_ROUTE_PARTS:
            return False
        prefix = path_parts[:ROUTE_PREFIX_LEN]
        target_id = int(path_parts[ROUTE_PREFIX_LEN])
        if prefix == ["rest", "api", "v1.0", "instruction", "search"]:
            res = self.storage.instruction_search(target_id, query)
            self._send_json(STATUS_OK, res)
            return True
        if prefix == ["rest", "api", "v1.0", "response", "search"]:
            res = self.storage.response_search(target_id, query)
            self._send_json(STATUS_OK, res)
            return True
        return False

    def do_GET(self) -> None:
        """Handles GET API endpoints and SSE stream."""
        code = self._validate_headers()
        if code:
            self._send_json(code, {"error": "Invalid headers"})
            return

        parsed = urlparse(self.path)
        if parsed.path == "/rest/api/v1.0/events":
            self._stream_events()
            return
        query = {k: v[ZERO_VALUE] for k, v in parse_qs(parsed.query).items()}
        if parsed.path == "/rest/api/v1.0/session/search":
            self._send_json(STATUS_OK, self.storage.session_search(query))
            return
        if parsed.path == "/rest/api/v1.0/report/search":
            self._send_json(STATUS_OK, self.storage.report_search())
            return
        if self._handle_indexed_get(
            parsed.path.strip("/").split("/"), query
        ):
            return

        self._send_json(STATUS_NOT_FOUND, {"error": "Not found"})

    def do_POST(self) -> None:
        """Handles POST API endpoints."""
        code = self._validate_headers()
        if code:
            self._send_json(code, {"error": "Invalid headers"})
            return

        parsed = urlparse(self.path)
        body = self._read_body_json()
        if parsed.path == "/rest/api/v1.0/session/adjust":
            res = self.storage.session_adjust(body)
            self._send_json(STATUS_OK, res or {})
            return
        if parsed.path == "/rest/api/v1.0/instruction/adjust":
            res = self.storage.instruction_adjust(body)
            self._send_json(STATUS_OK, res or {})
            return

        self._send_json(STATUS_NOT_FOUND, {"error": "Not found"})


def _print_banner(cfg: dict) -> None:
    """Prints clean startup summary to stdout."""
    line = "=" * 52
    url = f"http://{cfg['host']}:{cfg['port']}"
    sys.stdout.write(
        f"{line}\n"
        f"  Server running at : {url}\n"
        f"  SSE stream path   : {url}/rest/api/v1.0/events\n"
        f"  SQLite database   : {cfg['db_path']}\n"
        f"  Worker interval   : {cfg['poll_interval_minutes']} min\n"
        f"{line}\n"
    )
    sys.stdout.flush()


def run_server(config_path: str = DEFAULT_CONFIG_PATH) -> None:
    """Starts threaded HTTP server alongside background worker thread."""
    cfg = load_config(config_path)
    storage = PonyOrmStorage(cfg["db_path"])
    broker = EventBroker()
    stop_event = threading.Event()
    ApiRequestHandler.storage = storage
    ApiRequestHandler.broker = broker
    ApiRequestHandler.stop_event = stop_event

    worker = BackgroundWorker(
        storage=storage,
        poll_interval_minutes=cfg["poll_interval_minutes"],
        stop_event=stop_event,
        broker=broker,
    )
    worker_thread = threading.Thread(target=worker.run_forever, daemon=True)
    worker_thread.start()

    _print_banner(cfg)
    server = ThreadingHTTPServer((cfg["host"], cfg["port"]), ApiRequestHandler)
    server.daemon_threads = True
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        stop_event.set()
        server.shutdown()


if __name__ == "__main__":
    run_server()
