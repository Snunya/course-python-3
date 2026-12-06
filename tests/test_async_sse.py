"""Comprehensive tests for SSE client, worker, server, config, and CLI."""

import asyncio
import json
import runpy
import sys
import threading
import time
from http.server import ThreadingHTTPServer
from unittest.mock import patch
import pytest
import requests
from src.async_client import AsyncSseClient, parse_sse_block
from src.client import _sanitize_url
from src.config import load_config
from src.constants import (
    HEADER_ACCEPT,
    HEADER_CONTENT_TYPE,
    HEADER_LANGUAGE,
    LANG_EN,
    MEDIA_JSON,
    MEDIA_SSE,
    STATUS_NOT_ACCEPTABLE,
    STATUS_NOT_FOUND,
    STATUS_OK,
    STATUS_UNSUPPORTED_MEDIA,
)
from src.events import EventBroker
from src.server import ApiRequestHandler
from src.storage.orm_storage import PonyOrmStorage
from src.worker import BackgroundWorker

LOCAL_HOST = "127.0.0.1"
FREE_PORT = 0
FAST_INTERVAL_MIN = 0.005
SHORT_TIMEOUT_SEC = 5.0
TASK_UID_ONE = 501
TASK_UID_TWO = 502
UNRELATED_UID = 999
SESSION_UID = 77


class SseTestHandler(ApiRequestHandler):
    """Isolated handler for SSE and HTTP edge-case tests."""


def _start_isolated_server(db_path: str):
    """Creates file-backed SQLite server and worker for integration tests."""
    storage = PonyOrmStorage(db_path)
    broker = EventBroker()
    stop_event = threading.Event()
    SseTestHandler.storage = storage
    SseTestHandler.broker = broker
    SseTestHandler.stop_event = stop_event

    worker = BackgroundWorker(
        storage=storage,
        poll_interval_minutes=FAST_INTERVAL_MIN,
        stop_event=stop_event,
        broker=broker,
    )
    worker_thread = threading.Thread(target=worker.run_forever, daemon=True)
    worker_thread.start()

    server = ThreadingHTTPServer((LOCAL_HOST, FREE_PORT), SseTestHandler)
    server.daemon_threads = True
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()
    base_url = f"http://{LOCAL_HOST}:{server.server_address[1]}"
    return server, stop_event, base_url, broker


def _sample_tasks(now: int) -> list[tuple[int, dict]]:
    """Builds two sample conversion tasks for SSE batch tests."""
    return [
        (
            TASK_UID_ONE,
            {
                "created": now,
                "payload": "test_samples/sample1.docx",
                "session": SESSION_UID,
                "description": "sse 1",
                "tags": "t1",
            },
        ),
        (
            TASK_UID_TWO,
            {
                "created": now,
                "payload": "test_samples/sample2.docx",
                "session": SESSION_UID,
                "description": "sse 2",
                "tags": "t2",
            },
        ),
    ]


def test_async_sse_client_end_to_end(tmp_path):
    """Verifies AsyncSseClient receives SSE events for submitted tasks."""
    db_file = str(tmp_path / "sse_e2e.sqlite")
    server, stop_event, base_url, broker = _start_isolated_server(db_file)
    try:
        async def _scenario():
            client = AsyncSseClient(f"{base_url}/")
            now = int(time.time())
            await client.submit_session(SESSION_UID, {"created": now})
            tasks = _sample_tasks(now)
            batch_task = asyncio.create_task(
                client.submit_and_await_batch(tasks, timeout=SHORT_TIMEOUT_SEC)
            )
            await asyncio.sleep(0.05)
            broker.publish("notice", {"info": "ignored"})
            broker.publish("response", {"instruction": UNRELATED_UID})
            res = await batch_task
            broker.publish("done", {"ok": True})
            await asyncio.sleep(0.05)
            return res

        results = asyncio.run(_scenario())
        assert set(results.keys()) == {TASK_UID_ONE, TASK_UID_TWO}
        assert "Document One" in results[TASK_UID_ONE]["output"]
        assert "Document Two" in results[TASK_UID_TWO]["output"]
    finally:
        stop_event.set()
        server.shutdown()


def test_http_header_validation(tmp_path):
    """Covers Content-Type, Accept, and Accept-Language validation."""
    db_file = str(tmp_path / "headers.sqlite")
    server, stop_event, base_url, _ = _start_isolated_server(db_file)
    try:
        bad_ct = {
            HEADER_CONTENT_TYPE: "text/plain",
            HEADER_ACCEPT: MEDIA_JSON,
            HEADER_LANGUAGE: LANG_EN,
        }
        r1 = requests.put(
            f"{base_url}/rest/api/v1.0/session/submit/1",
            data="{}",
            headers=bad_ct,
            timeout=SHORT_TIMEOUT_SEC,
        )
        assert r1.status_code == STATUS_UNSUPPORTED_MEDIA

        r_post = requests.post(
            f"{base_url}/rest/api/v1.0/session/adjust",
            data="{}",
            headers=bad_ct,
            timeout=SHORT_TIMEOUT_SEC,
        )
        assert r_post.status_code == STATUS_UNSUPPORTED_MEDIA

        bad_acc = {HEADER_ACCEPT: "text/plain", HEADER_LANGUAGE: LANG_EN}
        r2 = requests.get(
            f"{base_url}/rest/api/v1.0/session/search",
            headers=bad_acc,
            timeout=SHORT_TIMEOUT_SEC,
        )
        assert r2.status_code == STATUS_NOT_ACCEPTABLE

        bad_lang = {HEADER_ACCEPT: MEDIA_JSON, HEADER_LANGUAGE: "ru"}
        r3 = requests.delete(
            f"{base_url}/rest/api/v1.0/session/pop/1",
            headers=bad_lang,
            timeout=SHORT_TIMEOUT_SEC,
        )
        assert r3.status_code == STATUS_NOT_ACCEPTABLE
    finally:
        stop_event.set()
        server.shutdown()


def test_http_unknown_routes_and_empty_post(tmp_path):
    """Covers 404 endpoints across HTTP verbs and empty POST payload."""
    db_file = str(tmp_path / "routes.sqlite")
    server, stop_event, base_url, _ = _start_isolated_server(db_file)
    try:
        valid = {
            HEADER_CONTENT_TYPE: MEDIA_JSON,
            HEADER_ACCEPT: MEDIA_JSON,
            HEADER_LANGUAGE: LANG_EN,
        }
        r4 = requests.post(
            f"{base_url}/rest/api/v1.0/session/adjust",
            headers=valid,
            timeout=SHORT_TIMEOUT_SEC,
        )
        assert r4.status_code == STATUS_OK
        assert r4.json() == {}

        for method, path in (
            ("PUT", "/rest/api/v1.0/unknown"),
            ("PUT", "/rest/api/v1.0/unknown/entity/1"),
            ("DELETE", "/rest/api/v1.0/unknown"),
            ("DELETE", "/rest/api/v1.0/unknown/entity/1"),
            ("GET", "/rest/api/v1.0/unknown"),
            ("GET", "/rest/api/v1.0/unknown/entity/1"),
            ("POST", "/rest/api/v1.0/unknown"),
        ):
            resp = requests.request(
                method,
                f"{base_url}{path}",
                json={},
                headers=valid,
                timeout=SHORT_TIMEOUT_SEC,
            )
            assert resp.status_code == STATUS_NOT_FOUND
    finally:
        stop_event.set()
        server.shutdown()


def test_sse_keepalive_and_broker(tmp_path):
    """Covers SSE keepalive frames and broker subscription cleanup."""
    db_file = str(tmp_path / "keepalive.sqlite")
    server, stop_event, base_url, broker = _start_isolated_server(db_file)
    try:
        sub = broker.subscribe()
        broker.unsubscribe(sub)
        broker.unsubscribe(sub)

        sse_headers = {HEADER_ACCEPT: MEDIA_SSE, HEADER_LANGUAGE: LANG_EN}
        with requests.get(
            f"{base_url}/rest/api/v1.0/events",
            headers=sse_headers,
            stream=True,
            timeout=SHORT_TIMEOUT_SEC,
        ) as stream_resp:
            lines = stream_resp.iter_lines(chunk_size=1, decode_unicode=True)
            assert next(lines) == "event: connected"
            assert next(lines) == "data: {}"
            assert next(lines) == ""
            assert next(lines) == ": keepalive"
    finally:
        stop_event.set()
        server.shutdown()


def test_sse_early_stop_after_keepalive(tmp_path):
    """Covers keepalive skip in async client and early stop_flag break."""
    db_file = str(tmp_path / "earlystop.sqlite")
    server, stop_event, base_url, broker = _start_isolated_server(db_file)
    try:
        async def _consume_two():
            client = AsyncSseClient(base_url)
            flag = threading.Event()
            seen = []
            async for item in client.stream_events(
                flag, timeout=SHORT_TIMEOUT_SEC
            ):
                seen.append(item)
                if len(seen) == 2:
                    flag.set()
                    broker.publish("after_stop", {})
            await asyncio.sleep(0.05)
            return seen

        async def _run():
            async def _wakeup():
                await asyncio.sleep(1.15)
                broker.publish("wakeup", {"ok": 1})

            task = asyncio.create_task(_wakeup())
            res = await _consume_two()
            await task
            return res

        assert len(asyncio.run(_run())) == 2
    finally:
        stop_event.set()
        server.shutdown()


def test_sse_missing_broker(tmp_path):
    """Covers immediate stream close when broker is None."""
    db_file = str(tmp_path / "nobroker.sqlite")
    server, stop_event, base_url, _ = _start_isolated_server(db_file)
    try:
        SseTestHandler.broker = None

        async def _consume_closed():
            client = AsyncSseClient(base_url)
            return await client.submit_and_await_batch(
                [(TASK_UID_ONE, {"created": 1, "payload": "a.docx"})],
                timeout=SHORT_TIMEOUT_SEC,
            )

        assert asyncio.run(_consume_closed()) == {}
    finally:
        stop_event.set()
        server.shutdown()


def test_sse_parser_and_socket_errors():
    """Covers SSE parser branches, URL sanitizer, and broken sockets."""
    assert parse_sse_block(": keepalive\n\n") is None
    assert parse_sse_block("id: 123\n\n") is None
    parsed = parse_sse_block("event: custom\ndata: {\"ok\": true}\n\n")
    assert parsed == {"event": "custom", "data": {"ok": True}}
    assert _sanitize_url("http://localhost:8080/") == "http://localhost:8080"
    md_url = "[http://localhost:8080](http://localhost:8080/)"
    assert _sanitize_url(md_url) == "http://localhost:8080"

    handler = SseTestHandler.__new__(SseTestHandler)
    handler.log_message("no status args")

    class BrokenSocket:
        """Simulates disconnected client socket."""

        def write(self, _data: bytes) -> None:
            """Raises OSError on write."""
            raise OSError("disconnected")

        def flush(self) -> None:
            """No-op flush."""

    handler.wfile = BrokenSocket()
    assert handler._write_sse_chunk("event: ping\n\n") is False
    with patch.object(handler, "send_response"), patch.object(
        handler, "send_header"
    ), patch.object(handler, "end_headers"):
        handler._stream_events()


def test_config_and_worker_error(tmp_path):
    """Covers missing config fallback and worker error response stage."""
    assert load_config(str(tmp_path / "absent.json"))["port"] == 8080
    storage = PonyOrmStorage(str(tmp_path / "worker_err.sqlite"))
    storage.instruction_submit(
        1, {"created": 10, "payload": "nonexistent.docx", "session": 1}
    )
    worker = BackgroundWorker(storage=storage, poll_interval_minutes=0.01)
    assert worker.run_once() == 1
    assert storage.response_search(1, {})[0]["stage"] == "error"
    assert storage.response_search(1, {"uid": 9999}) == []


def test_module_entrypoints(tmp_path):
    """Covers __main__ entrypoints for fixtures, CLI, and HTTP server."""
    cfg_path = tmp_path / "custom.json"
    cfg_path.write_text(
        json.dumps(
            {
                "host": LOCAL_HOST,
                "port": 0,
                "db_path": str(tmp_path / "entry.sqlite"),
                "poll_interval_minutes": 0.01,
            }
        ),
        encoding="utf-8",
    )

    for mod_name in ("tests.make_fixtures", "src.cli", "src.server"):
        sys.modules.pop(mod_name, None)
    runpy.run_module("tests.make_fixtures", run_name="__main__")
    with patch.object(
        sys, "argv", ["cli", "-i", "missing_input.docx", "-o", "out.md"]
    ):
        with pytest.raises(SystemExit) as exc_info:
            runpy.run_module("src.cli", run_name="__main__")
        assert exc_info.value.code == 1

    with patch(
        "src.config.DEFAULT_CONFIG_PATH", str(cfg_path)
    ), patch.object(
        ThreadingHTTPServer, "serve_forever", side_effect=KeyboardInterrupt
    ), patch.object(
        ThreadingHTTPServer, "shutdown"
    ):
        runpy.run_module("src.server", run_name="__main__")
