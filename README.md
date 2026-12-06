# Async Docx to Markdown Converter Service (Variant 2)

Асинхронный HTTP API сервис для преобразования документов DOCX в формат Markdown с фоновым обработчиком задач на базе SQLite (PonyORM) и уведомлениями клиентов через Server-Sent Events (SSE).

## Архитектура проекта
- `src/server.py` — многопоточный HTTP-сервер (`ThreadingHTTPServer`) и поток событий `GET /rest/api/v1.0/events`.
- `src/worker.py` — фоновый процесс опроса БД по UML-диаграмме (рис. 4) с логированием в `stdout`.
- `src/events.py` — потокобезопасный брокер событий SSE.
- `src/async_client.py` — асинхронный клиент (`asyncio`), принимающий результаты по SSEerver, config, and CLI."""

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
from src.server import ApiRequestHandler, run_server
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


def _start_isolated_server():
    """Creates in-memory SQLite server and worker for integration tests."""
    storage = PonyOrmStorage(":memory:")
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
    return server, stop_event, base_url, storage, broker


def test_async_sse_client_end_to_end():
    """Verifies AsyncSseClient receives SSE events for submitted tasks."""
    server, stop_event, base_url, _, broker = _start_isolated_server()
    try:
        async def _scenario():
            client = AsyncSseClient(f"[{base_url}]({base_url}/)")
            now = int(time.time())
            await client.submit_session(SESSION_UID, {"created": now})
            broker.publish("notice", {"info": "ignored"})
            broker.publish("response", {"instruction": UNRELATED_UID})
            tasks = [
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
            return await client.submit_and_await_batch(
                tasks, timeout=SHORT_TIMEOUT_SEC
            )

        results = asyncio.run(_scenario())
        assert set(results.keys()) == {TASK_UID_ONE, TASK_UID_TWO}
        assert "Document One" in results[TASK_UID_ONE]["output"]
        assert "Document Two" in results[TASK_UID_TWO]["output"]
    finally:
        stop_event.set()
        server.shutdown()


def test_http_errors_and_edge_routes():
    """Covers header validation, 404 routes, and SSE stream branches."""
    server, stop_event, base_url, storage, broker = _start_isolated_server()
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

        storage.session_submit(SESSION_UID, {"created": 100})
        assert storage.session_adjust({"uid": SESSION_UID})["uid"] == SESSION_UID
        assert storage.instruction_adjust({"description": "no uid"}) is None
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
            first_line = next(lines)
            assert "connected" in first_line
            keepalive_seen = False
            for _ in range(15):
                line = next(lines)
                if line == ": keepalive":
                    keepalive_seen = True
                    break
            assert keepalive_seen is True

        SseTestHandler.broker = None
        async def _consume_closed_stream():
            client = AsyncSseClient(base_url)
            flag = threading.Event()
            items = []
            async for ev in client.stream_events(
                flag, timeout=SHORT_TIMEOUT_SEC
            ):
                items.append(ev)
            return items

        closed_events = asyncio.run(_consume_closed_stream())
        assert len(closed_events) == 1
    finally:
        stop_event.set()
        server.shutdown()


def test_sse_parser_and_stream_stop():
    """Covers SSE block parser branches and early stream cancellation."""
    assert parse_sse_block(": keepalive\n\n") is None
    assert parse_sse_block("id: 123\n\n") is None
    parsed = parse_sse_block("event: custom\ndata: {\"ok\": true}\n\n")
    assert parsed == {"event": "custom", "data": {"ok": True}}
    assert _sanitize_url("http://localhost:8080/") == "http://localhost:8080"

    server, stop_event, base_url, _, _ = _start_isolated_server()
    try:
        async def _early_stop():
            client = AsyncSseClient(base_url)
            flag = threading.Event()
            seen = []
            async for item in client.stream_events(
                flag, timeout=SHORT_TIMEOUT_SEC
            ):
                seen.append(item)
                flag.set()
            return seen

        events = asyncio.run(_early_stop())
        assert len(events) == 1
    finally:
        stop_event.set()
        server.shutdown()


def test_handler_socket_error_and_log_guard():
    """Covers broken pipe during SSE write and short log_message args."""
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


def test_config_worker_cli_and_entrypoints(tmp_path):
    """Covers missing config, standalone worker, CLI errors, and __main__."""
    missing_cfg = load_config(str(tmp_path / "absent.json"))
    assert missing_cfg["port"] == 8080

    custom_cfg_path = tmp_path / "custom.json"
    custom_cfg_path.write_text(
        json.dumps(
            {
                "host": LOCAL_HOST,
                "port": 18080,
                "db_path": str(tmp_path / "entry.sqlite"),
                "poll_interval_minutes": 0.01,
            }
        ),
        encoding="utf-8",
    )

    storage = PonyOrmStorage(":memory:")
    storage.instruction_submit(
        1, {"created": 10, "payload": "nonexistent.docx", "session": 1}
    )
    worker = BackgroundWorker(storage=storage, poll_interval_minutes=0.01)
    assert worker.run_once() == 1
    responses = storage.response_search(1, {})
    assert responses[0]["stage"] == "error"

    with patch.object(
        sys, "argv", ["cli", "-i", "missing_input.docx", "-o", "out.md"]
    ):
        with pytest.raises(SystemExit) as exc_info:
            runpy.run_module("src.cli", run_name="__main__")
        assert exc_info.value.code == 1

    with patch(
        "src.server.DEFAULT_CONFIG_PATH", str(custom_cfg_path)
    ), patch.object(
        ThreadingHTTPServer, "serve_forever", side_effect=KeyboardInterrupt
    ):
        runpy.run_module("src.server", run_name="__main__")