"""Asynchronous HTTP client consuming Server-Sent Events (SSE)."""

import asyncio
import json
import threading
from collections.abc import AsyncIterator
from typing import Any
import requests
from src.client import ApiClient, _sanitize_url
from src.constants import (
    EVENT_CONNECTED,
    EVENT_RESPONSE,
    HEADER_ACCEPT,
    HEADER_LANGUAGE,
    LANG_EN,
    MEDIA_SSE,
    SSE_DEFAULT_TIMEOUT_SEC,
    SSE_STREAM_CHUNK_SIZE,
)


def parse_sse_block(block: str) -> dict[str, Any] | None:
    """Parses raw SSE frame lines into event name and JSON payload."""
    event_name = "message"
    data_lines: list[str] = []
    for raw_line in block.splitlines():
        line = raw_line.strip()
        if not line or line.startswith(":"):
            continue
        if line.startswith("event:"):
            event_name = line.split(":", 1)[1].strip()
        elif line.startswith("data:"):
            data_lines.append(line.split(":", 1)[1].strip())
    if not data_lines:
        return None
    raw_json = "\n".join(data_lines)
    return {"event": event_name, "data": json.loads(raw_json)}


def _read_sse_lines(
    url: str,
    headers: dict[str, str],
    timeout: float,
    loop: asyncio.AbstractEventLoop,
    out_queue: asyncio.Queue[dict[str, Any] | None],
    stop_flag: threading.Event,
) -> None:
    """Reads streaming HTTP response in background thread and enqueues."""
    buffer: list[str] = []
    try:
        with requests.get(
            url, headers=headers, stream=True, timeout=timeout
        ) as resp:
            lines = resp.iter_lines(
                chunk_size=SSE_STREAM_CHUNK_SIZE, decode_unicode=True
            )
            for raw in lines:
                if stop_flag.is_set():
                    break
                if raw == "":
                    parsed = parse_sse_block("\n".join(buffer))
                    buffer.clear()
                    if parsed is not None:
                        loop.call_soon_threadsafe(out_queue.put_nowait, parsed)
                else:
                    buffer.append(raw)
    finally:
        loop.call_soon_threadsafe(out_queue.put_nowait, None)


def _record_matching_response(
    event: dict[str, Any],
    expected: set[int],
    collected: dict[int, dict[str, Any]],
) -> bool:
    """Stores matching response event and returns True when complete."""
    if event["event"] != EVENT_RESPONSE:
        return False
    body = event["data"]
    inst_id = body.get("instruction")
    if inst_id in expected:
        collected[inst_id] = body
    return len(collected) == len(expected)


class AsyncSseClient:
    """Asynchronous client combining REST commands with SSE notifications."""

    def __init__(self, base_url: str):
        """Initializes underlying REST client and SSE stream settings."""
        self.base_url = _sanitize_url(base_url)
        self.rest = ApiClient(self.base_url)
        self.sse_headers = {
            HEADER_ACCEPT: MEDIA_SSE,
            HEADER_LANGUAGE: LANG_EN,
        }

    async def submit_session(
        self, uid: int, data: dict[str, Any]
    ) -> dict[str, Any]:
        """Asynchronously submits session entity."""
        return await asyncio.to_thread(self.rest.session_submit, uid, data)

    async def submit_instruction(
        self, uid: int, data: dict[str, Any]
    ) -> dict[str, Any]:
        """Asynchronously submits instruction entity."""
        return await asyncio.to_thread(
            self.rest.instruction_submit, uid, data
        )

    async def stream_events(
        self,
        stop_flag: threading.Event,
        timeout: float = SSE_DEFAULT_TIMEOUT_SEC,
    ) -> AsyncIterator[dict[str, Any]]:
        """Yields parsed Server-Sent Events asynchronously."""
        loop = asyncio.get_running_loop()
        out_queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        url = f"{self.base_url}/rest/api/v1.0/events"
        reader = threading.Thread(
            target=_read_sse_lines,
            args=(url, self.sse_headers, timeout, loop, out_queue, stop_flag),
            daemon=True,
        )
        reader.start()
        while True:
            item = await asyncio.wait_for(out_queue.get(), timeout=timeout)
            if item is None:
                break
            yield item

    async def _submit_batch(
        self, tasks: list[tuple[int, dict[str, Any]]]
    ) -> None:
        """Submits all instructions in the batch over REST."""
        for uid, payload in tasks:
            await self.submit_instruction(uid, payload)

    async def submit_and_await_batch(
        self,
        tasks: list[tuple[int, dict[str, Any]]],
        timeout: float = SSE_DEFAULT_TIMEOUT_SEC,
    ) -> dict[int, dict[str, Any]]:
        """Subscribes to SSE, submits tasks, and collects responses."""
        stop_flag = threading.Event()
        expected = {uid for uid, _ in tasks}
        collected: dict[int, dict[str, Any]] = {}
        try:
            async for event in self.stream_events(stop_flag, timeout=timeout):
                if event["event"] == EVENT_CONNECTED:
                    await self._submit_batch(tasks)
                elif _record_matching_response(event, expected, collected):
                    break
        finally:
            stop_flag.set()
        return collected
