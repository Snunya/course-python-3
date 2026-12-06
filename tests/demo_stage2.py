"""Demonstration script verifying Stage 2 async SSE client on 2 inputs."""

import asyncio
import time
from src.async_client import AsyncSseClient
from src.config import load_config

SESSION_UID = 2
TASK_ONE_UID = 101
TASK_TWO_UID = 102


async def run_async_demo() -> None:
    """Subscribes to SSE stream and receives 2 converted documents."""
    cfg = load_config()
    base_url = f"http://{cfg['host']}:{cfg['port']}"
    client = AsyncSseClient(base_url)
    now = int(time.time())

    await client.submit_session(SESSION_UID, {"created": now})
    tasks = [
        (
            TASK_ONE_UID,
            {
                "created": now,
                "payload": "test_samples/sample1.docx",
                "session": SESSION_UID,
                "description": "SSE sample 1",
                "tags": "sse,one",
            },
        ),
        (
            TASK_TWO_UID,
            {
                "created": now,
                "payload": "test_samples/sample2.docx",
                "session": SESSION_UID,
                "description": "SSE sample 2",
                "tags": "sse,two",
            },
        ),
    ]
    print("Subscribing to SSE and submitting 2 tasks asynchronously...")
    results = await client.submit_and_await_batch(tasks)
    for uid, response in sorted(results.items()):
        print(f"SSE received Response for uid={uid}: {response}")


if __name__ == "__main__":
    asyncio.run(run_async_demo())
