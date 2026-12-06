"""Demonstration script verifying Stage 1 on 2 sample inputs."""

import time
from src.client import ApiClient
from src.config import load_config

SESSION_UID = 1
FIRST_TASK_UID = 1
SECOND_TASK_UID = 2
WAIT_BUFFER_SEC = 1.0
SECONDS_PER_MIN = 60


def run_demo() -> None:
    """Submits two tasks and verifies asynchronous background execution."""
    cfg = load_config()
    base_url = f"http://{cfg['host']}:{cfg['port']}"
    client = ApiClient(base_url)
    now = int(time.time())

    client.session_submit(SESSION_UID, {"created": now})
    task_one = {
        "created": now,
        "payload": "test_samples/sample1.docx",
        "session": SESSION_UID,
        "description": "First document",
        "tags": "demo,one",
    }
    task_two = {
        "created": now,
        "payload": "test_samples/sample2.docx",
        "session": SESSION_UID,
        "description": "Second document",
        "tags": "demo,two",
    }
    print("1. PUT task 1:", client.instruction_submit(FIRST_TASK_UID, task_one))
    print(
        "2. PUT task 2:",
        client.instruction_submit(SECOND_TASK_UID, task_two),
    )
    print(
        "3. Responses right after PUT:",
        client.response_search(FIRST_TASK_UID, {}),
        client.response_search(SECOND_TASK_UID, {}),
    )

    delay = cfg["poll_interval_minutes"] * SECONDS_PER_MIN + WAIT_BUFFER_SEC
    print(f"4. Waiting {delay:.1f}s for background worker...")
    time.sleep(delay)

    print("5. Response 1:", client.response_search(FIRST_TASK_UID, {}))
    print("6. Response 2:", client.response_search(SECOND_TASK_UID, {}))


if __name__ == "__main__":
    run_demo()
