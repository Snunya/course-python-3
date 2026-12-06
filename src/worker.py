"""Background task executor implementing UML sequence diagram (Fig. 4)."""

import logging
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
from src.constants import (
    EVENT_RESPONSE,
    EXIT_SUCCESS,
    SECONDS_PER_MINUTE,
    STAGE_DONE,
    STAGE_ERROR,
    ZERO_VALUE,
)
from src.events import EventBroker
from src.storage.base import BaseStorage


def create_stdout_logger() -> logging.Logger:
    """Configures logger writing all worker events to stdout."""
    logger = logging.getLogger("background_worker")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            "%(asctime)s [%(levelname)s] %(message)s"
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    return logger


def _prepare_input_file(payload: str, work_dir: str) -> str:
    """Writes task parameters or copies source file into temporary input."""
    input_path = os.path.join(work_dir, "input_task.docx")
    if payload and os.path.isfile(payload):
        shutil.copyfile(payload, input_path)
    else:
        with open(input_path, "w", encoding="utf-8") as handle:
            handle.write(payload)
    return input_path


def _invoke_cli_utility(payload: str) -> tuple[str, str, str]:
    """Executes CLI utility with input/output files and collects result."""
    with tempfile.TemporaryDirectory() as work_dir:
        input_path = _prepare_input_file(payload, work_dir)
        output_path = os.path.join(work_dir, "output_result.md")
        cmd = [
            sys.executable,
            "-m",
            "src.cli",
            "-i",
            input_path,
            "-o",
            output_path,
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if proc.returncode == EXIT_SUCCESS and os.path.isfile(output_path):
            with open(output_path, "r", encoding="utf-8") as handle:
                return handle.read(), STAGE_DONE, ""
        err_msg = proc.stderr.strip() or "CLI execution failed"
        return "", STAGE_ERROR, err_msg


class BackgroundWorker:
    """Periodic background worker executing pending instructions."""

    def __init__(
        self,
        storage: BaseStorage,
        poll_interval_minutes: float,
        stop_event: threading.Event | None = None,
        broker: EventBroker | None = None,
    ):
        """Initializes worker state, stdout logger, and SSE broker."""
        self.storage = storage
        self.poll_interval_minutes = poll_interval_minutes
        self.last_update = ZERO_VALUE
        self.stop_event = stop_event or threading.Event()
        self.broker = broker
        self.logger = create_stdout_logger()

    def _process_single_instruction(self, inst: dict[str, Any]) -> None:
        """Runs CLI utility, saves Response, and publishes SSE event."""
        uid = inst["uid"]
        payload = inst["payload"]
        self.logger.info(
            "Starting task for Instruction uid=%s, payload=%s", uid, payload
        )
        output, stage, error = _invoke_cli_utility(payload)
        self.logger.info(
            "CLI utility completed for Instruction uid=%s with stage=%s",
            uid,
            stage,
        )
        saved = self.storage.save_response(
            {
                "created": int(time.time()),
                "output": output,
                "stage": stage,
                "error": error,
                "instruction": uid,
                "cache_hit": ZERO_VALUE,
            }
        )
        self.logger.info(
            "Saved Response uid=%s for Instruction uid=%s",
            saved["uid"],
            uid,
        )
        if self.broker is not None:
            self.broker.publish(EVENT_RESPONSE, saved)

    def run_once(self) -> int:
        """Executes single iteration of UML sequence loop."""
        self.logger.info(
            "Polling database for Instruction with created > %s",
            self.last_update,
        )
        records = self.storage.fetch_instructions_after(self.last_update)
        if records:
            triggered = int(time.time())
            self.logger.info(
                "Fetched %s instruction(s); set triggered=%s",
                len(records),
                triggered,
            )
            for inst in records:
                self._process_single_instruction(inst)
            self.last_update = triggered
            self.logger.info("Updated last_update=%s", self.last_update)
            return len(records)

        wait_seconds = self.poll_interval_minutes * SECONDS_PER_MINUTE
        self.logger.info(
            "No new instructions; waiting %s minute(s)",
            self.poll_interval_minutes,
        )
        self.stop_event.wait(timeout=wait_seconds)
        return ZERO_VALUE

    def run_forever(self) -> None:
        """Runs continuous polling loop until stop_event is set."""
        self.logger.info(
            "Background worker started (interval=%s min)",
            self.poll_interval_minutes,
        )
        while not self.stop_event.is_set():
            self.run_once()
        self.logger.info("Background worker stopped")
