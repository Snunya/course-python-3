"""Configuration loader for the web application."""

import json
import os
from typing import Any
from src.constants import (
    DEFAULT_CONFIG_PATH,
    DEFAULT_DB_PATH,
    DEFAULT_HOST,
    DEFAULT_POLL_MINUTES,
    DEFAULT_PORT,
)


def load_config(config_path: str = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    """Loads server and background worker settings from JSON file."""
    config: dict[str, Any] = {
        "host": DEFAULT_HOST,
        "port": DEFAULT_PORT,
        "db_path": DEFAULT_DB_PATH,
        "poll_interval_minutes": DEFAULT_POLL_MINUTES,
    }
    if os.path.exists(config_path):
        with open(config_path, "r", encoding="utf-8") as handle:
            loaded = json.load(handle)
        config.update(loaded)
    return config
