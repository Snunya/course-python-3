"""Thread-safe Server-Sent Events pub/sub broker."""

import json
import queue
import threading
from typing import Any


class EventBroker:
    """Manages active SSE subscriber queues and broadcasts events."""

    def __init__(self) -> None:
        """Initializes subscriber registry and synchronization lock."""
        self._subscribers: list[queue.Queue[str]] = []
        self._lock = threading.Lock()

    def subscribe(self) -> queue.Queue[str]:
        """Registers a new SSE client queue."""
        subscriber: queue.Queue[str] = queue.Queue()
        with self._lock:
            self._subscribers.append(subscriber)
        return subscriber

    def unsubscribe(self, subscriber: queue.Queue[str]) -> None:
        """Removes an SSE client queue on disconnect."""
        with self._lock:
            if subscriber in self._subscribers:
                self._subscribers.remove(subscriber)

    def publish(self, event_name: str, payload: dict[str, Any]) -> None:
        """Formats and pushes an SSE frame to all connected clients."""
        data_str = json.dumps(payload)
        frame = f"event: {event_name}\ndata: {data_str}\n\n"
        with self._lock:
            targets = list(self._subscribers)
        for sub in targets:
            sub.put(frame)
