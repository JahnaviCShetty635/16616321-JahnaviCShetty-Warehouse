"""In-process pub/sub bus bridging the PostgreSQL listener and SSE clients.

The listener thread never touches asyncio queues directly. It schedules the
callbacks below on the event loop with ``loop.call_soon_threadsafe``. All bus
state is therefore owned by one event loop and needs no locks.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)

# Sentinel placed in a subscriber queue to make the SSE generator wake and end.
CLOSED = object()


class StreamUnavailableError(RuntimeError):
    """Raised when no database event listener is currently ready."""


@dataclass(eq=False)
class Subscriber:
    queue: asyncio.Queue[Any]
    closed: bool = field(default=False)


class InventoryEventBus:
    def __init__(self, *, queue_size: int) -> None:
        self._loop = asyncio.get_running_loop()
        self._queue_size = queue_size
        self._subscribers: set[Subscriber] = set()
        self._active = False
        self._ready = asyncio.Event()

    @property
    def active(self) -> bool:
        return self._active

    async def subscribe(self, timeout: float) -> Subscriber:
        """Wait for a live PostgreSQL listener, then register a bounded queue."""

        if not self._active:
            try:
                await asyncio.wait_for(self._ready.wait(), timeout=timeout)
            except asyncio.TimeoutError as exc:
                raise StreamUnavailableError(
                    "The inventory event listener is not connected to PostgreSQL."
                ) from exc
        if not self._active:
            raise StreamUnavailableError(
                "The inventory event listener is not connected to PostgreSQL."
            )

        subscriber = Subscriber(queue=asyncio.Queue(maxsize=self._queue_size))
        self._subscribers.add(subscriber)
        return subscriber

    def unsubscribe(self, subscriber: Subscriber) -> None:
        self._subscribers.discard(subscriber)
        subscriber.closed = True

    def _close_subscriber(self, subscriber: Subscriber) -> None:
        self._subscribers.discard(subscriber)
        if subscriber.closed:
            return
        subscriber.closed = True
        # Wake a waiting SSE generator promptly, even if its queue was full.
        while True:
            try:
                subscriber.queue.get_nowait()
            except asyncio.QueueEmpty:
                break
        try:
            subscriber.queue.put_nowait(CLOSED)
        except asyncio.QueueFull:  # pragma: no cover - queue was just drained
            pass

    # -- Callbacks invoked on the event loop by the listener thread ----------

    def on_connected(self) -> None:
        self._active = True
        self._ready.set()

    def on_disconnected(self, reason: str = "listener disconnected") -> None:
        was_active = self._active
        self._active = False
        self._ready.clear()
        if was_active:
            logger.warning("Inventory event listener disconnected: %s", reason)
        for subscriber in list(self._subscribers):
            self._close_subscriber(subscriber)

    def on_event(self, payload: dict[str, Any]) -> None:
        if not self._active:
            return
        for subscriber in list(self._subscribers):
            if subscriber.closed:
                continue
            try:
                subscriber.queue.put_nowait(payload)
            except asyncio.QueueFull:
                logger.warning(
                    "Closing slow SSE subscriber after its bounded queue filled"
                )
                self._close_subscriber(subscriber)

    def resync_subscribers(self, reason: str = "event delivery failed") -> None:
        """Force connected clients to reconnect and reload a fresh snapshot."""

        if self._subscribers:
            logger.warning("Resyncing SSE subscribers: %s", reason)
        for subscriber in list(self._subscribers):
            self._close_subscriber(subscriber)

    def shutdown(self) -> None:
        self.on_disconnected("application shutdown")
