"""Dedicated PostgreSQL LISTEN connection for inventory events."""

from __future__ import annotations

import logging
import select as select_module
import threading
import uuid
from typing import Any

import psycopg2
import psycopg2.extensions
from sqlalchemy import select
from sqlalchemy.engine import make_url

from ..config import Settings
from ..models import InventoryEvent
from .bus import InventoryEventBus

logger = logging.getLogger(__name__)


class InventoryEventListener:
    """Run one dedicated LISTEN connection in a daemon thread per API worker.

    Notifications carry only the event UUID (well below PostgreSQL's payload
    limit). The listener loads the committed event row, then publishes it to the
    bus. Notifications are processed sequentially, preserving the commit order
    relevant to per-balance versions.
    """

    def __init__(
        self,
        *,
        settings: Settings,
        loop: Any,
        bus: InventoryEventBus,
        session_factory: Any,
    ) -> None:
        self._settings = settings
        self._loop = loop
        self._bus = bus
        self._session_factory = session_factory

        listener_url = make_url(settings.database_url).set(drivername="postgresql")
        self._dsn = listener_url.render_as_string(hide_password=False)

        self._stop_event = threading.Event()
        self._thread = threading.Thread(
            target=self._run,
            name="inventory-event-listener",
            daemon=True,
        )

    def start(self) -> None:
        if not self._thread.is_alive():
            self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()

    def join(self, timeout: float | None = None) -> None:
        self._thread.join(timeout)

    # -- Thread-side helpers --------------------------------------------------

    def _call_on_loop(self, callback: Any, *args: Any) -> None:
        if self._loop.is_closed():
            return
        try:
            self._loop.call_soon_threadsafe(callback, *args)
        except RuntimeError:
            # The event loop closed during shutdown; nothing left to notify.
            pass

    def _handle_notification(self, payload: str) -> None:
        try:
            event_id = uuid.UUID(payload)
            with self._session_factory() as session:
                event = session.execute(
                    select(InventoryEvent).where(InventoryEvent.event_id == event_id)
                ).scalar_one_or_none()
                if event is None:
                    logger.error("No inventory event row for notification %s", payload)
                    self._call_on_loop(
                        self._bus.resync_subscribers, "event row missing"
                    )
                    return
                event_payload = event.payload
            self._call_on_loop(self._bus.on_event, event_payload)
        except Exception:
            logger.exception("Failed to load inventory event for notification %s", payload)
            self._call_on_loop(self._bus.resync_subscribers, "event load failed")

    def _run(self) -> None:
        settings = self._settings
        min_delay = max(0.05, settings.listener_reconnect_min_seconds)
        max_delay = max(min_delay, settings.listener_reconnect_max_seconds)
        delay = min_delay

        while not self._stop_event.is_set():
            conn = None
            connected = False
            try:
                conn = psycopg2.connect(
                    self._dsn,
                    connect_timeout=5,
                    application_name="warehouse-event-listener",
                )
                conn.set_isolation_level(
                    psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT
                )
                with conn.cursor() as cursor:
                    cursor.execute("LISTEN inventory_events")

                connected = True
                self._call_on_loop(self._bus.on_connected)
                delay = min_delay

                while not self._stop_event.is_set():
                    ready, _, _ = select_module.select(
                        [conn], [], [], settings.listener_poll_seconds
                    )
                    if not ready:
                        continue
                    conn.poll()
                    while conn.notifies:
                        notification = conn.notifies.pop(0)
                        self._handle_notification(notification.payload)
            except Exception as exc:
                if not self._stop_event.is_set():
                    logger.warning("Inventory event listener error: %s", exc)
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:  # pragma: no cover - best-effort close
                        pass
                if connected:
                    self._call_on_loop(
                        self._bus.on_disconnected,
                        "database listener connection closed",
                    )
            if not self._stop_event.is_set():
                self._stop_event.wait(delay)
                delay = min(delay * 2, max_delay)
