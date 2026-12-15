"""Shared pytest fixtures.

Tests run against a real PostgreSQL database and a real uvicorn server so that
row locking, constraints, LISTEN/NOTIFY, and SSE streaming are exercised exactly
as in deployment. Credentials come only from environment variables.
"""

from __future__ import annotations

import os
import socket
import threading
import time

import httpx
import pytest
import uvicorn
from sqlalchemy import text

TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")
if not TEST_DATABASE_URL:
    raise RuntimeError(
        "TEST_DATABASE_URL must be set to a dedicated PostgreSQL test database "
        "(each test truncates its tables)."
    )

# The application reads DATABASE_URL. Point it at the dedicated test database
# before importing any application modules.
os.environ["DATABASE_URL"] = TEST_DATABASE_URL
# Faster heartbeats keep stream teardown responsive in tests.
os.environ.setdefault("SSE_HEARTBEAT_SECONDS", "1.0")

from app.db import engine  # noqa: E402
from app.main import app  # noqa: E402


def _pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.fixture(scope="session")
def live_server() -> str:
    """Run the FastAPI app under uvicorn in a background thread."""

    port = _pick_free_port()
    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=port,
        log_level="warning",
        access_log=False,
        ws="none",  # SSE only; avoids loading unused WebSocket implementations
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, name="test-uvicorn", daemon=True)
    thread.start()

    deadline = time.monotonic() + 30.0
    while not server.started:
        if not thread.is_alive():
            raise RuntimeError("Test server exited during startup")
        if time.monotonic() > deadline:
            raise RuntimeError("Timed out waiting for test server startup")
        time.sleep(0.05)

    base_url = f"http://127.0.0.1:{port}"
    try:
        yield base_url
    finally:
        server.should_exit = True
        thread.join(timeout=15.0)


@pytest.fixture(autouse=True)
def _clean_database(live_server: str) -> None:
    """Give every test a fresh schema state without recreating tables."""

    with engine.begin() as conn:
        conn.execute(
            text(
                "TRUNCATE TABLE inventory_events, inventory_movements, transactions, "
                "inventory_balances, batches, bins, skus, warehouses "
                "RESTART IDENTITY CASCADE"
            )
        )
    yield


@pytest.fixture
def client(live_server: str) -> httpx.Client:
    with httpx.Client(base_url=live_server, timeout=15.0) as http_client:
        yield http_client
