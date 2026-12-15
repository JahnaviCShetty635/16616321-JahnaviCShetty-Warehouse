"""Persistence and cross-instance SSE fan-out test.

A second, freshly created FastAPI application instance is started on another
port against the same PostgreSQL database. It must see previously committed
data, and an SSE client connected to the first instance must receive a commit
made through the second instance (via PostgreSQL LISTEN/NOTIFY).
"""

from __future__ import annotations

import socket
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager

import httpx
import uvicorn

from app.main import create_app
from tests.helpers import new_tx_id, receive_body
from tests.test_sse import SSEStream


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@contextmanager
def _second_app_server() -> Iterator[str]:
    """Run a fresh application instance in another thread on a free port."""

    port = _free_port()
    config = uvicorn.Config(
        create_app(),
        host="127.0.0.1",
        port=port,
        log_level="warning",
        access_log=False,
        ws="none",
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, name="secondary-uvicorn", daemon=True)
    thread.start()

    deadline = time.monotonic() + 30.0
    while not server.started:
        if not thread.is_alive():
            raise RuntimeError("Secondary test server exited during startup")
        if time.monotonic() > deadline:
            raise RuntimeError("Timed out waiting for secondary test server startup")
        time.sleep(0.05)

    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=15.0)


def test_second_app_instance_reads_persisted_data_and_fans_out_sse(
    live_server: str, client: httpx.Client
) -> None:
    pre_tx = new_tx_id()
    pre = client.post(
        "/inventory/receive",
        json=receive_body(
            transaction_id=pre_tx,
            bin="PERSIST-BIN",
            sku="PERSIST-SKU",
            batch="PERSIST-LOT",
            quantity=5,
            operator="primary",
        ),
    )
    assert pre.status_code == 201, pre.text

    with _second_app_server() as secondary_url:
        with httpx.Client(base_url=secondary_url, timeout=15.0) as secondary:
            # A fresh app instance reads data committed by the first instance.
            persisted = secondary.get("/inventory/PERSIST-BIN")
            assert persisted.status_code == 200, persisted.text
            assert persisted.json()["total_quantity"] == 5
            assert persisted.json()["items"][0]["version"] == 1

            persisted_history = secondary.get("/transactions/PERSIST-BIN")
            assert persisted_history.status_code == 200
            assert [
                tx["transaction_id"]
                for tx in persisted_history.json()["transactions"]
            ] == [pre_tx]

            stream = SSEStream(live_server).start()
            try:
                snapshot = stream.next_event()
                assert snapshot.event == "snapshot"
                assert len(snapshot.data["balances"]) == 1
                assert snapshot.data["balances"][0]["bin"] == "PERSIST-BIN"
                assert snapshot.data["balances"][0]["quantity"] == 5

                # Commit through the second instance; the SSE client is connected
                # to the first instance and must still receive the event.
                post_tx = new_tx_id()
                posted = secondary.post(
                    "/inventory/receive",
                    json=receive_body(
                        transaction_id=post_tx,
                        bin="PERSIST-BIN",
                        sku="PERSIST-SKU",
                        batch="PERSIST-LOT",
                        quantity=4,
                        operator="secondary",
                    ),
                )
                assert posted.status_code == 201, posted.text

                event = stream.next_event(timeout=10.0)
                assert event.event == "inventory"
                assert event.id == event.data["event_id"]
                assert event.data["transaction_id"] == post_tx
                assert event.data["kind"] == "RECEIVE"
                assert event.data["operator"] == "secondary"
                assert event.data["balances"][0]["bin"] == "PERSIST-BIN"
                assert event.data["balances"][0]["quantity"] == 9
                assert event.data["balances"][0]["version"] == 2

                # Both instances now read the same persisted state.
                for http_client in (client, secondary):
                    inventory = http_client.get("/inventory/PERSIST-BIN")
                    assert inventory.status_code == 200
                    assert inventory.json()["total_quantity"] == 9
                    assert inventory.json()["items"][0]["version"] == 2

                    history = http_client.get(
                        "/transactions/PERSIST-BIN", params={"limit": 100}
                    )
                    assert history.status_code == 200
                    assert [
                        tx["transaction_id"]
                        for tx in history.json()["transactions"]
                    ] == [post_tx, pre_tx]
            finally:
                stream.close()
