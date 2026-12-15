"""SSE integration tests against a live uvicorn server."""

from __future__ import annotations

import json
import queue
import threading
from dataclasses import dataclass
from typing import Any

import httpx

from tests.helpers import move_body, new_tx_id, pick_body, receive_body


@dataclass
class SSEEvent:
    event: str | None
    data: dict[str, Any]
    id: str | None


class SSEStream:
    """Consume an SSE endpoint in a background thread and expose parsed events."""

    def __init__(self, base_url: str, params: dict[str, str] | None = None) -> None:
        self._base_url = base_url
        self._params = params or {}
        self._events: queue.Queue[SSEEvent | Exception] = queue.Queue()
        self._client = httpx.Client(
            base_url=base_url,
            timeout=httpx.Timeout(connect=5.0, read=None, write=10.0, pool=5.0),
        )
        self._response: httpx.Response | None = None
        self._thread = threading.Thread(target=self._run, name="sse-test-reader", daemon=True)
        self.status_code: int | None = None

    def start(self) -> "SSEStream":
        self._thread.start()
        return self

    def _run(self) -> None:
        try:
            with self._client.stream(
                "GET", "/stream/inventory", params=self._params
            ) as response:
                self.status_code = response.status_code
                self._response = response
                if response.status_code != 200:
                    response.read()
                    self._events.put(
                        RuntimeError(
                            f"SSE stream failed with {response.status_code}: {response.text}"
                        )
                    )
                    return

                event_name: str | None = None
                event_id: str | None = None
                data_lines: list[str] = []
                for line in response.iter_lines():
                    if line == "":
                        if data_lines:
                            payload = json.loads("\n".join(data_lines))
                            self._events.put(
                                SSEEvent(event=event_name, data=payload, id=event_id)
                            )
                        event_name = None
                        event_id = None
                        data_lines = []
                    elif line.startswith(":"):
                        continue  # heartbeat comment
                    elif line.startswith("event:"):
                        event_name = line.split(":", 1)[1].strip()
                    elif line.startswith("data:"):
                        data_lines.append(line.split(":", 1)[1].strip())
                    elif line.startswith("id:"):
                        event_id = line.split(":", 1)[1].strip()
                self._events.put(EOFError("SSE stream ended unexpectedly"))
        except Exception as exc:  # closed streams surface as read errors
            self._events.put(exc)

    def next_event(self, timeout: float = 10.0) -> SSEEvent:
        item = self._events.get(timeout=timeout)
        if isinstance(item, Exception):
            raise item
        return item

    def close(self) -> None:
        response = self._response
        if response is not None:
            try:
                response.close()
            except Exception:
                pass
        try:
            self._client.close()
        except Exception:
            pass
        self._thread.join(timeout=5.0)


def test_stream_emits_snapshot_then_committed_changes_only(
    live_server: str, client: httpx.Client
) -> None:
    stream = SSEStream(live_server).start()
    try:
        snapshot = stream.next_event()
        assert stream.status_code == 200
        assert snapshot.event == "snapshot"
        assert snapshot.id is None
        assert snapshot.data["type"] == "snapshot"
        assert snapshot.data["balances"] == []
        assert snapshot.data["generated_at"]

        receive_tx = new_tx_id()
        received = client.post(
            "/inventory/receive",
            json=receive_body(transaction_id=receive_tx, bin="BIN-1", quantity=7),
        )
        assert received.status_code == 201

        event = stream.next_event()
        assert event.event == "inventory"
        assert event.id == event.data["event_id"]
        assert event.data["type"] == "inventory"
        assert event.data["transaction_id"] == receive_tx
        assert event.data["kind"] == "RECEIVE"
        assert event.data["operator"] == "alice"
        assert event.data["balances"] == received.json()["balances"]

        pick_tx = new_tx_id()
        picked = client.post(
            "/inventory/pick",
            json=pick_body(transaction_id=pick_tx, bin="BIN-1", quantity=2),
        )
        assert picked.status_code == 201
        picked_event = stream.next_event()
        assert picked_event.data["transaction_id"] == pick_tx
        assert picked_event.data["balances"][0]["quantity"] == 5
        assert picked_event.data["balances"][0]["version"] == 2

        # A rejected operation must not publish an event. The next event observed
        # must belong to the following successful receive.
        rejected = client.post(
            "/inventory/pick", json=pick_body(bin="BIN-1", quantity=100)
        )
        assert rejected.status_code == 409
        after_reject_tx = new_tx_id()
        accepted = client.post(
            "/inventory/receive",
            json=receive_body(transaction_id=after_reject_tx, bin="BIN-1", quantity=1),
        )
        assert accepted.status_code == 201
        after_reject = stream.next_event()
        assert after_reject.event == "inventory"
        assert after_reject.data["transaction_id"] == after_reject_tx
        assert after_reject.data["balances"][0]["quantity"] == 6

        # An idempotent replay also publishes nothing; the next event is the
        # following new transaction.
        replay = client.post(
            "/inventory/receive",
            json=receive_body(transaction_id=after_reject_tx, bin="BIN-1", quantity=1),
        )
        assert replay.status_code == 201
        assert replay.headers["Idempotent-Replayed"] == "true"
        final_tx = new_tx_id()
        final = client.post(
            "/inventory/receive",
            json=receive_body(transaction_id=final_tx, bin="BIN-1", quantity=1),
        )
        assert final.status_code == 201
        final_event = stream.next_event()
        assert final_event.data["transaction_id"] == final_tx
        assert final_event.data["balances"][0]["quantity"] == 7
        assert final_event.data["balances"][0]["version"] == 4
    finally:
        stream.close()


def test_stream_filter_snapshot_and_move_events(
    live_server: str, client: httpx.Client
) -> None:
    assert client.post(
        "/inventory/receive",
        json=receive_body(bin="BIN-A", sku="SKU-1", batch="LOT-1", quantity=10),
    ).status_code == 201
    assert client.post(
        "/inventory/receive",
        json=receive_body(bin="BIN-B", sku="SKU-1", batch="LOT-1", quantity=5),
    ).status_code == 201

    stream = SSEStream(live_server, params={"bin": "BIN-B"}).start()
    try:
        snapshot = stream.next_event()
        assert snapshot.event == "snapshot"
        assert len(snapshot.data["balances"]) == 1
        snap_balance = snapshot.data["balances"][0]
        assert snap_balance["bin"] == "BIN-B"
        assert snap_balance["quantity"] == 5
        assert snap_balance["version"] == 1

        # This receive affects BIN-A only and must be filtered out.
        assert client.post(
            "/inventory/receive",
            json=receive_body(bin="BIN-A", sku="SKU-1", batch="LOT-1", quantity=2),
        ).status_code == 201

        move_tx = new_tx_id()
        moved = client.post(
            "/inventory/move",
            json=move_body(
                transaction_id=move_tx,
                from_bin="BIN-B",
                to_bin="BIN-A",
                sku="SKU-1",
                batch="LOT-1",
                quantity=2,
            ),
        )
        assert moved.status_code == 201
        # A MOVE event contains both legs, but the filtered stream exposes only BIN-B.
        event = stream.next_event()
        assert event.event == "inventory"
        assert event.data["transaction_id"] == move_tx
        assert event.data["kind"] == "MOVE"
        assert [b["bin"] for b in event.data["balances"]] == ["BIN-B"]
        assert event.data["balances"][0]["quantity"] == 3
        assert event.data["balances"][0]["version"] == 2

        # Another filtered-out operation (source BIN-A, destination BIN-C).
        assert client.post(
            "/inventory/move",
            json=move_body(
                from_bin="BIN-A",
                to_bin="BIN-C",
                sku="SKU-1",
                batch="LOT-1",
                quantity=1,
            ),
        ).status_code == 201
        next_tx = new_tx_id()
        assert client.post(
            "/inventory/receive",
            json=receive_body(
                transaction_id=next_tx, bin="BIN-B", sku="SKU-1", batch="LOT-1", quantity=1
            ),
        ).status_code == 201

        next_event = stream.next_event()
        assert next_event.data["transaction_id"] == next_tx
        assert next_event.data["balances"][0]["bin"] == "BIN-B"
        assert next_event.data["balances"][0]["quantity"] == 4
    finally:
        stream.close()
