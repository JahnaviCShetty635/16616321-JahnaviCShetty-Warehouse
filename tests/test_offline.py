"""Offline-oriented conflict handling tests.

There is no separate offline endpoint: offline clients buffer operations and
replay them with a client-generated transaction_id and optional occurred_at.
The server validates each operation against current committed stock when it
arrives. Server commit order is authoritative; occurred_at is audit metadata.
"""

from __future__ import annotations

import httpx

from tests.helpers import new_tx_id, pick_body, receive_body


def test_stale_offline_pick_is_rejected_then_retry_with_same_id_succeeds_after_restock(
    client: httpx.Client,
) -> None:
    received_id = new_tx_id()
    assert client.post(
        "/inventory/receive",
        json=receive_body(
            transaction_id=received_id,
            bin="OFFLINE-BIN",
            sku="OFFLINE-SKU",
            batch="OFFLINE-LOT",
            quantity=10,
            operator="receiver",
        ),
    ).status_code == 201

    # Another device consumes most of the stock while the handheld is offline.
    online_pick_id = new_tx_id()
    assert client.post(
        "/inventory/pick",
        json=pick_body(
            transaction_id=online_pick_id,
            bin="OFFLINE-BIN",
            sku="OFFLINE-SKU",
            batch="OFFLINE-LOT",
            quantity=8,
            operator="online-picker",
        ),
    ).status_code == 201

    # The offline device believed 10 units were present and queued this pick
    # earlier (older occurred_at), but it reaches the server only now.
    offline_pick_id = new_tx_id()
    offline_body = pick_body(
        transaction_id=offline_pick_id,
        bin="OFFLINE-BIN",
        sku="OFFLINE-SKU",
        batch="OFFLINE-LOT",
        quantity=5,
        operator="field-operator",
        device_id="handheld-3",
        occurred_at="2026-01-01T08:00:00Z",
    )

    first_attempt = client.post("/inventory/pick", json=offline_body)
    assert first_attempt.status_code == 409, first_attempt.text
    error = first_attempt.json()["error"]
    assert error["code"] == "INSUFFICIENT_STOCK"
    assert error["details"]["requested"] == 5
    assert error["details"]["available"] == 2

    # A network-style retry of the same queued operation is still rejected while
    # the conflict persists, and still leaves no ledger/idempotency residue.
    second_attempt = client.post("/inventory/pick", json=offline_body)
    assert second_attempt.status_code == 409

    inventory = client.get("/inventory/OFFLINE-BIN").json()
    assert inventory["total_quantity"] == 2
    assert inventory["items"][0]["version"] == 2
    history = client.get("/transactions/OFFLINE-BIN", params={"limit": 100}).json()
    assert len(history["transactions"]) == 2
    assert offline_pick_id not in {
        tx["transaction_id"] for tx in history["transactions"]
    }

    # Stock arrives later. The same queued offline operation may now be retried
    # with the SAME transaction_id and succeeds exactly once.
    restock_id = new_tx_id()
    assert client.post(
        "/inventory/receive",
        json=receive_body(
            transaction_id=restock_id,
            bin="OFFLINE-BIN",
            sku="OFFLINE-SKU",
            batch="OFFLINE-LOT",
            quantity=5,
            operator="receiver",
        ),
    ).status_code == 201

    accepted = client.post("/inventory/pick", json=offline_body)
    assert accepted.status_code == 201, accepted.text
    assert accepted.headers["Idempotent-Replayed"] == "false"
    body = accepted.json()
    assert body["transaction_id"] == offline_pick_id
    assert body["kind"] == "PICK"
    assert body["operator"] == "field-operator"
    assert body["device_id"] == "handheld-3"
    assert body["occurred_at"].startswith("2026-01-01T08:00:00")
    assert body["balances"][0]["quantity"] == 2
    assert body["balances"][0]["version"] == 4

    replay = client.post("/inventory/pick", json=offline_body)
    assert replay.status_code == 201
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert replay.json() == body

    inventory = client.get("/inventory/OFFLINE-BIN").json()
    assert inventory["total_quantity"] == 2
    assert inventory["items"][0]["version"] == 4

    # Commit order is authoritative: the offline pick with the older occurred_at
    # is the newest history entry because it committed last.
    history = client.get("/transactions/OFFLINE-BIN", params={"limit": 100}).json()
    transactions = history["transactions"]
    assert len(transactions) == 4
    assert [tx["transaction_id"] for tx in transactions] == [
        offline_pick_id,
        restock_id,
        online_pick_id,
        received_id,
    ]
    offline_tx = transactions[0]
    assert offline_tx["operator"] == "field-operator"
    assert offline_tx["device_id"] == "handheld-3"
    assert offline_tx["occurred_at"].startswith("2026-01-01T08:00:00")
    assert offline_tx["lines"][0]["quantity"] == 5
