"""Idempotency tests, including simultaneous duplicate requests."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

import httpx

from tests.helpers import new_tx_id, pick_body, receive_body


def _concurrent_posts(
    base_url: str, path: str, bodies: list[dict]
) -> list[httpx.Response]:
    """Fire one HTTP request per body at the same time and return responses in order."""

    barrier = threading.Barrier(len(bodies))

    def worker(body: dict) -> httpx.Response:
        barrier.wait(timeout=15)
        return httpx.post(f"{base_url}{path}", json=body, timeout=30.0)

    responses: list[httpx.Response | None] = [None] * len(bodies)
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        future_to_index = {
            pool.submit(worker, body): index for index, body in enumerate(bodies)
        }
        for future in as_completed(future_to_index):
            responses[future_to_index[future]] = future.result(timeout=40)
    return [response for response in responses if response is not None]


def test_sequential_retry_replays_original_response(client: httpx.Client) -> None:
    body = receive_body(quantity=10)
    first = client.post("/inventory/receive", json=body)
    assert first.status_code == 201
    assert first.headers["Idempotent-Replayed"] == "false"

    replay = client.post("/inventory/receive", json=body)
    assert replay.status_code == 201
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert replay.json() == first.json()

    inventory = client.get("/inventory/BIN-1").json()
    assert inventory["total_quantity"] == 10
    assert inventory["items"][0]["version"] == 1
    assert len(client.get("/transactions/BIN-1").json()["transactions"]) == 1

    # A pick retry behaves the same way.
    pick = pick_body(quantity=3)
    first_pick = client.post("/inventory/pick", json=pick)
    assert first_pick.status_code == 201
    replay_pick = client.post("/inventory/pick", json=pick)
    assert replay_pick.status_code == 201
    assert replay_pick.headers["Idempotent-Replayed"] == "true"
    assert replay_pick.json() == first_pick.json()
    assert client.get("/inventory/BIN-1").json()["total_quantity"] == 7
    assert len(client.get("/transactions/BIN-1").json()["transactions"]) == 2


def test_same_transaction_id_with_different_payload_is_rejected(
    client: httpx.Client,
) -> None:
    tx_id = new_tx_id()
    first = client.post("/inventory/receive", json=receive_body(transaction_id=tx_id, quantity=10))
    assert first.status_code == 201

    changed_quantity = client.post(
        "/inventory/receive", json=receive_body(transaction_id=tx_id, quantity=11)
    )
    assert changed_quantity.status_code == 409
    error = changed_quantity.json()["error"]
    assert error["code"] == "IDEMPOTENCY_KEY_REUSED"
    assert error["details"]["transaction_id"] == tx_id

    # Changing any payload field (here: operator) changes the fingerprint too.
    changed_operator = client.post(
        "/inventory/receive",
        json=receive_body(transaction_id=tx_id, quantity=10, operator="mallory"),
    )
    assert changed_operator.status_code == 409
    assert changed_operator.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"

    inventory = client.get("/inventory/BIN-1").json()
    assert inventory["total_quantity"] == 10
    assert inventory["items"][0]["version"] == 1
    assert len(client.get("/transactions/BIN-1").json()["transactions"]) == 1


def test_simultaneous_duplicate_receives_apply_exactly_once(
    live_server: str, client: httpx.Client
) -> None:
    body = receive_body(quantity=10, operator="alice")
    responses = _concurrent_posts(
        live_server, "/inventory/receive", [dict(body) for _ in range(8)]
    )

    assert [r.status_code for r in responses] == [201] * 8, [
        (r.status_code, r.text) for r in responses
    ]
    replayed_flags = [r.headers["Idempotent-Replayed"] for r in responses]
    assert replayed_flags.count("false") == 1
    assert replayed_flags.count("true") == 7

    first_body = responses[0].json()
    assert all(r.json() == first_body for r in responses)
    assert first_body["balances"][0]["quantity"] == 10
    assert first_body["balances"][0]["version"] == 1

    inventory = client.get("/inventory/BIN-1").json()
    assert inventory["total_quantity"] == 10
    assert inventory["items"][0]["version"] == 1
    assert len(client.get("/transactions/BIN-1").json()["transactions"]) == 1


def test_simultaneous_duplicate_picks_apply_exactly_once(
    live_server: str, client: httpx.Client
) -> None:
    assert client.post(
        "/inventory/receive", json=receive_body(quantity=10, operator="alice")
    ).status_code == 201

    body = pick_body(quantity=3, operator="bob")
    responses = _concurrent_posts(
        live_server, "/inventory/pick", [dict(body) for _ in range(8)]
    )

    assert [r.status_code for r in responses] == [201] * 8, [
        (r.status_code, r.text) for r in responses
    ]
    replayed_flags = [r.headers["Idempotent-Replayed"] for r in responses]
    assert replayed_flags.count("false") == 1
    assert replayed_flags.count("true") == 7
    assert all(r.json() == responses[0].json() for r in responses)
    assert responses[0].json()["balances"][0]["quantity"] == 7

    inventory = client.get("/inventory/BIN-1").json()
    assert inventory["total_quantity"] == 7
    assert inventory["items"][0]["version"] == 2
    assert len(client.get("/transactions/BIN-1").json()["transactions"]) == 2


def test_failed_attempt_does_not_consume_the_idempotency_key(
    client: httpx.Client,
) -> None:
    tx_id = new_tx_id()
    rejected = client.post("/inventory/pick", json=pick_body(transaction_id=tx_id, quantity=3))
    assert rejected.status_code == 404
    assert rejected.json()["error"]["code"] == "BIN_NOT_FOUND"

    assert client.post("/inventory/receive", json=receive_body(quantity=5)).status_code == 201

    # No header was committed for the failed attempt, so the same ID can now run.
    accepted = client.post("/inventory/pick", json=pick_body(transaction_id=tx_id, quantity=3))
    assert accepted.status_code == 201, accepted.text
    assert accepted.headers["Idempotent-Replayed"] == "false"
    assert accepted.json()["balances"][0]["quantity"] == 2
    assert len(client.get("/transactions/BIN-1").json()["transactions"]) == 2
