"""Concurrency tests against the real PostgreSQL-backed server."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

import httpx

from tests.helpers import move_body, pick_body, receive_body


def _concurrent_posts(
    base_url: str, path: str, bodies: list[dict]
) -> list[httpx.Response]:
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


def test_concurrent_picks_never_oversell(
    live_server: str, client: httpx.Client
) -> None:
    assert client.post(
        "/inventory/receive", json=receive_body(bin="BIN-1", quantity=10)
    ).status_code == 201

    bodies = [
        pick_body(bin="BIN-1", quantity=1, operator=f"picker-{index}")
        for index in range(20)
    ]
    responses = _concurrent_posts(live_server, "/inventory/pick", bodies)

    statuses = [response.status_code for response in responses]
    assert statuses.count(201) == 10, [r.text for r in responses if r.status_code != 201]
    assert statuses.count(409) == 10
    for response in responses:
        if response.status_code == 409:
            assert response.json()["error"]["code"] == "INSUFFICIENT_STOCK"

    inventory = client.get("/inventory/BIN-1").json()
    assert inventory["total_quantity"] == 0
    assert inventory["items"][0]["quantity"] == 0
    assert inventory["items"][0]["version"] == 11  # one receive + ten successful picks

    history = client.get("/transactions/BIN-1", params={"limit": 100}).json()
    transactions = history["transactions"]
    assert len(transactions) == 11
    assert len({tx["transaction_id"] for tx in transactions}) == 11
    assert sum(1 for tx in transactions if tx["kind"] == "PICK") == 10


def test_concurrent_different_batches_into_empty_bin_have_one_winner(
    live_server: str, client: httpx.Client
) -> None:
    bodies = [
        receive_body(
            bin="RACE-BIN",
            sku=f"SKU-{index}",
            batch=f"LOT-{index}",
            quantity=index + 1,
            operator=f"receiver-{index}",
        )
        for index in range(8)
    ]
    responses = _concurrent_posts(live_server, "/inventory/receive", bodies)

    statuses = [response.status_code for response in responses]
    assert statuses.count(201) == 1, [r.text for r in responses if r.status_code != 201]
    assert statuses.count(409) == 7
    for response in responses:
        if response.status_code == 409:
            assert response.json()["error"]["code"] == "BIN_OCCUPIED"

    winner = next(response for response in responses if response.status_code == 201).json()
    winning_balance = winner["balances"][0]

    inventory = client.get("/inventory/RACE-BIN").json()
    assert inventory["total_quantity"] == winning_balance["quantity"]
    assert len(inventory["items"]) == 1
    assert inventory["items"][0]["sku"] == winning_balance["sku"]
    assert inventory["items"][0]["batch"] == winning_balance["batch"]
    assert len(client.get("/transactions/RACE-BIN").json()["transactions"]) == 1


def test_opposing_concurrent_moves_are_deadlock_free_and_consistent(
    live_server: str, client: httpx.Client
) -> None:
    assert client.post(
        "/inventory/receive", json=receive_body(bin="BIN-A", quantity=100)
    ).status_code == 201
    assert client.post(
        "/inventory/receive", json=receive_body(bin="BIN-B", quantity=100)
    ).status_code == 201

    pairs = 8
    bodies: list[dict] = []
    for index in range(pairs):
        bodies.append(
            move_body(
                from_bin="BIN-A",
                to_bin="BIN-B",
                quantity=1,
                operator=f"a-to-b-{index}",
            )
        )
        bodies.append(
            move_body(
                from_bin="BIN-B",
                to_bin="BIN-A",
                quantity=1,
                operator=f"b-to-a-{index}",
            )
        )
    bodies.reverse()  # vary arrival order; locking order must still be canonical

    responses = _concurrent_posts(live_server, "/inventory/move", bodies)
    assert [response.status_code for response in responses] == [201] * len(bodies), [
        response.text for response in responses if response.status_code != 201
    ]

    inventory_a = client.get("/inventory/BIN-A").json()
    inventory_b = client.get("/inventory/BIN-B").json()
    assert inventory_a["total_quantity"] == 100
    assert inventory_b["total_quantity"] == 100
    assert inventory_a["items"][0]["version"] == 1 + len(bodies)
    assert inventory_b["items"][0]["version"] == 1 + len(bodies)

    history_a = client.get("/transactions/BIN-A", params={"limit": 100}).json()
    history_b = client.get("/transactions/BIN-B", params={"limit": 100}).json()
    assert len(history_a["transactions"]) == 1 + len(bodies)
    assert len(history_b["transactions"]) == 1 + len(bodies)
    assert sum(1 for tx in history_a["transactions"] if tx["kind"] == "MOVE") == len(bodies)


def test_concurrent_receive_and_move_into_empty_bin_never_mix_batches(
    live_server: str, client: httpx.Client
) -> None:
    assert client.post(
        "/inventory/receive",
        json=receive_body(bin="SOURCE", sku="SKU-A", batch="LOT-A", quantity=10),
    ).status_code == 201

    bodies = [
        move_body(
            from_bin="SOURCE",
            to_bin="RACE-DEST",
            sku="SKU-A",
            batch="LOT-A",
            quantity=4,
            operator="mover",
        ),
        receive_body(
            bin="RACE-DEST",
            sku="SKU-B",
            batch="LOT-B",
            quantity=7,
            operator="receiver",
        ),
    ]
    # The two operations use different routes, so synchronize and fire them directly.
    barrier = threading.Barrier(2)

    def call(path: str, body: dict) -> httpx.Response:
        barrier.wait(timeout=15)
        return httpx.post(f"{live_server}{path}", json=body, timeout=30.0)

    with ThreadPoolExecutor(max_workers=2) as pool:
        move_future = pool.submit(call, "/inventory/move", bodies[0])
        receive_future = pool.submit(call, "/inventory/receive", bodies[1])
        move_response = move_future.result(timeout=40)
        receive_response = receive_future.result(timeout=40)

    assert sorted([move_response.status_code, receive_response.status_code]) == [201, 409]

    destination = client.get("/inventory/RACE-DEST").json()
    assert len(destination["items"]) == 1
    destination_batch = destination["items"][0]["batch"]
    destination_quantity = destination["items"][0]["quantity"]
    source = client.get("/inventory/SOURCE").json()

    if move_response.status_code == 201:
        assert destination_batch == "LOT-A"
        assert destination_quantity == 4
        assert source["total_quantity"] == 6
        assert receive_response.json()["error"]["code"] == "BIN_OCCUPIED"
    else:
        assert destination_batch == "LOT-B"
        assert destination_quantity == 7
        assert source["total_quantity"] == 10  # move rolled back completely
        assert source["items"][0]["version"] == 1
        assert move_response.json()["error"]["code"] == "BIN_OCCUPIED"

    destination_history = client.get("/transactions/RACE-DEST").json()["transactions"]
    assert len(destination_history) == 1
