"""Functional tests for receive, pick, move, current inventory, and history."""

from __future__ import annotations

import httpx

from tests.helpers import move_body, pick_body, receive_body, new_tx_id


def test_receive_creates_inventory_and_history(client: httpx.Client) -> None:
    tx_id = new_tx_id()
    response = client.post(
        "/inventory/receive",
        json=receive_body(
            transaction_id=tx_id,
            bin="BIN-1",
            sku="SKU-1",
            batch="LOT-1",
            quantity=10,
            operator="alice",
            device_id="scanner-7",
            occurred_at="2026-01-02T03:04:05Z",
        ),
    )
    assert response.status_code == 201, response.text
    assert response.headers["Idempotent-Replayed"] == "false"
    body = response.json()
    assert body["transaction_id"] == tx_id
    assert body["kind"] == "RECEIVE"
    assert body["status"] == "committed"
    assert body["operator"] == "alice"
    assert body["device_id"] == "scanner-7"
    assert body["occurred_at"].startswith("2026-01-02T03:04:05")
    assert body["recorded_at"]
    assert len(body["balances"]) == 1
    balance = body["balances"][0]
    assert balance["warehouse"] == "MAIN"
    assert balance["bin"] == "BIN-1"
    assert balance["sku"] == "SKU-1"
    assert balance["batch"] == "LOT-1"
    assert balance["quantity"] == 10
    assert balance["version"] == 1

    inventory = client.get("/inventory/BIN-1")
    assert inventory.status_code == 200
    data = inventory.json()
    assert data["warehouse"] == "MAIN"
    assert data["bin"] == "BIN-1"
    assert data["total_quantity"] == 10
    assert data["items"] == [
        {
            "sku": "SKU-1",
            "batch": "LOT-1",
            "quantity": 10,
            "version": 1,
            "updated_at": balance["updated_at"],
        }
    ]

    history = client.get("/transactions/BIN-1")
    assert history.status_code == 200
    data = history.json()
    assert data["bin"] == "BIN-1"
    assert data["next_cursor"] is None
    assert len(data["transactions"]) == 1
    tx = data["transactions"][0]
    assert tx["seq"] == 1
    assert tx["transaction_id"] == tx_id
    assert tx["kind"] == "RECEIVE"
    assert tx["operator"] == "alice"
    assert tx["device_id"] == "scanner-7"
    assert tx["recorded_at"]
    assert tx["lines"] == [
        {
            "line_no": 1,
            "sku": "SKU-1",
            "batch": "LOT-1",
            "quantity": 10,
            "from_bin": None,
            "to_bin": "BIN-1",
        }
    ]


def test_pick_decrements_and_insufficient_pick_is_atomic(client: httpx.Client) -> None:
    assert client.post("/inventory/receive", json=receive_body(quantity=10)).status_code == 201

    first_pick = client.post("/inventory/pick", json=pick_body(quantity=4, operator="bob"))
    assert first_pick.status_code == 201, first_pick.text
    pick_json = first_pick.json()
    assert pick_json["kind"] == "PICK"
    assert pick_json["operator"] == "bob"
    assert pick_json["balances"][0]["quantity"] == 6
    assert pick_json["balances"][0]["version"] == 2

    # Too large: rejected with a meaningful conflict and no state change.
    failed = client.post("/inventory/pick", json=pick_body(quantity=7))
    assert failed.status_code == 409
    error = failed.json()["error"]
    assert error["code"] == "INSUFFICIENT_STOCK"
    assert error["details"]["requested"] == 7
    assert error["details"]["available"] == 6

    inventory = client.get("/inventory/BIN-1").json()
    assert inventory["items"][0]["quantity"] == 6
    assert inventory["items"][0]["version"] == 2
    history = client.get("/transactions/BIN-1").json()["transactions"]
    assert len(history) == 2  # receive + successful pick only; failed attempt is not ledgered

    exact = client.post("/inventory/pick", json=pick_body(quantity=6))
    assert exact.status_code == 201, exact.text
    assert exact.json()["balances"][0]["quantity"] == 0
    assert exact.json()["balances"][0]["version"] == 3

    # Depleted balance remains visible at zero; another pick cannot go negative.
    inventory = client.get("/inventory/BIN-1").json()
    assert inventory["total_quantity"] == 0
    assert inventory["items"][0]["quantity"] == 0
    assert client.post("/inventory/pick", json=pick_body(quantity=1)).status_code == 409


def test_missing_references_return_404(client: httpx.Client) -> None:
    assert client.get("/inventory/UNKNOWN").status_code == 404
    unknown_inventory = client.get("/inventory/UNKNOWN").json()["error"]
    assert unknown_inventory["code"] == "BIN_NOT_FOUND"

    unknown_history = client.get("/transactions/UNKNOWN")
    assert unknown_history.status_code == 404
    assert unknown_history.json()["error"]["code"] == "BIN_NOT_FOUND"

    unknown_pick = client.post("/inventory/pick", json=pick_body())
    assert unknown_pick.status_code == 404
    assert unknown_pick.json()["error"]["code"] == "BIN_NOT_FOUND"

    assert client.post("/inventory/receive", json=receive_body()).status_code == 201

    missing_sku = client.post("/inventory/pick", json=pick_body(sku="SKU-NOPE"))
    assert missing_sku.status_code == 404
    assert missing_sku.json()["error"]["code"] == "SKU_NOT_FOUND"

    missing_batch = client.post("/inventory/pick", json=pick_body(batch="LOT-NOPE"))
    assert missing_batch.status_code == 404
    assert missing_batch.json()["error"]["code"] == "BATCH_NOT_FOUND"


def test_bin_rejects_different_product_or_batch_until_empty(client: httpx.Client) -> None:
    assert client.post(
        "/inventory/receive",
        json=receive_body(bin="BIN-1", sku="SKU-1", batch="LOT-1", quantity=5),
    ).status_code == 201

    different_product = client.post(
        "/inventory/receive",
        json=receive_body(bin="BIN-1", sku="SKU-2", batch="LOT-2", quantity=3),
    )
    assert different_product.status_code == 409
    error = different_product.json()["error"]
    assert error["code"] == "BIN_OCCUPIED"
    assert error["details"]["current"] == {"sku": "SKU-1", "batch": "LOT-1"}
    assert error["details"]["requested"] == {"sku": "SKU-2", "batch": "LOT-2"}

    different_batch = client.post(
        "/inventory/receive",
        json=receive_body(bin="BIN-1", sku="SKU-1", batch="LOT-2", quantity=3),
    )
    assert different_batch.status_code == 409
    assert different_batch.json()["error"]["code"] == "BIN_OCCUPIED"

    # Same product and batch is allowed and accumulates.
    same_batch = client.post(
        "/inventory/receive",
        json=receive_body(bin="BIN-1", sku="SKU-1", batch="LOT-1", quantity=2),
    )
    assert same_batch.status_code == 201
    assert same_batch.json()["balances"][0]["quantity"] == 7
    assert same_batch.json()["balances"][0]["version"] == 2

    inventory = client.get("/inventory/BIN-1").json()
    assert inventory["total_quantity"] == 7
    assert len([item for item in inventory["items"] if item["quantity"] > 0]) == 1
    assert len(client.get("/transactions/BIN-1").json()["transactions"]) == 2

    # Emptying the bin releases it for a different batch.
    assert client.post(
        "/inventory/pick", json=pick_body(bin="BIN-1", sku="SKU-1", batch="LOT-1", quantity=7)
    ).status_code == 201
    new_batch = client.post(
        "/inventory/receive",
        json=receive_body(bin="BIN-1", sku="SKU-1", batch="LOT-2", quantity=4),
    )
    assert new_batch.status_code == 201, new_batch.text
    assert new_batch.json()["balances"][0]["quantity"] == 4
    assert new_batch.json()["balances"][0]["version"] == 1

    inventory = client.get("/inventory/BIN-1").json()
    assert inventory["total_quantity"] == 4
    items = {item["batch"]: item for item in inventory["items"]}
    assert items["LOT-1"]["quantity"] == 0
    assert items["LOT-1"]["version"] == 3
    assert items["LOT-2"]["quantity"] == 4


def test_move_is_atomic_and_visible_in_both_histories(client: httpx.Client) -> None:
    assert client.post(
        "/inventory/receive", json=receive_body(bin="BIN-1", quantity=10)
    ).status_code == 201

    move_id = new_tx_id()
    response = client.post(
        "/inventory/move",
        json=move_body(
            transaction_id=move_id,
            from_bin="BIN-1",
            to_bin="BIN-2",
            quantity=4,
            operator="carol",
        ),
    )
    assert response.status_code == 201, response.text
    assert response.headers["Idempotent-Replayed"] == "false"
    body = response.json()
    assert body["kind"] == "MOVE"
    assert body["operator"] == "carol"
    assert [(b["bin"], b["quantity"], b["version"]) for b in body["balances"]] == [
        ("BIN-1", 6, 2),
        ("BIN-2", 4, 1),
    ]

    assert client.get("/inventory/BIN-1").json()["total_quantity"] == 6
    assert client.get("/inventory/BIN-2").json()["total_quantity"] == 4

    source_history = client.get("/transactions/BIN-1").json()["transactions"]
    assert [tx["kind"] for tx in source_history] == ["MOVE", "RECEIVE"]
    assert source_history[0]["transaction_id"] == move_id
    assert source_history[0]["lines"] == [
        {
            "line_no": 1,
            "sku": "SKU-1",
            "batch": "LOT-1",
            "quantity": 4,
            "from_bin": "BIN-1",
            "to_bin": "BIN-2",
        }
    ]

    destination_history = client.get("/transactions/BIN-2").json()["transactions"]
    assert [tx["kind"] for tx in destination_history] == ["MOVE"]
    assert destination_history[0]["lines"][0]["from_bin"] == "BIN-1"
    assert destination_history[0]["lines"][0]["to_bin"] == "BIN-2"


def test_move_into_occupied_bin_is_rejected_without_partial_effect(client: httpx.Client) -> None:
    assert client.post(
        "/inventory/receive", json=receive_body(bin="BIN-1", sku="SKU-A", batch="LOT-A", quantity=10)
    ).status_code == 201
    assert client.post(
        "/inventory/receive", json=receive_body(bin="BIN-2", sku="SKU-B", batch="LOT-B", quantity=5)
    ).status_code == 201

    blocked = client.post(
        "/inventory/move",
        json=move_body(from_bin="BIN-1", to_bin="BIN-2", sku="SKU-A", batch="LOT-A", quantity=3),
    )
    assert blocked.status_code == 409
    error = blocked.json()["error"]
    assert error["code"] == "BIN_OCCUPIED"
    assert error["details"]["current"] == {"sku": "SKU-B", "batch": "LOT-B"}

    source = client.get("/inventory/BIN-1").json()
    destination = client.get("/inventory/BIN-2").json()
    assert source["total_quantity"] == 10
    assert source["items"][0]["version"] == 1
    assert destination["total_quantity"] == 5
    assert len(client.get("/transactions/BIN-1").json()["transactions"]) == 1
    assert len(client.get("/transactions/BIN-2").json()["transactions"]) == 1

    # Emptying BIN-2 allows the same-batch move into it.
    assert client.post(
        "/inventory/pick", json=pick_body(bin="BIN-2", sku="SKU-B", batch="LOT-B", quantity=5)
    ).status_code == 201
    moved = client.post(
        "/inventory/move",
        json=move_body(from_bin="BIN-1", to_bin="BIN-2", sku="SKU-A", batch="LOT-A", quantity=6),
    )
    assert moved.status_code == 201, moved.text
    assert moved.json()["balances"][0]["quantity"] == 4
    assert moved.json()["balances"][1]["quantity"] == 6
    assert client.get("/inventory/BIN-2").json()["total_quantity"] == 6


def test_insufficient_move_rolls_back_source_destination_and_new_bin(client: httpx.Client) -> None:
    assert client.post(
        "/inventory/receive", json=receive_body(bin="BIN-1", quantity=10)
    ).status_code == 201

    # Destination does not exist yet; it must not survive a failed move.
    failed = client.post(
        "/inventory/move",
        json=move_body(from_bin="BIN-1", to_bin="BIN-NEW", quantity=11),
    )
    assert failed.status_code == 409
    assert failed.json()["error"]["code"] == "INSUFFICIENT_STOCK"
    assert client.get("/inventory/BIN-1").json()["total_quantity"] == 10
    assert client.get("/inventory/BIN-1").json()["items"][0]["version"] == 1
    assert client.get("/inventory/BIN-NEW").status_code == 404
    assert len(client.get("/transactions/BIN-1").json()["transactions"]) == 1


def test_move_validation_same_bin_and_warehouse_rules(client: httpx.Client) -> None:
    same_bin = client.post(
        "/inventory/move", json=move_body(from_bin="BIN-1", to_bin="BIN-1", quantity=1)
    )
    assert same_bin.status_code == 422
    assert same_bin.json()["error"]["code"] == "VALIDATION_ERROR"

    assert client.post(
        "/inventory/receive",
        json=receive_body(warehouse="EAST", bin="EAST-1", quantity=5),
    ).status_code == 201
    assert client.post(
        "/inventory/receive",
        json=receive_body(warehouse="WEST", bin="WEST-1", quantity=5),
    ).status_code == 201

    cross_warehouse = client.post(
        "/inventory/move", json=move_body(from_bin="EAST-1", to_bin="WEST-1", quantity=2)
    )
    assert cross_warehouse.status_code == 422
    assert cross_warehouse.json()["error"]["code"] == "CROSS_WAREHOUSE_MOVE_NOT_SUPPORTED"
    assert client.get("/inventory/EAST-1").json()["total_quantity"] == 5
    assert client.get("/inventory/WEST-1").json()["total_quantity"] == 5

    wrong_warehouse = client.post(
        "/inventory/receive",
        json=receive_body(warehouse="WEST", bin="EAST-1", quantity=1),
    )
    assert wrong_warehouse.status_code == 409
    assert wrong_warehouse.json()["error"]["code"] == "BIN_WAREHOUSE_MISMATCH"
    assert client.get("/inventory/EAST-1").json()["total_quantity"] == 5


def test_same_batch_code_under_different_skus_is_separate_stock(client: httpx.Client) -> None:
    assert client.post(
        "/inventory/receive", json=receive_body(bin="BIN-A", sku="SKU-A", batch="LOT-X", quantity=5)
    ).status_code == 201
    assert client.post(
        "/inventory/receive", json=receive_body(bin="BIN-B", sku="SKU-B", batch="LOT-X", quantity=7)
    ).status_code == 201

    wrong_sku = client.post(
        "/inventory/pick", json=pick_body(bin="BIN-B", sku="SKU-A", batch="LOT-X", quantity=1)
    )
    assert wrong_sku.status_code == 409
    assert wrong_sku.json()["error"]["code"] == "INSUFFICIENT_STOCK"

    correct = client.post(
        "/inventory/pick", json=pick_body(bin="BIN-B", sku="SKU-B", batch="LOT-X", quantity=2)
    )
    assert correct.status_code == 201
    assert correct.json()["balances"][0]["quantity"] == 5
    assert client.get("/inventory/BIN-A").json()["total_quantity"] == 5


def test_transaction_history_keyset_pagination(client: httpx.Client) -> None:
    for _ in range(5):
        assert client.post(
            "/inventory/receive", json=receive_body(bin="BIN-1", quantity=1)
        ).status_code == 201
    assert client.post(
        "/inventory/receive", json=receive_body(bin="BIN-2", quantity=1)
    ).status_code == 201

    seen: list[int] = []
    cursor: int | None = None
    pages = 0
    while True:
        params: dict[str, int] = {"limit": 2}
        if cursor is not None:
            params["before_seq"] = cursor
        response = client.get("/transactions/BIN-1", params=params)
        assert response.status_code == 200
        payload = response.json()
        pages += 1
        seen.extend(tx["seq"] for tx in payload["transactions"])
        cursor = payload["next_cursor"]
        if cursor is None:
            break
        assert pages < 10

    assert seen == [5, 4, 3, 2, 1]
    assert pages == 3

    only_bin2 = client.get("/transactions/BIN-2").json()["transactions"]
    assert [tx["seq"] for tx in only_bin2] == [6]
