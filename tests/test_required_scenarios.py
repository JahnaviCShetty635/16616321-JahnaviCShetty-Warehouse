"""End-to-end tests for the eleven required acceptance scenarios.

Every test runs against the real FastAPI application, a live Uvicorn server, and
a real PostgreSQL database. The autouse fixture in ``conftest.py`` truncates all
application tables before each test, so tests are isolated and order-independent.
"""

from __future__ import annotations

import httpx
from sqlalchemy import text

from app.db import engine
from tests.helpers import (
    move_body,
    new_tx_id,
    pick_body,
    post_concurrently,
    receive_body,
)
from tests.test_sse import SSEStream


def _inventory(client: httpx.Client, bin_code: str) -> dict:
    response = client.get(f"/inventory/{bin_code}")
    assert response.status_code == 200, response.text
    return response.json()


def _history(client: httpx.Client, bin_code: str, **params: int) -> dict:
    response = client.get(f"/transactions/{bin_code}", params=params)
    assert response.status_code == 200, response.text
    return response.json()


# 1. Receive stock
def test_scenario_01_receive_100_units_into_empty_bin(client: httpx.Client) -> None:
    tx_id = new_tx_id()
    response = client.post(
        "/inventory/receive",
        json=receive_body(
            transaction_id=tx_id,
            bin="SC1-BIN",
            sku="SC1-SKU",
            batch="SC1-LOT",
            quantity=100,
            operator="receiver-1",
        ),
    )
    assert response.status_code == 201, response.text
    assert response.headers["Idempotent-Replayed"] == "false"
    body = response.json()
    assert body["transaction_id"] == tx_id
    assert body["kind"] == "RECEIVE"
    assert body["status"] == "committed"
    assert body["operator"] == "receiver-1"
    assert body["recorded_at"].endswith("Z")
    assert len(body["balances"]) == 1
    balance = body["balances"][0]
    assert balance["warehouse"] == "MAIN"
    assert balance["bin"] == "SC1-BIN"
    assert balance["sku"] == "SC1-SKU"
    assert balance["batch"] == "SC1-LOT"
    assert balance["quantity"] == 100
    assert balance["version"] == 1

    inventory = _inventory(client, "SC1-BIN")
    assert inventory == {
        "warehouse": "MAIN",
        "bin": "SC1-BIN",
        "items": [
            {
                "sku": "SC1-SKU",
                "batch": "SC1-LOT",
                "quantity": 100,
                "version": 1,
                "updated_at": balance["updated_at"],
            }
        ],
        "total_quantity": 100,
    }


# 2. Pick stock
def test_scenario_02_pick_20_leaves_80(client: httpx.Client) -> None:
    received = client.post(
        "/inventory/receive",
        json=receive_body(
            bin="SC2-BIN", sku="SC2-SKU", batch="SC2-LOT", quantity=100, operator="alice"
        ),
    )
    assert received.status_code == 201, received.text

    pick_id = new_tx_id()
    picked = client.post(
        "/inventory/pick",
        json=pick_body(
            transaction_id=pick_id,
            bin="SC2-BIN",
            sku="SC2-SKU",
            batch="SC2-LOT",
            quantity=20,
            operator="bob",
        ),
    )
    assert picked.status_code == 201, picked.text
    assert picked.headers["Idempotent-Replayed"] == "false"
    body = picked.json()
    assert body["transaction_id"] == pick_id
    assert body["kind"] == "PICK"
    assert body["operator"] == "bob"
    assert body["balances"] == [
        {
            "warehouse": "MAIN",
            "bin": "SC2-BIN",
            "sku": "SC2-SKU",
            "batch": "SC2-LOT",
            "quantity": 80,
            "version": 2,
            "updated_at": body["balances"][0]["updated_at"],
        }
    ]

    inventory = _inventory(client, "SC2-BIN")
    assert inventory["total_quantity"] == 80
    assert len(inventory["items"]) == 1
    assert inventory["items"][0]["sku"] == "SC2-SKU"
    assert inventory["items"][0]["batch"] == "SC2-LOT"
    assert inventory["items"][0]["quantity"] == 80
    assert inventory["items"][0]["version"] == 2


# 3. Move stock
def test_scenario_03_move_20_updates_source_and_destination(client: httpx.Client) -> None:
    assert client.post(
        "/inventory/receive",
        json=receive_body(
            bin="SC3-A", sku="SC3-SKU", batch="SC3-LOT", quantity=100, operator="alice"
        ),
    ).status_code == 201

    move_id = new_tx_id()
    moved = client.post(
        "/inventory/move",
        json=move_body(
            transaction_id=move_id,
            from_bin="SC3-A",
            to_bin="SC3-B",
            sku="SC3-SKU",
            batch="SC3-LOT",
            quantity=20,
            operator="carol",
        ),
    )
    assert moved.status_code == 201, moved.text
    body = moved.json()
    assert body["transaction_id"] == move_id
    assert body["kind"] == "MOVE"
    assert body["operator"] == "carol"
    assert [(b["bin"], b["quantity"], b["version"]) for b in body["balances"]] == [
        ("SC3-A", 80, 2),
        ("SC3-B", 20, 1),
    ]

    source = _inventory(client, "SC3-A")
    destination = _inventory(client, "SC3-B")
    assert source["total_quantity"] == 80
    assert source["items"][0]["version"] == 2
    assert destination["total_quantity"] == 20
    assert destination["items"][0]["sku"] == "SC3-SKU"
    assert destination["items"][0]["batch"] == "SC3-LOT"
    assert destination["items"][0]["version"] == 1


# 4. Insufficient stock
def test_scenario_04_pick_above_available_is_rejected_without_change(
    client: httpx.Client,
) -> None:
    assert client.post(
        "/inventory/receive",
        json=receive_body(
            bin="SC4-BIN", sku="SC4-SKU", batch="SC4-LOT", quantity=100, operator="alice"
        ),
    ).status_code == 201

    rejected_id = new_tx_id()
    rejected = client.post(
        "/inventory/pick",
        json=pick_body(
            transaction_id=rejected_id,
            bin="SC4-BIN",
            sku="SC4-SKU",
            batch="SC4-LOT",
            quantity=101,
            operator="bob",
        ),
    )
    assert rejected.status_code == 409, rejected.text
    error = rejected.json()["error"]
    assert error["code"] == "INSUFFICIENT_STOCK"
    assert error["details"] == {
        "bin": "SC4-BIN",
        "sku": "SC4-SKU",
        "batch": "SC4-LOT",
        "requested": 101,
        "available": 100,
    }
    assert "requested 101" in error["message"]
    assert "available 100" in error["message"]

    inventory = _inventory(client, "SC4-BIN")
    assert inventory["total_quantity"] == 100
    assert inventory["items"][0]["version"] == 1
    history = _history(client, "SC4-BIN")
    assert len(history["transactions"]) == 1
    assert history["transactions"][0]["kind"] == "RECEIVE"
    assert rejected_id not in {
        tx["transaction_id"] for tx in history["transactions"]
    }


# 5. Batch validation
def test_scenario_05_different_product_or_batch_into_occupied_bin_is_rejected(
    client: httpx.Client,
) -> None:
    assert client.post(
        "/inventory/receive",
        json=receive_body(
            bin="SC5-BIN", sku="SC5-SKU-A", batch="SC5-LOT-A", quantity=100
        ),
    ).status_code == 201

    different_product = client.post(
        "/inventory/receive",
        json=receive_body(
            bin="SC5-BIN", sku="SC5-SKU-B", batch="SC5-LOT-B", quantity=5
        ),
    )
    assert different_product.status_code == 409, different_product.text
    error = different_product.json()["error"]
    assert error["code"] == "BIN_OCCUPIED"
    assert error["details"]["current"] == {"sku": "SC5-SKU-A", "batch": "SC5-LOT-A"}
    assert error["details"]["requested"] == {"sku": "SC5-SKU-B", "batch": "SC5-LOT-B"}
    assert "already contains" in error["message"]

    different_batch = client.post(
        "/inventory/receive",
        json=receive_body(
            bin="SC5-BIN", sku="SC5-SKU-A", batch="SC5-LOT-B", quantity=5
        ),
    )
    assert different_batch.status_code == 409
    assert different_batch.json()["error"]["code"] == "BIN_OCCUPIED"
    assert different_batch.json()["error"]["details"]["current"] == {
        "sku": "SC5-SKU-A",
        "batch": "SC5-LOT-A",
    }

    inventory = _inventory(client, "SC5-BIN")
    assert inventory["total_quantity"] == 100
    assert len(inventory["items"]) == 1
    assert inventory["items"][0]["quantity"] == 100
    assert inventory["items"][0]["version"] == 1
    assert len(_history(client, "SC5-BIN")["transactions"]) == 1


# 6. Sequential duplicate requests
def test_scenario_06_sequential_duplicate_transaction_applies_once(
    client: httpx.Client,
) -> None:
    body = receive_body(
        transaction_id=new_tx_id(),
        bin="SC6-BIN",
        sku="SC6-SKU",
        batch="SC6-LOT",
        quantity=100,
        operator="alice",
    )
    first = client.post("/inventory/receive", json=body)
    second = client.post("/inventory/receive", json=body)

    assert first.status_code == 201, first.text
    assert second.status_code == 201, second.text
    assert first.headers["Idempotent-Replayed"] == "false"
    assert second.headers["Idempotent-Replayed"] == "true"
    assert second.json() == first.json()

    inventory = _inventory(client, "SC6-BIN")
    assert inventory["total_quantity"] == 100
    assert inventory["items"][0]["quantity"] == 100
    assert inventory["items"][0]["version"] == 1
    history = _history(client, "SC6-BIN")
    assert len(history["transactions"]) == 1
    assert history["transactions"][0]["transaction_id"] == body["transaction_id"]


# 7. Concurrent duplicate requests
def test_scenario_07_two_simultaneous_duplicate_requests_apply_once(
    live_server: str, client: httpx.Client
) -> None:
    body = receive_body(
        transaction_id=new_tx_id(),
        bin="SC7-BIN",
        sku="SC7-SKU",
        batch="SC7-LOT",
        quantity=100,
        operator="alice",
    )
    responses = post_concurrently(
        live_server, "/inventory/receive", [dict(body), dict(body)]
    )
    assert len(responses) == 2
    assert [r.status_code for r in responses] == [201, 201], [
        (r.status_code, r.text) for r in responses
    ]
    replay_flags = sorted(r.headers["Idempotent-Replayed"] for r in responses)
    assert replay_flags == ["false", "true"]
    assert responses[0].json() == responses[1].json()

    inventory = _inventory(client, "SC7-BIN")
    assert inventory["total_quantity"] == 100
    assert inventory["items"][0]["quantity"] == 100
    assert inventory["items"][0]["version"] == 1
    history = _history(client, "SC7-BIN")
    assert len(history["transactions"]) == 1
    assert history["transactions"][0]["transaction_id"] == body["transaction_id"]


# 8. Simultaneous picks
def test_scenario_08_simultaneous_picks_of_8_and_5_have_exactly_one_winner(
    live_server: str, client: httpx.Client
) -> None:
    assert client.post(
        "/inventory/receive",
        json=receive_body(
            bin="SC8-BIN", sku="SC8-SKU", batch="SC8-LOT", quantity=10, operator="alice"
        ),
    ).status_code == 201

    pick_8 = pick_body(
        transaction_id=new_tx_id(),
        bin="SC8-BIN",
        sku="SC8-SKU",
        batch="SC8-LOT",
        quantity=8,
        operator="picker-8",
    )
    pick_5 = pick_body(
        transaction_id=new_tx_id(),
        bin="SC8-BIN",
        sku="SC8-SKU",
        batch="SC8-LOT",
        quantity=5,
        operator="picker-5",
    )
    responses = post_concurrently(
        live_server, "/inventory/pick", [pick_8, pick_5]
    )

    winners = [r for r in responses if r.status_code == 201]
    losers = [r for r in responses if r.status_code == 409]
    assert len(winners) == 1, [
        (r.status_code, r.text) for r in responses
    ]
    assert len(losers) == 1
    assert sorted(r.status_code for r in responses) == [201, 409]

    winner_body = winners[0].json()
    losing_error = losers[0].json()["error"]
    assert losing_error["code"] == "INSUFFICIENT_STOCK"

    if winner_body["transaction_id"] == pick_8["transaction_id"]:
        expected_remaining = 2
        winner_quantity = 8
        loser_requested = 5
        losing_operator = "picker-5"
    else:
        expected_remaining = 5
        winner_quantity = 5
        loser_requested = 8
        losing_operator = "picker-8"
    assert winner_body["balances"][0]["quantity"] == expected_remaining
    assert winner_body["balances"][0]["version"] == 2
    assert losing_error["details"]["requested"] == loser_requested
    assert losing_error["details"]["available"] == expected_remaining
    assert losers[0].json()["error"]["details"]["bin"] == "SC8-BIN"

    inventory = _inventory(client, "SC8-BIN")
    assert inventory["total_quantity"] == expected_remaining
    assert inventory["items"][0]["quantity"] == expected_remaining
    assert inventory["items"][0]["quantity"] >= 0
    assert inventory["items"][0]["version"] == 2

    history = _history(client, "SC8-BIN", limit=100)
    assert len(history["transactions"]) == 2  # one receive + exactly one pick
    picks = [tx for tx in history["transactions"] if tx["kind"] == "PICK"]
    assert len(picks) == 1
    assert picks[0]["transaction_id"] == winner_body["transaction_id"]
    assert picks[0]["operator"] == winners[0].json()["operator"]
    assert picks[0]["lines"][0]["quantity"] == winner_quantity
    assert losing_operator not in {tx["operator"] for tx in history["transactions"]}


# 9. Failed MOVE operation
def test_scenario_09_failed_moves_never_partially_update_either_bin(
    client: httpx.Client,
) -> None:
    assert client.post(
        "/inventory/receive",
        json=receive_body(
            bin="SC9-SRC", sku="SC9-SKU-1", batch="SC9-LOT-1", quantity=10
        ),
    ).status_code == 201
    assert client.post(
        "/inventory/receive",
        json=receive_body(
            bin="SC9-OCC", sku="SC9-SKU-2", batch="SC9-LOT-2", quantity=5
        ),
    ).status_code == 201
    assert client.post(
        "/inventory/receive",
        json=receive_body(
            warehouse="WEST",
            bin="SC9-WEST-BIN",
            sku="SC9-SKU-1",
            batch="SC9-LOT-1",
            quantity=3,
        ),
    ).status_code == 201

    # (a) Insufficient source stock, destination does not exist yet.
    insufficient_id = new_tx_id()
    insufficient = client.post(
        "/inventory/move",
        json=move_body(
            transaction_id=insufficient_id,
            from_bin="SC9-SRC",
            to_bin="SC9-NEW-DEST",
            sku="SC9-SKU-1",
            batch="SC9-LOT-1",
            quantity=11,
        ),
    )
    assert insufficient.status_code == 409
    assert insufficient.json()["error"]["code"] == "INSUFFICIENT_STOCK"
    assert insufficient.json()["error"]["details"]["available"] == 10
    assert _inventory(client, "SC9-SRC")["total_quantity"] == 10
    assert _inventory(client, "SC9-SRC")["items"][0]["version"] == 1
    assert client.get("/inventory/SC9-NEW-DEST").status_code == 404

    # (b) Destination exists but is occupied by a different product/batch.
    occupied_id = new_tx_id()
    occupied = client.post(
        "/inventory/move",
        json=move_body(
            transaction_id=occupied_id,
            from_bin="SC9-SRC",
            to_bin="SC9-OCC",
            sku="SC9-SKU-1",
            batch="SC9-LOT-1",
            quantity=3,
        ),
    )
    assert occupied.status_code == 409
    assert occupied.json()["error"]["code"] == "BIN_OCCUPIED"
    source = _inventory(client, "SC9-SRC")
    destination = _inventory(client, "SC9-OCC")
    assert source["total_quantity"] == 10
    assert source["items"][0]["version"] == 1
    assert destination["total_quantity"] == 5
    assert destination["items"][0]["version"] == 1

    # (c) Destination exists in another warehouse.
    cross_id = new_tx_id()
    cross = client.post(
        "/inventory/move",
        json=move_body(
            transaction_id=cross_id,
            from_bin="SC9-SRC",
            to_bin="SC9-WEST-BIN",
            sku="SC9-SKU-1",
            batch="SC9-LOT-1",
            quantity=2,
        ),
    )
    assert cross.status_code == 422
    assert cross.json()["error"]["code"] == "CROSS_WAREHOUSE_MOVE_NOT_SUPPORTED"
    assert _inventory(client, "SC9-SRC")["total_quantity"] == 10
    assert _inventory(client, "SC9-WEST-BIN")["total_quantity"] == 3

    # Source was never debited; no destination was credited; no failed move is ledgered.
    assert _inventory(client, "SC9-SRC")["items"][0]["version"] == 1
    assert len(_history(client, "SC9-SRC")["transactions"]) == 1
    assert len(_history(client, "SC9-OCC")["transactions"]) == 1
    assert len(_history(client, "SC9-WEST-BIN")["transactions"]) == 1
    recorded_ids = {
        tx["transaction_id"] for tx in _history(client, "SC9-SRC")["transactions"]
    }
    for rejected_id in (insufficient_id, occupied_id, cross_id):
        assert rejected_id not in recorded_ids


# 10. Transaction history
def test_scenario_10_history_records_commits_and_excludes_rejected_attempts(
    client: httpx.Client,
) -> None:
    receive_1 = receive_body(
        transaction_id=new_tx_id(),
        bin="SC10-B1",
        sku="SC10-SKU-1",
        batch="SC10-LOT-1",
        quantity=100,
        operator="alice",
    )
    assert client.post("/inventory/receive", json=receive_1).status_code == 201

    pick_1 = pick_body(
        transaction_id=new_tx_id(),
        bin="SC10-B1",
        sku="SC10-SKU-1",
        batch="SC10-LOT-1",
        quantity=20,
        operator="bob",
    )
    assert client.post("/inventory/pick", json=pick_1).status_code == 201

    rejected_pick_id = new_tx_id()
    rejected_pick = client.post(
        "/inventory/pick",
        json=pick_body(
            transaction_id=rejected_pick_id,
            bin="SC10-B1",
            sku="SC10-SKU-1",
            batch="SC10-LOT-1",
            quantity=200,
            operator="mallory",
        ),
    )
    assert rejected_pick.status_code == 409

    rejected_receive_id = new_tx_id()
    rejected_receive = client.post(
        "/inventory/receive",
        json=receive_body(
            transaction_id=rejected_receive_id,
            bin="SC10-B1",
            sku="SC10-SKU-2",
            batch="SC10-LOT-2",
            quantity=1,
            operator="mallory",
        ),
    )
    assert rejected_receive.status_code == 409

    move_1 = move_body(
        transaction_id=new_tx_id(),
        from_bin="SC10-B1",
        to_bin="SC10-B2",
        sku="SC10-SKU-1",
        batch="SC10-LOT-1",
        quantity=10,
        operator="carol",
    )
    assert client.post("/inventory/move", json=move_1).status_code == 201

    rejected_move_id = new_tx_id()
    rejected_move = client.post(
        "/inventory/move",
        json=move_body(
            transaction_id=rejected_move_id,
            from_bin="SC10-B1",
            to_bin="SC10-B2",
            sku="SC10-SKU-1",
            batch="SC10-LOT-1",
            quantity=100,
            operator="mallory",
        ),
    )
    assert rejected_move.status_code == 409

    # A successful retry/replay must not create another history entry.
    replay = client.post("/inventory/receive", json=receive_1)
    assert replay.status_code == 201
    assert replay.headers["Idempotent-Replayed"] == "true"

    history_b1 = _history(client, "SC10-B1", limit=100)
    assert history_b1["next_cursor"] is None
    assert [tx["transaction_id"] for tx in history_b1["transactions"]] == [
        move_1["transaction_id"],
        pick_1["transaction_id"],
        receive_1["transaction_id"],
    ]
    assert [tx["kind"] for tx in history_b1["transactions"]] == ["MOVE", "PICK", "RECEIVE"]
    assert [tx["operator"] for tx in history_b1["transactions"]] == ["carol", "bob", "alice"]

    by_kind = {tx["kind"]: tx for tx in history_b1["transactions"]}
    assert by_kind["RECEIVE"]["lines"] == [
        {
            "line_no": 1,
            "sku": "SC10-SKU-1",
            "batch": "SC10-LOT-1",
            "quantity": 100,
            "from_bin": None,
            "to_bin": "SC10-B1",
        }
    ]
    assert by_kind["PICK"]["lines"] == [
        {
            "line_no": 1,
            "sku": "SC10-SKU-1",
            "batch": "SC10-LOT-1",
            "quantity": 20,
            "from_bin": "SC10-B1",
            "to_bin": None,
        }
    ]
    assert by_kind["MOVE"]["lines"] == [
        {
            "line_no": 1,
            "sku": "SC10-SKU-1",
            "batch": "SC10-LOT-1",
            "quantity": 10,
            "from_bin": "SC10-B1",
            "to_bin": "SC10-B2",
        }
    ]

    recorded_ids = {tx["transaction_id"] for tx in history_b1["transactions"]}
    for rejected_id in (rejected_pick_id, rejected_receive_id, rejected_move_id):
        assert rejected_id not in recorded_ids
    assert (
        len(
            [
                tx
                for tx in history_b1["transactions"]
                if tx["transaction_id"] == receive_1["transaction_id"]
            ]
        )
        == 1
    )

    history_b2 = _history(client, "SC10-B2", limit=100)
    assert [tx["transaction_id"] for tx in history_b2["transactions"]] == [move_1["transaction_id"]]
    assert history_b2["transactions"][0]["lines"] == by_kind["MOVE"]["lines"]

    # Rejected attempts leave no transaction/ledger/event rows at all, per DESIGN.md:
    # only committed transactions persist; failed attempts leave no header.
    with engine.connect() as conn:
        tx_count = conn.execute(text("SELECT COUNT(*) FROM transactions")).scalar_one()
        movement_count = conn.execute(
            text("SELECT COUNT(*) FROM inventory_movements")
        ).scalar_one()
        event_count = conn.execute(
            text("SELECT COUNT(*) FROM inventory_events")
        ).scalar_one()
    assert tx_count == 3
    assert movement_count == 4  # receive + pick + two legs for the move
    assert event_count == 3

    first_inventory = _inventory(client, "SC10-B1")
    second_inventory = _inventory(client, "SC10-B2")
    assert first_inventory["total_quantity"] == 70
    assert second_inventory["total_quantity"] == 10


# 11. SSE notifications
def test_scenario_11_sse_publishes_only_for_successful_commits(
    live_server: str, client: httpx.Client
) -> None:
    pre_stream_body = receive_body(
        transaction_id=new_tx_id(),
        bin="SC11-BIN",
        sku="SC11-SKU-1",
        batch="SC11-LOT-1",
        quantity=10,
        operator="alice",
    )
    assert client.post("/inventory/receive", json=pre_stream_body).status_code == 201

    stream = SSEStream(live_server).start()
    try:
        snapshot = stream.next_event()
        assert snapshot.event == "snapshot"
        assert len(snapshot.data["balances"]) == 1
        assert snapshot.data["balances"][0]["bin"] == "SC11-BIN"
        assert snapshot.data["balances"][0]["quantity"] == 10
        assert snapshot.data["balances"][0]["version"] == 1

        failed_receive_id = new_tx_id()
        failed_receive = client.post(
            "/inventory/receive",
            json=receive_body(
                transaction_id=failed_receive_id,
                bin="SC11-BIN",
                sku="SC11-SKU-2",
                batch="SC11-LOT-2",
                quantity=5,
                operator="mallory",
            ),
        )
        assert failed_receive.status_code == 409
        assert failed_receive.json()["error"]["code"] == "BIN_OCCUPIED"

        failed_pick_id = new_tx_id()
        failed_pick = client.post(
            "/inventory/pick",
            json=pick_body(
                transaction_id=failed_pick_id,
                bin="SC11-BIN",
                sku="SC11-SKU-1",
                batch="SC11-LOT-1",
                quantity=50,
                operator="mallory",
            ),
        )
        assert failed_pick.status_code == 409
        assert failed_pick.json()["error"]["code"] == "INSUFFICIENT_STOCK"

        # Replaying a committed request must not publish another event either.
        replay = client.post("/inventory/receive", json=pre_stream_body)
        assert replay.status_code == 201
        assert replay.headers["Idempotent-Replayed"] == "true"

        # The next event must belong to this new successful commit, not to any
        # failed or replayed request above.
        success_receive_id = new_tx_id()
        success_receive = client.post(
            "/inventory/receive",
            json=receive_body(
                transaction_id=success_receive_id,
                bin="SC11-BIN",
                sku="SC11-SKU-1",
                batch="SC11-LOT-1",
                quantity=5,
                operator="bob",
            ),
        )
        assert success_receive.status_code == 201
        event = stream.next_event()
        assert event.event == "inventory"
        assert event.id == event.data["event_id"]
        assert event.data["type"] == "inventory"
        assert event.data["transaction_id"] == success_receive_id
        assert event.data["kind"] == "RECEIVE"
        assert event.data["operator"] == "bob"
        assert event.data["balances"][0]["bin"] == "SC11-BIN"
        assert event.data["balances"][0]["quantity"] == 15
        assert event.data["balances"][0]["version"] == 2
        assert event.data["transaction_id"] not in {
            failed_receive_id,
            failed_pick_id,
            pre_stream_body["transaction_id"],
        }

        success_pick_id = new_tx_id()
        assert client.post(
            "/inventory/pick",
            json=pick_body(
                transaction_id=success_pick_id,
                bin="SC11-BIN",
                sku="SC11-SKU-1",
                batch="SC11-LOT-1",
                quantity=3,
                operator="carol",
            ),
        ).status_code == 201
        pick_event = stream.next_event()
        assert pick_event.event == "inventory"
        assert pick_event.data["transaction_id"] == success_pick_id
        assert pick_event.data["kind"] == "PICK"
        assert pick_event.data["balances"][0]["quantity"] == 12
        assert pick_event.data["balances"][0]["version"] == 3

        success_move_id = new_tx_id()
        assert client.post(
            "/inventory/move",
            json=move_body(
                transaction_id=success_move_id,
                from_bin="SC11-BIN",
                to_bin="SC11-DEST",
                sku="SC11-SKU-1",
                batch="SC11-LOT-1",
                quantity=2,
                operator="dave",
            ),
        ).status_code == 201
        move_event = stream.next_event()
        assert move_event.event == "inventory"
        assert move_event.data["transaction_id"] == success_move_id
        assert move_event.data["kind"] == "MOVE"
        assert [
            (b["bin"], b["quantity"], b["version"])
            for b in move_event.data["balances"]
        ] == [("SC11-BIN", 10, 4), ("SC11-DEST", 2, 1)]
    finally:
        stream.close()
