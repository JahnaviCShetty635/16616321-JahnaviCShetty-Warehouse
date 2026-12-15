"""Database-level invariants: constraints, ledger reconciliation, immutability."""

from __future__ import annotations

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError

from app.db import engine
from tests.helpers import move_body, pick_body, receive_body


def test_balances_equal_ledger_sums_and_events_match_transactions(
    client: httpx.Client,
) -> None:
    assert client.post(
        "/inventory/receive",
        json=receive_body(bin="A1", sku="SKU-1", batch="LOT-1", quantity=10),
    ).status_code == 201
    assert client.post(
        "/inventory/receive",
        json=receive_body(bin="A2", sku="SKU-1", batch="LOT-1", quantity=20),
    ).status_code == 201
    assert client.post(
        "/inventory/move",
        json=move_body(from_bin="A1", to_bin="A2", sku="SKU-1", batch="LOT-1", quantity=3),
    ).status_code == 201
    assert client.post(
        "/inventory/pick",
        json=pick_body(bin="A2", sku="SKU-1", batch="LOT-1", quantity=5),
    ).status_code == 201

    with engine.connect() as conn:
        mismatches = conn.execute(
            text(
                """
                SELECT b.bin_id, b.batch_id, b.quantity,
                       COALESCE(SUM(m.quantity_delta), 0) AS ledger_qty
                FROM inventory_balances b
                LEFT JOIN inventory_movements m
                  ON m.bin_id = b.bin_id AND m.batch_id = b.batch_id
                GROUP BY b.bin_id, b.batch_id, b.quantity
                HAVING b.quantity <> COALESCE(SUM(m.quantity_delta), 0)
                """
            )
        ).all()
        assert mismatches == []

        negatives = conn.execute(
            text("SELECT COUNT(*) FROM inventory_balances WHERE quantity < 0")
        ).scalar_one()
        assert negatives == 0

        tx_count = conn.execute(text("SELECT COUNT(*) FROM transactions")).scalar_one()
        event_count = conn.execute(text("SELECT COUNT(*) FROM inventory_events")).scalar_one()
        movement_count = conn.execute(
            text("SELECT COUNT(*) FROM inventory_movements")
        ).scalar_one()
        assert tx_count == event_count == 4
        assert movement_count == 5  # three single-leg transactions + one two-leg move

        deltas = conn.execute(
            text("SELECT quantity_delta FROM inventory_movements")
        ).scalars().all()
        assert sorted(int(delta) for delta in deltas) == [-5, -3, 3, 10, 20]
        assert sum(int(delta) for delta in deltas) == 25

        inventory_sum = conn.execute(
            text("SELECT COALESCE(SUM(quantity), 0) FROM inventory_balances")
        ).scalar_one()
        assert inventory_sum == 25

        # One event per transaction, each tied to a real committed transaction.
        orphan_events = conn.execute(
            text(
                """
                SELECT COUNT(*) FROM inventory_events e
                LEFT JOIN transactions t ON t.transaction_id = e.transaction_id
                WHERE t.transaction_id IS NULL
                """
            )
        ).scalar_one()
        assert orphan_events == 0


def test_database_constraints_reject_negative_stock_and_mixed_nonempty_bin(
    client: httpx.Client,
) -> None:
    assert client.post(
        "/inventory/receive",
        json=receive_body(bin="A1", sku="SKU-1", batch="LOT-1", quantity=10),
    ).status_code == 201
    assert client.post(
        "/inventory/receive",
        json=receive_body(bin="B1", sku="SKU-2", batch="LOT-2", quantity=5),
    ).status_code == 201

    with pytest.raises(IntegrityError):
        with engine.begin() as conn:
            conn.execute(
                text(
                    "UPDATE inventory_balances SET quantity = -1 "
                    "WHERE bin_id = (SELECT id FROM bins WHERE code = 'A1')"
                )
            )

    # The partial unique index prevents a second positive batch in one bin,
    # even if application code and bin locks were bypassed.
    with pytest.raises(IntegrityError) as exc_info:
        with engine.begin() as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO inventory_balances (bin_id, batch_id, quantity, version, updated_at)
                    VALUES (
                        (SELECT id FROM bins WHERE code = 'A1'),
                        (
                            SELECT ba.id FROM batches ba
                            JOIN skus s ON s.id = ba.sku_id
                            WHERE s.code = 'SKU-2' AND ba.batch_code = 'LOT-2'
                        ),
                        1, 1, now()
                    )
                    """
                )
            )
    assert "uq_inventory_balances_nonempty_bin" in str(exc_info.value)

    # No partial direct-SQL change leaked through.
    assert client.get("/inventory/A1").json()["total_quantity"] == 10


def test_committed_ledger_rows_are_immutable_at_the_database_layer(
    client: httpx.Client,
) -> None:
    assert client.post(
        "/inventory/receive",
        json=receive_body(bin="A1", sku="SKU-1", batch="LOT-1", quantity=10),
    ).status_code == 201

    statements = [
        ("UPDATE inventory_movements SET quantity_delta = quantity_delta + 1", "append-only"),
        ("DELETE FROM inventory_movements", "append-only"),
        ("UPDATE inventory_events SET payload = '{}'::jsonb", "append-only"),
        ("DELETE FROM inventory_events", "append-only"),
        ("UPDATE transactions SET operator = 'mallory'", "immutable"),
        ("DELETE FROM transactions", "append-only"),
    ]
    for statement, expected_fragment in statements:
        with pytest.raises(DBAPIError) as exc_info:
            with engine.begin() as conn:
                conn.execute(text(statement))
        assert expected_fragment in str(exc_info.value), statement

    with engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM transactions")).scalar_one() == 1
        assert conn.execute(text("SELECT COUNT(*) FROM inventory_movements")).scalar_one() == 1
        assert (
            conn.execute(text("SELECT COUNT(*) FROM inventory_events")).scalar_one() == 1
        )
