"""Read models for current inventory, SSE snapshots, and transaction history."""

from __future__ import annotations

import uuid
from collections import defaultdict
from typing import Any

from sqlalchemy import Row, select
from sqlalchemy.orm import Session

from ..errors import AppError
from ..models import (
    Batch,
    Bin,
    InventoryBalance,
    InventoryMovement,
    Sku,
    Transaction,
    Warehouse,
)
from ..realtime.filters import BalanceFilter
from ..utils import to_iso_utc


def get_bin_inventory(session: Session, bin_code: str) -> dict[str, Any]:
    """Return all balance rows for one bin, including depleted (zero) lots."""

    row = session.execute(
        select(Bin, Warehouse.code)
        .join(Warehouse, Bin.warehouse_id == Warehouse.id)
        .where(Bin.code == bin_code)
    ).one_or_none()
    if row is None:
        raise AppError(404, "BIN_NOT_FOUND", f"Bin '{bin_code}' was not found.")

    bin_obj, warehouse_code = row
    balance_rows = session.execute(
        select(
            Sku.code,
            Batch.batch_code,
            InventoryBalance.quantity,
            InventoryBalance.version,
            InventoryBalance.updated_at,
        )
        .select_from(InventoryBalance)
        .join(Batch, InventoryBalance.batch_id == Batch.id)
        .join(Sku, Batch.sku_id == Sku.id)
        .where(InventoryBalance.bin_id == bin_obj.id)
        .order_by(Sku.code, Batch.batch_code)
    ).all()

    items = [
        {
            "sku": sku_code,
            "batch": batch_code,
            "quantity": int(quantity),
            "version": int(version),
            "updated_at": to_iso_utc(updated_at),
        }
        for sku_code, batch_code, quantity, version, updated_at in balance_rows
    ]
    return {
        "warehouse": warehouse_code,
        "bin": bin_obj.code,
        "items": items,
        "total_quantity": sum(item["quantity"] for item in items),
    }


def get_balance_snapshot(
    session: Session, balance_filter: BalanceFilter
) -> list[dict[str, Any]]:
    """Return every matching balance row, including zero-quantity rows.

    Zero rows are included so SSE clients can initialize and compare the
    per-balance versions for depleted lots as well as active stock.
    """

    stmt = (
        select(
            Warehouse.code.label("warehouse"),
            Bin.code.label("bin"),
            Sku.code.label("sku"),
            Batch.batch_code.label("batch"),
            InventoryBalance.quantity,
            InventoryBalance.version,
            InventoryBalance.updated_at,
        )
        .select_from(InventoryBalance)
        .join(Bin, InventoryBalance.bin_id == Bin.id)
        .join(Warehouse, Bin.warehouse_id == Warehouse.id)
        .join(Batch, InventoryBalance.batch_id == Batch.id)
        .join(Sku, Batch.sku_id == Sku.id)
    )

    if balance_filter.warehouse is not None:
        stmt = stmt.where(Warehouse.code == balance_filter.warehouse)
    if balance_filter.bin is not None:
        stmt = stmt.where(Bin.code == balance_filter.bin)
    if balance_filter.sku is not None:
        stmt = stmt.where(Sku.code == balance_filter.sku)
    if balance_filter.batch is not None:
        stmt = stmt.where(Batch.batch_code == balance_filter.batch)

    stmt = stmt.order_by(Warehouse.code, Bin.code, Sku.code, Batch.batch_code)
    rows = session.execute(stmt).all()

    return [
        {
            "warehouse": row.warehouse,
            "bin": row.bin,
            "sku": row.sku,
            "batch": row.batch,
            "quantity": int(row.quantity),
            "version": int(row.version),
            "updated_at": to_iso_utc(row.updated_at),
        }
        for row in rows
    ]


def get_bin_history(
    session: Session,
    bin_code: str,
    *,
    limit: int,
    before_seq: int | None,
) -> dict[str, Any]:
    """Return transactions affecting a bin, newest first, with keyset pagination."""

    bin_obj = session.scalars(select(Bin).where(Bin.code == bin_code)).one_or_none()
    if bin_obj is None:
        raise AppError(404, "BIN_NOT_FOUND", f"Bin '{bin_code}' was not found.")

    affects_bin = (
        select(InventoryMovement.transaction_id)
        .where(
            InventoryMovement.transaction_id == Transaction.transaction_id,
            InventoryMovement.bin_id == bin_obj.id,
        )
        .exists()
    )
    tx_stmt = select(Transaction).where(affects_bin)
    if before_seq is not None:
        tx_stmt = tx_stmt.where(Transaction.seq < before_seq)
    tx_stmt = tx_stmt.order_by(Transaction.seq.desc()).limit(limit + 1)

    transactions: list[Transaction] = list(session.scalars(tx_stmt).all())
    has_more = len(transactions) > limit
    transactions = transactions[:limit]

    if not transactions:
        return {"bin": bin_obj.code, "transactions": [], "next_cursor": None}

    transaction_ids = [tx.transaction_id for tx in transactions]
    movement_rows = session.execute(
        select(
            InventoryMovement.transaction_id,
            InventoryMovement.line_no,
            InventoryMovement.quantity_delta,
            Bin.code.label("bin_code"),
            Batch.batch_code.label("batch_code"),
            Sku.code.label("sku_code"),
        )
        .select_from(InventoryMovement)
        .join(Bin, InventoryMovement.bin_id == Bin.id)
        .join(Batch, InventoryMovement.batch_id == Batch.id)
        .join(Sku, Batch.sku_id == Sku.id)
        .where(InventoryMovement.transaction_id.in_(transaction_ids))
        .order_by(InventoryMovement.line_no, Bin.code)
    ).all()

    lines_by_tx: dict[uuid.UUID, dict[int, list[Row[Any]]]] = defaultdict(
        lambda: defaultdict(list)
    )
    for movement in movement_rows:
        lines_by_tx[movement.transaction_id][movement.line_no].append(movement)

    history: list[dict[str, Any]] = []
    for tx in transactions:
        tx_lines: list[dict[str, Any]] = []
        for line_no in sorted(lines_by_tx.get(tx.transaction_id, {})):
            legs = lines_by_tx[tx.transaction_id][line_no]
            positive_total = sum(int(leg.quantity_delta) for leg in legs if leg.quantity_delta > 0)
            negative_total = -sum(int(leg.quantity_delta) for leg in legs if leg.quantity_delta < 0)
            first = legs[0]
            tx_lines.append(
                {
                    "line_no": line_no,
                    "sku": first.sku_code,
                    "batch": first.batch_code,
                    "quantity": positive_total if positive_total > 0 else negative_total,
                    "from_bin": next(
                        (leg.bin_code for leg in legs if leg.quantity_delta < 0), None
                    ),
                    "to_bin": next(
                        (leg.bin_code for leg in legs if leg.quantity_delta > 0), None
                    ),
                }
            )

        history.append(
            {
                "seq": int(tx.seq),
                "transaction_id": str(tx.transaction_id),
                "kind": tx.kind,
                "operator": tx.operator,
                "device_id": tx.device_id,
                "occurred_at": to_iso_utc(tx.occurred_at),
                "recorded_at": to_iso_utc(tx.recorded_at),
                "lines": tx_lines,
            }
        )

    next_cursor = int(transactions[-1].seq) if has_more else None
    return {"bin": bin_obj.code, "transactions": history, "next_cursor": next_cursor}
