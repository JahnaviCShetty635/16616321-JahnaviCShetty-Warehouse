"""Inventory mutation operations.

Every operation follows the same concurrency protocol:

1. Resolve (and, where allowed, create) reference rows.
2. Lock every involved bin row with ``SELECT ... FOR UPDATE`` in a canonical
   order. This serializes occupancy checks and balance writes per bin, and the
   ordering prevents deadlocks between opposing moves.
3. Validate occupancy and stock under those locks.
4. Apply balance changes with atomic conditional SQL and write the append-only
   movement ledger.

The surrounding ``run_idempotent_transaction`` owns commit/rollback and stores
the result and event in the same database transaction.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from ..errors import AppError
from ..models import (
    Batch,
    Bin,
    InventoryBalance,
    InventoryMovement,
    Sku,
    Warehouse,
)
from ..schemas import MoveRequest, PickRequest, ReceiveRequest
from ..utils import to_iso_utc
from .idempotency import OperationOutcome


# ---------------------------------------------------------------------------
# Reference data helpers
# ---------------------------------------------------------------------------


def _insert_or_get(
    session: Session,
    model: type[Any],
    values: dict[str, Any],
    conflict_elements: list[Any],
    lookup: list[Any],
) -> Any:
    """Return an existing immutable reference row or insert it safely.

    ``ON CONFLICT DO NOTHING`` waits for a concurrent inserter to finish. If the
    other transaction commits, the follow-up SELECT sees its row; if it rolls
    back, the INSERT succeeds. This avoids duplicate-key errors and transaction
    aborts during first-use auto-provisioning.
    """

    existing = session.scalars(select(model).where(*lookup)).first()
    if existing is not None:
        return existing

    inserted_id = session.execute(
        pg_insert(model)
        .values(**values)
        .on_conflict_do_nothing(index_elements=conflict_elements)
        .returning(model.id)
    ).scalar_one_or_none()
    if inserted_id is not None:
        obj = session.get(model, inserted_id)
        if obj is not None:
            return obj

    existing = session.scalars(select(model).where(*lookup)).one_or_none()
    if existing is None:
        raise RuntimeError(f"Reference row for {model.__name__} could not be resolved")
    return existing


def _get_or_create_warehouse(session: Session, code: str, now: datetime) -> Warehouse:
    return _insert_or_get(
        session,
        Warehouse,
        {"id": uuid.uuid4(), "code": code, "created_at": now},
        ["code"],
        [Warehouse.code == code],
    )


def _get_or_create_sku(session: Session, code: str, now: datetime) -> Sku:
    return _insert_or_get(
        session,
        Sku,
        {"id": uuid.uuid4(), "code": code, "created_at": now},
        ["code"],
        [Sku.code == code],
    )


def _get_or_create_batch(session: Session, sku: Sku, batch_code: str, now: datetime) -> Batch:
    return _insert_or_get(
        session,
        Batch,
        {
            "id": uuid.uuid4(),
            "sku_id": sku.id,
            "batch_code": batch_code,
            "created_at": now,
        },
        ["sku_id", "batch_code"],
        [Batch.sku_id == sku.id, Batch.batch_code == batch_code],
    )


def _get_or_create_bin(
    session: Session, warehouse_id: uuid.UUID, code: str, now: datetime
) -> Bin:
    # If the bin already exists, the returned row keeps its original warehouse.
    # Callers compare warehouse_id and reject a mismatch rather than reassigning.
    return _insert_or_get(
        session,
        Bin,
        {
            "id": uuid.uuid4(),
            "warehouse_id": warehouse_id,
            "code": code,
            "created_at": now,
        },
        ["code"],
        [Bin.code == code],
    )


def _require_bin(session: Session, code: str) -> Bin:
    bin_obj = session.scalars(select(Bin).where(Bin.code == code)).one_or_none()
    if bin_obj is None:
        raise AppError(404, "BIN_NOT_FOUND", f"Bin '{code}' was not found.")
    return bin_obj


def _require_sku(session: Session, code: str) -> Sku:
    sku = session.scalars(select(Sku).where(Sku.code == code)).one_or_none()
    if sku is None:
        raise AppError(404, "SKU_NOT_FOUND", f"SKU '{code}' was not found.")
    return sku


def _require_batch(session: Session, sku: Sku, batch_code: str) -> Batch:
    batch = session.scalars(
        select(Batch).where(Batch.sku_id == sku.id, Batch.batch_code == batch_code)
    ).one_or_none()
    if batch is None:
        raise AppError(
            404,
            "BATCH_NOT_FOUND",
            f"Batch '{batch_code}' does not exist for SKU '{sku.code}'.",
            details={"sku": sku.code, "batch": batch_code},
        )
    return batch


def _warehouse_for_bin(session: Session, bin_obj: Bin) -> Warehouse:
    warehouse = session.get(Warehouse, bin_obj.warehouse_id)
    if warehouse is None:
        raise RuntimeError(f"Bin '{bin_obj.code}' references a missing warehouse")
    return warehouse


# ---------------------------------------------------------------------------
# Locking and balance mutation helpers
# ---------------------------------------------------------------------------


def _lock_bins(session: Session, bin_ids: list[uuid.UUID]) -> dict[uuid.UUID, Bin]:
    """Lock bins in a canonical order and return the freshly read rows."""

    locked: dict[uuid.UUID, Bin] = {}
    for bin_id in sorted(set(bin_ids), key=str):
        bin_obj = session.execute(
            select(Bin).where(Bin.id == bin_id).with_for_update()
        ).scalar_one()
        locked[bin_id] = bin_obj
    return locked


def _active_balance(session: Session, bin_id: uuid.UUID) -> InventoryBalance | None:
    """Return the single positive balance row in a bin, if the bin is non-empty."""

    return session.execute(
        select(InventoryBalance).where(
            InventoryBalance.bin_id == bin_id, InventoryBalance.quantity > 0
        )
    ).scalar_one_or_none()


def _bin_occupied_error(
    session: Session,
    bin_obj: Bin,
    active: InventoryBalance,
    requested_sku: str,
    requested_batch: str,
) -> AppError:
    active_batch = session.get(Batch, active.batch_id)
    active_sku = session.get(Sku, active_batch.sku_id) if active_batch is not None else None
    current = {
        "sku": active_sku.code if active_sku is not None else None,
        "batch": active_batch.batch_code if active_batch is not None else None,
    }
    return AppError(
        409,
        "BIN_OCCUPIED",
        (
            f"Bin '{bin_obj.code}' already contains SKU '{current['sku']}' batch "
            f"'{current['batch']}'; it cannot accept SKU '{requested_sku}' batch "
            f"'{requested_batch}'."
        ),
        details={
            "bin": bin_obj.code,
            "current": current,
            "requested": {"sku": requested_sku, "batch": requested_batch},
        },
    )


def _debit(
    session: Session,
    bin_obj: Bin,
    sku: Sku,
    batch: Batch,
    quantity: int,
    now: datetime,
) -> tuple[int, int]:
    """Remove quantity from an exact (bin, batch) balance if sufficient stock exists."""

    row = session.execute(
        update(InventoryBalance)
        .where(
            InventoryBalance.bin_id == bin_obj.id,
            InventoryBalance.batch_id == batch.id,
            InventoryBalance.quantity >= quantity,
        )
        .values(
            quantity=InventoryBalance.quantity - quantity,
            version=InventoryBalance.version + 1,
            updated_at=now,
        )
        .returning(InventoryBalance.quantity, InventoryBalance.version)
        .execution_options(synchronize_session=False)
    ).one_or_none()

    if row is None:
        available = session.execute(
            select(InventoryBalance.quantity).where(
                InventoryBalance.bin_id == bin_obj.id,
                InventoryBalance.batch_id == batch.id,
            )
        ).scalar_one_or_none()
        available = int(available or 0)
        raise AppError(
            409,
            "INSUFFICIENT_STOCK",
            (
                f"Insufficient stock in bin '{bin_obj.code}' for SKU '{sku.code}' "
                f"batch '{batch.batch_code}': requested {quantity}, available {available}."
            ),
            details={
                "bin": bin_obj.code,
                "sku": sku.code,
                "batch": batch.batch_code,
                "requested": quantity,
                "available": available,
            },
        )

    return int(row.quantity), int(row.version)


def _credit(
    session: Session,
    bin_obj: Bin,
    batch: Batch,
    quantity: int,
    now: datetime,
) -> tuple[int, int]:
    """Add quantity to a (bin, batch) balance, creating the row if necessary."""

    insert_stmt = pg_insert(InventoryBalance).values(
        bin_id=bin_obj.id,
        batch_id=batch.id,
        quantity=quantity,
        version=1,
        updated_at=now,
    )
    stmt = insert_stmt.on_conflict_do_update(
        index_elements=["bin_id", "batch_id"],
        set_={
            "quantity": InventoryBalance.quantity + insert_stmt.excluded.quantity,
            "version": InventoryBalance.version + 1,
            "updated_at": now,
        },
    ).returning(InventoryBalance.quantity, InventoryBalance.version)

    row = session.execute(stmt).one()
    return int(row.quantity), int(row.version)


def _add_movement(
    session: Session,
    *,
    transaction_id: uuid.UUID,
    bin_obj: Bin,
    batch: Batch,
    quantity_delta: int,
    now: datetime,
) -> None:
    session.add(
        InventoryMovement(
            transaction_id=transaction_id,
            line_no=1,
            bin_id=bin_obj.id,
            batch_id=batch.id,
            quantity_delta=quantity_delta,
            created_at=now,
        )
    )


# ---------------------------------------------------------------------------
# Response and event construction
# ---------------------------------------------------------------------------


def _balance_dict(
    *,
    warehouse_code: str,
    bin_code: str,
    sku_code: str,
    batch_code: str,
    quantity: int,
    version: int,
    now: datetime,
) -> dict[str, Any]:
    return {
        "warehouse": warehouse_code,
        "bin": bin_code,
        "sku": sku_code,
        "batch": batch_code,
        "quantity": quantity,
        "version": version,
        "updated_at": to_iso_utc(now),
    }


def _make_outcome(
    *,
    transaction_id: uuid.UUID,
    kind: str,
    request: ReceiveRequest | PickRequest | MoveRequest,
    now: datetime,
    balances: list[dict[str, Any]],
) -> OperationOutcome:
    event_id = uuid.uuid4()
    recorded_at = to_iso_utc(now)
    occurred_at = to_iso_utc(request.occurred_at)

    event_payload: dict[str, Any] = {
        "type": "inventory",
        "event_id": str(event_id),
        "transaction_id": str(transaction_id),
        "kind": kind,
        "operator": request.operator,
        "recorded_at": recorded_at,
        "balances": balances,
    }
    body: dict[str, Any] = {
        "transaction_id": str(transaction_id),
        "kind": kind,
        "status": "committed",
        "operator": request.operator,
        "device_id": request.device_id,
        "occurred_at": occurred_at,
        "recorded_at": recorded_at,
        "balances": balances,
    }
    return OperationOutcome(body=body, event_id=event_id, event_payload=event_payload)


# ---------------------------------------------------------------------------
# Public operations
# ---------------------------------------------------------------------------


def receive_stock(
    session: Session,
    transaction_id: uuid.UUID,
    request: ReceiveRequest,
    now: datetime,
    default_warehouse: str,
) -> OperationOutcome:
    """Receive stock into an explicit bin.

    First use of a warehouse, SKU, batch, or bin auto-provisions the reference
    row so the required API is usable without a separate master-data endpoint.
    A bin may hold only one batch while non-empty, so an occupied bin rejects a
    different batch/product.
    """

    warehouse_code = request.warehouse or default_warehouse
    warehouse = _get_or_create_warehouse(session, warehouse_code, now)
    sku = _get_or_create_sku(session, request.sku, now)
    batch = _get_or_create_batch(session, sku, request.batch, now)

    bin_obj = _get_or_create_bin(session, warehouse.id, request.bin, now)
    if bin_obj.warehouse_id != warehouse.id:
        raise AppError(
            409,
            "BIN_WAREHOUSE_MISMATCH",
            (
                f"Bin '{bin_obj.code}' belongs to a different warehouse and cannot "
                f"be used with warehouse '{warehouse_code}'."
            ),
            details={"bin": bin_obj.code, "requested_warehouse": warehouse_code},
        )

    locked = _lock_bins(session, [bin_obj.id])
    bin_obj = locked[bin_obj.id]

    active = _active_balance(session, bin_obj.id)
    if active is not None and active.batch_id != batch.id:
        raise _bin_occupied_error(session, bin_obj, active, sku.code, batch.batch_code)

    quantity, version = _credit(session, bin_obj, batch, request.quantity, now)
    _add_movement(
        session,
        transaction_id=transaction_id,
        bin_obj=bin_obj,
        batch=batch,
        quantity_delta=request.quantity,
        now=now,
    )

    return _make_outcome(
        transaction_id=transaction_id,
        kind="RECEIVE",
        request=request,
        now=now,
        balances=[
            _balance_dict(
                warehouse_code=warehouse.code,
                bin_code=bin_obj.code,
                sku_code=sku.code,
                batch_code=batch.batch_code,
                quantity=quantity,
                version=version,
                now=now,
            )
        ],
    )


def pick_stock(
    session: Session,
    transaction_id: uuid.UUID,
    request: PickRequest,
    now: datetime,
) -> OperationOutcome:
    """Pick stock immediately from an exact (bin, SKU, batch) balance."""

    bin_obj = _require_bin(session, request.bin)
    sku = _require_sku(session, request.sku)
    batch = _require_batch(session, sku, request.batch)
    warehouse = _warehouse_for_bin(session, bin_obj)

    locked = _lock_bins(session, [bin_obj.id])
    bin_obj = locked[bin_obj.id]

    quantity, version = _debit(session, bin_obj, sku, batch, request.quantity, now)
    _add_movement(
        session,
        transaction_id=transaction_id,
        bin_obj=bin_obj,
        batch=batch,
        quantity_delta=-request.quantity,
        now=now,
    )

    return _make_outcome(
        transaction_id=transaction_id,
        kind="PICK",
        request=request,
        now=now,
        balances=[
            _balance_dict(
                warehouse_code=warehouse.code,
                bin_code=bin_obj.code,
                sku_code=sku.code,
                batch_code=batch.batch_code,
                quantity=quantity,
                version=version,
                now=now,
            )
        ],
    )


def move_stock(
    session: Session,
    transaction_id: uuid.UUID,
    request: MoveRequest,
    now: datetime,
) -> OperationOutcome:
    """Move stock between bins atomically, preserving SKU and batch identity."""

    source = _require_bin(session, request.from_bin)
    sku = _require_sku(session, request.sku)
    batch = _require_batch(session, sku, request.batch)
    source_warehouse = _warehouse_for_bin(session, source)

    # An unknown destination is created as an empty bin in the source warehouse.
    # If it already exists in another warehouse it is not reassigned; the move is
    # rejected below. Any later failure rolls back this creation with the rest of
    # the transaction.
    destination = _get_or_create_bin(session, source.warehouse_id, request.to_bin, now)
    if destination.warehouse_id != source.warehouse_id:
        raise AppError(
            422,
            "CROSS_WAREHOUSE_MOVE_NOT_SUPPORTED",
            (
                f"Bin '{destination.code}' belongs to a different warehouse; moves "
                "must stay within one warehouse."
            ),
            details={"from_bin": source.code, "to_bin": destination.code},
        )
    if destination.id == source.id:
        raise AppError(
            422, "SAME_BIN_MOVE", "Source and destination bins must be different."
        )

    locked = _lock_bins(session, [source.id, destination.id])
    source = locked[source.id]
    destination = locked[destination.id]

    active_destination = _active_balance(session, destination.id)
    if active_destination is not None and active_destination.batch_id != batch.id:
        raise _bin_occupied_error(
            session, destination, active_destination, sku.code, batch.batch_code
        )

    source_quantity, source_version = _debit(
        session, source, sku, batch, request.quantity, now
    )
    destination_quantity, destination_version = _credit(
        session, destination, batch, request.quantity, now
    )

    _add_movement(
        session,
        transaction_id=transaction_id,
        bin_obj=source,
        batch=batch,
        quantity_delta=-request.quantity,
        now=now,
    )
    _add_movement(
        session,
        transaction_id=transaction_id,
        bin_obj=destination,
        batch=batch,
        quantity_delta=request.quantity,
        now=now,
    )

    return _make_outcome(
        transaction_id=transaction_id,
        kind="MOVE",
        request=request,
        now=now,
        balances=[
            _balance_dict(
                warehouse_code=source_warehouse.code,
                bin_code=source.code,
                sku_code=sku.code,
                batch_code=batch.batch_code,
                quantity=source_quantity,
                version=source_version,
                now=now,
            ),
            _balance_dict(
                warehouse_code=source_warehouse.code,
                bin_code=destination.code,
                sku_code=sku.code,
                batch_code=batch.batch_code,
                quantity=destination_quantity,
                version=destination_version,
                now=now,
            ),
        ],
    )
