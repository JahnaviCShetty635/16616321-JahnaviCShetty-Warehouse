"""Inventory mutation and current-inventory routes."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Path
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session

from ..config import get_settings
from ..db import get_db
from ..schemas import (
    CODE_PATTERN,
    ErrorResponse,
    InventoryResponse,
    MoveRequest,
    PickRequest,
    ReceiveRequest,
    TransactionResponse,
)
from ..services.idempotency import fingerprint_request, run_idempotent_transaction
from ..services.inventory import move_stock, pick_stock, receive_stock
from ..services.queries import get_bin_inventory

router = APIRouter(prefix="/inventory", tags=["inventory"])

BinPath = Annotated[
    str,
    Path(
        min_length=1,
        max_length=64,
        pattern=CODE_PATTERN,
        description="Bin code",
    ),
]

TRANSACTION_ERROR_RESPONSES: dict[int | str, dict[str, Any]] = {
    404: {"model": ErrorResponse, "description": "Reference data not found"},
    409: {
        "model": ErrorResponse,
        "description": (
            "Insufficient stock, occupied bin, reused idempotency key with a "
            "different payload, or warehouse mismatch"
        ),
    },
    422: {"model": ErrorResponse, "description": "Validation or semantic error"},
    503: {"model": ErrorResponse, "description": "Temporary concurrency failure"},
}


def _transaction_response(envelope: dict[str, Any], replayed: bool) -> JSONResponse:
    return JSONResponse(
        content=envelope["body"],
        status_code=int(envelope.get("status_code", 201)),
        headers={
            "Idempotent-Replayed": "true" if replayed else "false",
        },
    )


@router.post(
    "/receive",
    status_code=201,
    response_model=TransactionResponse,
    responses=TRANSACTION_ERROR_RESPONSES,
    summary="Receive stock into a bin",
)
def receive_inventory(payload: ReceiveRequest) -> JSONResponse:
    """Receive stock.

    The first use of a warehouse, bin, SKU, or batch auto-provisions that
    reference row. A non-empty bin accepts only the same SKU and batch.
    """

    kind = "RECEIVE"
    default_warehouse = get_settings().default_warehouse
    envelope, replayed = run_idempotent_transaction(
        transaction_id=payload.transaction_id,
        kind=kind,
        request_hash=fingerprint_request(kind, payload),
        operator=payload.operator,
        device_id=payload.device_id,
        occurred_at=payload.occurred_at,
        handler=lambda session, tx_id, now: receive_stock(
            session, tx_id, payload, now, default_warehouse
        ),
    )
    return _transaction_response(envelope, replayed)


@router.post(
    "/pick",
    status_code=201,
    response_model=TransactionResponse,
    responses=TRANSACTION_ERROR_RESPONSES,
    summary="Pick stock from a bin",
)
def pick_inventory(payload: PickRequest) -> JSONResponse:
    """Immediately decrement stock for an exact bin, SKU, and batch."""

    kind = "PICK"
    envelope, replayed = run_idempotent_transaction(
        transaction_id=payload.transaction_id,
        kind=kind,
        request_hash=fingerprint_request(kind, payload),
        operator=payload.operator,
        device_id=payload.device_id,
        occurred_at=payload.occurred_at,
        handler=lambda session, tx_id, now: pick_stock(session, tx_id, payload, now),
    )
    return _transaction_response(envelope, replayed)


@router.post(
    "/move",
    status_code=201,
    response_model=TransactionResponse,
    responses=TRANSACTION_ERROR_RESPONSES,
    summary="Move stock between bins atomically",
)
def move_inventory(payload: MoveRequest) -> JSONResponse:
    """Debit the source bin and credit the destination bin in one transaction."""

    kind = "MOVE"
    envelope, replayed = run_idempotent_transaction(
        transaction_id=payload.transaction_id,
        kind=kind,
        request_hash=fingerprint_request(kind, payload),
        operator=payload.operator,
        device_id=payload.device_id,
        occurred_at=payload.occurred_at,
        handler=lambda session, tx_id, now: move_stock(session, tx_id, payload, now),
    )
    return _transaction_response(envelope, replayed)


@router.get(
    "/{bin}",
    response_model=InventoryResponse,
    responses={404: {"model": ErrorResponse, "description": "Bin not found"}},
    summary="Get current inventory for a bin",
)
def read_inventory(
    bin: BinPath,
    session: Session = Depends(get_db),
) -> dict[str, Any]:
    """Return every balance row for the bin, including depleted (zero) lots."""

    return get_bin_inventory(session, bin)
