"""Transaction history routes."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Path, Query
from sqlalchemy.orm import Session

from ..db import get_db
from ..schemas import CODE_PATTERN, ErrorResponse, TransactionHistoryResponse
from ..services.queries import get_bin_history

router = APIRouter(prefix="/transactions", tags=["transactions"])

BinPath = Annotated[
    str,
    Path(
        min_length=1,
        max_length=64,
        pattern=CODE_PATTERN,
        description="Bin code",
    ),
]


@router.get(
    "/{bin}",
    response_model=TransactionHistoryResponse,
    responses={404: {"model": ErrorResponse, "description": "Bin not found"}},
    summary="Get transaction history affecting a bin",
)
def read_transactions(
    bin: BinPath,
    limit: Annotated[int, Query(ge=1, le=100, description="Page size")] = 20,
    before_seq: Annotated[
        int | None,
        Query(ge=1, description="Return transactions with seq strictly below this cursor"),
    ] = None,
    session: Session = Depends(get_db),
) -> dict[str, Any]:
    """Return newest-first transactions, with cursor pagination via ``next_cursor``."""

    return get_bin_history(session, bin, limit=limit, before_seq=before_seq)
