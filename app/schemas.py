"""Pydantic request and response schemas."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictInt,
    StringConstraints,
    field_validator,
    model_validator,
)

MAX_QUANTITY = 1_000_000_000_000
CODE_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._-]*$"
TEXT_PATTERN = r"^[^\x00-\x1f\x7f]+$"

CodeStr = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True, min_length=1, max_length=64, pattern=CODE_PATTERN
    ),
]
OperatorStr = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True, min_length=1, max_length=128, pattern=TEXT_PATTERN
    ),
]
DeviceStr = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True, min_length=1, max_length=64, pattern=TEXT_PATTERN
    ),
]
Quantity = Annotated[StrictInt, Field(gt=0, le=MAX_QUANTITY)]

TransactionKind = Literal["RECEIVE", "PICK", "MOVE"]


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class TransactionRequestBase(StrictModel):
    transaction_id: UUID = Field(
        ...,
        description=(
            "Client-generated idempotency key. Reuse it only when retrying the "
            "exact same request."
        ),
    )
    operator: OperatorStr = Field(..., description="Operator name or identifier.")
    device_id: DeviceStr | None = Field(
        default=None, description="Optional client/device identifier for audit."
    )
    occurred_at: AwareDatetime | None = Field(
        default=None,
        description="Optional original event time (ISO-8601 with timezone). Audit only.",
    )

    @field_validator("occurred_at")
    @classmethod
    def normalize_occurred_at(cls, value: datetime | None) -> datetime | None:
        """Normalize to UTC and reject values that overflow datetime conversion.

        An offset-aware value near year 0001 or 9999 can be valid input yet its
        UTC equivalent cannot be represented (for example,
        ``9999-12-31T23:59:59-23:59``). Catching that at validation time turns
        what would be an internal error into a normal 422 response.
        """

        if value is None:
            return None
        try:
            return value.astimezone(timezone.utc)
        except (OverflowError, ValueError) as exc:
            raise ValueError(
                "occurred_at is outside the supported UTC datetime range"
            ) from exc


class ReceiveRequest(TransactionRequestBase):
    warehouse: CodeStr | None = Field(
        default=None,
        description="Warehouse code. Defaults to DEFAULT_WAREHOUSE when omitted.",
    )
    bin: CodeStr = Field(..., description="Destination bin code.")
    sku: CodeStr = Field(..., description="Product/SKU code.")
    batch: CodeStr = Field(..., description="Batch/lot code for this SKU.")
    quantity: Quantity = Field(..., description="Whole units to receive.")


class PickRequest(TransactionRequestBase):
    bin: CodeStr = Field(..., description="Source bin code.")
    sku: CodeStr = Field(..., description="Product/SKU code.")
    batch: CodeStr = Field(..., description="Batch/lot code for this SKU.")
    quantity: Quantity = Field(..., description="Whole units to pick.")


class MoveRequest(TransactionRequestBase):
    from_bin: CodeStr = Field(..., description="Source bin code.")
    to_bin: CodeStr = Field(..., description="Destination bin code.")
    sku: CodeStr = Field(..., description="Product/SKU code.")
    batch: CodeStr = Field(..., description="Batch/lot code for this SKU.")
    quantity: Quantity = Field(..., description="Whole units to move.")

    @model_validator(mode="after")
    def validate_distinct_bins(self) -> "MoveRequest":
        if self.from_bin == self.to_bin:
            raise ValueError("from_bin and to_bin must be different bins")
        return self


class BalanceState(BaseModel):
    warehouse: str
    bin: str
    sku: str
    batch: str
    quantity: int
    version: int
    updated_at: datetime


class TransactionResponse(BaseModel):
    transaction_id: UUID
    kind: TransactionKind
    status: Literal["committed"]
    operator: str
    device_id: str | None
    occurred_at: datetime | None
    recorded_at: datetime
    balances: list[BalanceState]


class InventoryItem(BaseModel):
    sku: str
    batch: str
    quantity: int
    version: int
    updated_at: datetime


class InventoryResponse(BaseModel):
    warehouse: str
    bin: str
    items: list[InventoryItem]
    total_quantity: int


class TransactionLine(BaseModel):
    line_no: int
    sku: str
    batch: str
    quantity: int
    from_bin: str | None
    to_bin: str | None


class TransactionHistoryItem(BaseModel):
    seq: int
    transaction_id: UUID
    kind: TransactionKind
    operator: str
    device_id: str | None
    occurred_at: datetime | None
    recorded_at: datetime
    lines: list[TransactionLine]


class TransactionHistoryResponse(BaseModel):
    bin: str
    transactions: list[TransactionHistoryItem]
    next_cursor: int | None


class ErrorDetail(BaseModel):
    code: str
    message: str
    details: dict[str, Any] | None = None


class ErrorResponse(BaseModel):
    error: ErrorDetail
