"""SQLAlchemy ORM models for the warehouse ledger and balances."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    Integer,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from .db import Base


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Warehouse(Base):
    __tablename__ = "warehouses"
    __table_args__ = (UniqueConstraint("code", name="uq_warehouses_code"),)

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    code: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, server_default=func.now()
    )


class Bin(Base):
    __tablename__ = "bins"
    # Bin codes are globally unique so the required /inventory/{bin} route can
    # resolve a bin without a warehouse qualifier.
    __table_args__ = (UniqueConstraint("code", name="uq_bins_code"),)

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    warehouse_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("warehouses.id", ondelete="RESTRICT"), nullable=False
    )
    code: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, server_default=func.now()
    )


class Sku(Base):
    __tablename__ = "skus"
    __table_args__ = (UniqueConstraint("code", name="uq_skus_code"),)

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    code: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, server_default=func.now()
    )


class Batch(Base):
    __tablename__ = "batches"
    __table_args__ = (
        UniqueConstraint("sku_id", "batch_code", name="uq_batches_sku_id_batch_code"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    sku_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("skus.id", ondelete="RESTRICT"), nullable=False
    )
    batch_code: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, server_default=func.now()
    )


class InventoryBalance(Base):
    """Materialized current stock for one (bin, batch) pair.

    A partial unique index enforces the business rule that a non-empty bin can
    contain positive stock for only one batch at a time.
    """

    __tablename__ = "inventory_balances"
    __table_args__ = (
        CheckConstraint("quantity >= 0", name="ck_inventory_balances_quantity_nonnegative"),
        CheckConstraint("version >= 0", name="ck_inventory_balances_version_nonnegative"),
        Index(
            "uq_inventory_balances_nonempty_bin",
            "bin_id",
            unique=True,
            postgresql_where=text("quantity > 0"),
        ),
        Index("ix_inventory_balances_batch_id", "batch_id"),
    )

    bin_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("bins.id", ondelete="RESTRICT"),
        primary_key=True,
    )
    batch_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("batches.id", ondelete="RESTRICT"),
        primary_key=True,
    )
    quantity: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default=text("0")
    )
    version: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default=text("0")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, server_default=func.now()
    )


class Transaction(Base):
    """Immutable transaction header, including the stored response for replay.

    ``result`` is the only field that changes after insert: it is filled before
    the row's creating transaction commits. Database triggers reject deletes and
    all other updates.
    """

    __tablename__ = "transactions"
    __table_args__ = (
        CheckConstraint("kind IN ('RECEIVE', 'PICK', 'MOVE')", name="ck_transactions_kind"),
        Index("ix_transactions_recorded_at", "recorded_at"),
    )

    transaction_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    seq: Mapped[int] = mapped_column(BigInteger, Identity(), unique=True, nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    operator: Mapped[str] = mapped_column(String(128), nullable=False)
    device_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    occurred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, server_default=func.now()
    )
    # none_as_null=True stores the initial "no result yet" state as SQL NULL
    # (rather than JSONB 'null') so the immutability trigger can allow exactly
    # one NULL -> result transition before commit.
    result: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True), nullable=True)


class InventoryMovement(Base):
    """Append-only stock ledger. Each row is one debit or credit leg."""

    __tablename__ = "inventory_movements"
    __table_args__ = (
        CheckConstraint(
            "quantity_delta <> 0", name="ck_inventory_movements_delta_nonzero"
        ),
        Index("ix_inventory_movements_bin_transaction", "bin_id", "transaction_id"),
        Index("ix_inventory_movements_batch_id", "batch_id"),
    )

    transaction_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("transactions.transaction_id", ondelete="RESTRICT"),
        primary_key=True,
    )
    line_no: Mapped[int] = mapped_column(Integer, primary_key=True)
    bin_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("bins.id", ondelete="RESTRICT"),
        primary_key=True,
    )
    batch_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("batches.id", ondelete="RESTRICT"), nullable=False
    )
    quantity_delta: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, server_default=func.now()
    )


class InventoryEvent(Base):
    """Transactional outbox row used for SSE fan-out. One event per transaction."""

    __tablename__ = "inventory_events"

    event_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    transaction_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("transactions.transaction_id", ondelete="RESTRICT"),
        unique=True,
        nullable=False,
    )
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, server_default=func.now()
    )
