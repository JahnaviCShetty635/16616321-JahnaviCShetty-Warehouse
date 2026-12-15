"""Transactional idempotency and retry handling.

The transaction header's primary key is the client-supplied ``transaction_id``.
Inserting that header first, with ``ON CONFLICT DO NOTHING``, serializes
simultaneous duplicates on PostgreSQL's unique index. The header, ledger rows,
balance changes, stored response, and event commit together or not at all.
"""

from __future__ import annotations

import hashlib
import json
import logging
import random
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.orm import Session

from ..config import get_settings
from ..db import SessionLocal
from ..errors import AppError
from ..models import InventoryEvent, Transaction
from ..utils import as_utc

logger = logging.getLogger(__name__)

RETRYABLE_SQLSTATES = {"40P01", "40001"}  # deadlock_detected, serialization_failure


@dataclass(frozen=True)
class OperationOutcome:
    """Result of a successful stock operation, before the header result is stored."""

    body: dict[str, Any]
    event_id: uuid.UUID
    event_payload: dict[str, Any]


OperationHandler = Callable[[Session, uuid.UUID, datetime], OperationOutcome]


class _RetryableRace(Exception):
    """Internal signal for the extremely unlikely case of an invisible conflict winner."""


def fingerprint_request(kind: str, request: BaseModel) -> str:
    """Return a stable SHA-256 fingerprint of the operation kind and request body.

    JSON-mode serialization makes UUIDs, datetimes, and other Pydantic values
    deterministic. A retry must send the same body to match this fingerprint.
    """

    payload = request.model_dump(mode="json")
    canonical = json.dumps(
        {"kind": kind, "payload": payload},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _safe_rollback(session: Session) -> None:
    try:
        session.rollback()
    except Exception:  # pragma: no cover - defensive cleanup path
        logger.debug("Rollback failed while handling an earlier error", exc_info=True)


def _backoff_seconds(attempt: int, base: float) -> float:
    if base <= 0:
        return 0.0
    cap = min(base * (2 ** (attempt - 1)), 1.0)
    return random.uniform(cap / 2, cap)


def _pgcode(exc: DBAPIError) -> str | None:
    return getattr(getattr(exc, "orig", None), "pgcode", None)


def _constraint_name(exc: IntegrityError) -> str | None:
    diag = getattr(getattr(exc, "orig", None), "diag", None)
    return getattr(diag, "constraint_name", None)


def _map_integrity_error(exc: IntegrityError) -> AppError | None:
    constraint = _constraint_name(exc)
    if constraint == "uq_inventory_balances_nonempty_bin":
        # Application-level bin locks should prevent this; the partial unique
        # index is the database-level backstop for the one-batch-per-bin rule.
        return AppError(
            409,
            "BIN_OCCUPIED",
            "The bin is already occupied by a different product or batch.",
        )
    if constraint == "ck_inventory_balances_quantity_nonnegative":
        return AppError(
            409,
            "INSUFFICIENT_STOCK",
            "The operation would make inventory negative.",
        )
    return None


def run_idempotent_transaction(
    *,
    transaction_id: uuid.UUID,
    kind: str,
    request_hash: str,
    operator: str,
    device_id: str | None,
    occurred_at: datetime | None,
    handler: OperationHandler,
) -> tuple[dict[str, Any], bool]:
    """Execute one transaction exactly once.

    Returns ``(result_envelope, replayed)`` where the envelope is
    ``{"status_code": int, "body": dict}``. The handler performs reference
    resolution, bin locking, balance updates, and movement insertion; this
    function wraps it with the idempotency claim, stored response, event row,
    commit, and bounded retry on database deadlocks/serialization failures.
    """

    settings = get_settings()
    max_attempts = settings.max_transaction_retries
    occurred_at_utc = as_utc(occurred_at)

    for attempt in range(1, max_attempts + 1):
        session = SessionLocal()
        try:
            now = datetime.now(timezone.utc)
            inserted = session.execute(
                pg_insert(Transaction)
                .values(
                    transaction_id=transaction_id,
                    kind=kind,
                    request_hash=request_hash,
                    operator=operator,
                    device_id=device_id,
                    occurred_at=occurred_at_utc,
                    recorded_at=now,
                    result=None,
                )
                .on_conflict_do_nothing(index_elements=[Transaction.transaction_id])
                .returning(Transaction.transaction_id)
            ).scalar_one_or_none()

            if inserted is None:
                existing = session.execute(
                    select(Transaction).where(Transaction.transaction_id == transaction_id)
                ).scalar_one_or_none()
                if existing is None:
                    # The conflicting transaction is not visible yet. This is
                    # treated as a transient race and retried with the same key.
                    raise _RetryableRace()
                if existing.request_hash != request_hash:
                    raise AppError(
                        409,
                        "IDEMPOTENCY_KEY_REUSED",
                        "This transaction_id was already used with a different request.",
                        details={"transaction_id": str(transaction_id)},
                    )
                if existing.result is None:
                    logger.error(
                        "Committed transaction %s has no stored result", transaction_id
                    )
                    raise AppError(
                        500,
                        "INTERNAL_ERROR",
                        "The stored transaction result is unavailable.",
                    )
                return existing.result, True

            outcome = handler(session, transaction_id, now)
            result_envelope = {"status_code": 201, "body": outcome.body}

            session.execute(
                update(Transaction)
                .where(Transaction.transaction_id == transaction_id)
                .values(result=result_envelope)
            )
            session.add(
                InventoryEvent(
                    event_id=outcome.event_id,
                    transaction_id=transaction_id,
                    payload=outcome.event_payload,
                    created_at=now,
                )
            )
            session.commit()
            return result_envelope, False

        except AppError:
            _safe_rollback(session)
            raise
        except _RetryableRace:
            _safe_rollback(session)
            if attempt >= max_attempts:
                raise AppError(
                    503,
                    "CONCURRENCY_RETRY_EXHAUSTED",
                    "The transaction could not be completed after retries; retry with the same transaction_id.",
                ) from None
            time.sleep(_backoff_seconds(attempt, settings.retry_backoff_seconds))
        except IntegrityError as exc:
            _safe_rollback(session)
            mapped = _map_integrity_error(exc)
            if mapped is not None:
                raise mapped from exc
            logger.exception(
                "Unexpected integrity error while executing transaction %s", transaction_id
            )
            raise AppError(
                500, "INTERNAL_ERROR", "The transaction could not be committed."
            ) from None
        except DBAPIError as exc:
            _safe_rollback(session)
            pgcode = _pgcode(exc)
            if pgcode in RETRYABLE_SQLSTATES:
                if attempt >= max_attempts:
                    raise AppError(
                        503,
                        "CONCURRENCY_RETRY_EXHAUSTED",
                        "The transaction could not be completed after retries; retry with the same transaction_id.",
                    ) from None
                time.sleep(_backoff_seconds(attempt, settings.retry_backoff_seconds))
                continue
            logger.exception(
                "Database error while executing transaction %s", transaction_id
            )
            raise AppError(
                500, "INTERNAL_ERROR", "The transaction could not be completed."
            ) from None
        except Exception:
            _safe_rollback(session)
            logger.exception("Unexpected error while executing transaction %s", transaction_id)
            raise AppError(
                500, "INTERNAL_ERROR", "The transaction could not be completed."
            ) from None
        finally:
            session.close()

    raise AppError(
        503,
        "CONCURRENCY_RETRY_EXHAUSTED",
        "The transaction could not be completed after retries; retry with the same transaction_id.",
    )
