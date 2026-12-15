"""Server-Sent Events stream for live inventory updates."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from typing import Annotated, Any

from fastapi import APIRouter, Query, Request
from fastapi.responses import StreamingResponse
from starlette.concurrency import run_in_threadpool

from ..config import get_settings
from ..db import SessionLocal
from ..errors import AppError
from ..realtime.bus import CLOSED, InventoryEventBus, StreamUnavailableError
from ..realtime.filters import BalanceFilter
from ..schemas import CODE_PATTERN, ErrorResponse
from ..services.queries import get_balance_snapshot
from ..utils import to_iso_utc

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/stream", tags=["stream"])

FilterCode = Annotated[
    str | None,
    Query(
        min_length=1,
        max_length=64,
        pattern=CODE_PATTERN,
        description="Optional exact-match filter",
    ),
]


def _load_snapshot(balance_filter: BalanceFilter) -> list[dict[str, Any]]:
    with SessionLocal() as session:
        return get_balance_snapshot(session, balance_filter)


def _format_sse(
    *, event: str, data: dict[str, Any], event_id: str | None = None
) -> str:
    lines: list[str] = []
    if event_id:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event}")
    lines.append(
        "data: " + json.dumps(data, separators=(",", ":"), ensure_ascii=False)
    )
    return "\n".join(lines) + "\n\n"


def _filter_event_payload(
    payload: dict[str, Any], balance_filter: BalanceFilter
) -> dict[str, Any] | None:
    if balance_filter.is_empty:
        return payload
    balances = [
        balance
        for balance in payload.get("balances", [])
        if balance_filter.matches(balance)
    ]
    if not balances:
        return None
    return {**payload, "balances": balances}


@router.get(
    "/inventory",
    response_class=StreamingResponse,
    responses={
        200: {
            "description": (
                "SSE stream. Emits a `snapshot` event first, then `inventory` "
                "events after each committed transaction. Comment lines are "
                "heartbeats."
            ),
            "content": {"text/event-stream": {"schema": {"type": "string"}}},
        },
        503: {"model": ErrorResponse, "description": "Event listener unavailable"},
    },
    summary="Stream live inventory updates over SSE",
)
async def stream_inventory(
    request: Request,
    warehouse: FilterCode = None,
    bin: FilterCode = None,
    sku: FilterCode = None,
    batch: FilterCode = None,
) -> StreamingResponse:
    """Register, snapshot, then stream committed inventory events.

    Registration intentionally happens before the snapshot is read. Any event
    committed while the snapshot is being loaded is queued on the subscriber;
    the client resolves it against snapshot versions (equal/lower versions are
    ignored). This closes the race between reading state and starting updates.
    """

    settings = get_settings()
    balance_filter = BalanceFilter(
        warehouse=warehouse,
        bin=bin,
        sku=sku,
        batch=batch,
    )
    event_bus: InventoryEventBus = request.app.state.event_bus

    try:
        subscriber = await event_bus.subscribe(
            timeout=settings.sse_ready_timeout_seconds
        )
    except StreamUnavailableError as exc:
        raise AppError(
            503,
            "STREAM_UNAVAILABLE",
            "The inventory event listener is not ready; reconnect shortly.",
        ) from exc

    try:
        snapshot_balances = await run_in_threadpool(_load_snapshot, balance_filter)
    except Exception:
        event_bus.unsubscribe(subscriber)
        logger.exception("Failed to load inventory snapshot for SSE subscriber")
        raise AppError(
            503,
            "SNAPSHOT_UNAVAILABLE",
            "Could not load the current inventory snapshot; reconnect shortly.",
        ) from None

    async def event_generator() -> AsyncIterator[str]:
        try:
            snapshot_payload: dict[str, Any] = {
                "type": "snapshot",
                "generated_at": to_iso_utc(datetime.now(timezone.utc)),
                "balances": snapshot_balances,
            }
            yield _format_sse(event="snapshot", data=snapshot_payload)

            while True:
                if await request.is_disconnected():
                    break
                try:
                    item = await asyncio.wait_for(
                        subscriber.queue.get(),
                        timeout=settings.sse_heartbeat_seconds,
                    )
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
                    continue

                if item is CLOSED:
                    break

                payload = _filter_event_payload(item, balance_filter)
                if payload is None:
                    continue
                yield _format_sse(
                    event="inventory",
                    data=payload,
                    event_id=payload.get("event_id"),
                )
        finally:
            event_bus.unsubscribe(subscriber)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
