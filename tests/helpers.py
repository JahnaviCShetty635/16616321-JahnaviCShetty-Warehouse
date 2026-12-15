"""Helpers for constructing API requests in tests."""

from __future__ import annotations

import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

import httpx


def new_tx_id() -> str:
    return str(uuid.uuid4())


def post_concurrently(
    base_url: str, path: str, bodies: list[dict[str, Any]]
) -> list[httpx.Response]:
    """POST each body at the same time, returning responses in the input order."""

    barrier = threading.Barrier(len(bodies))

    def worker(body: dict[str, Any]) -> httpx.Response:
        barrier.wait(timeout=15)
        return httpx.post(f"{base_url}{path}", json=body, timeout=30.0)

    responses: list[httpx.Response | None] = [None] * len(bodies)
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        future_to_index = {
            pool.submit(worker, body): index for index, body in enumerate(bodies)
        }
        for future in as_completed(future_to_index):
            responses[future_to_index[future]] = future.result(timeout=40)
    return [response for response in responses if response is not None]


def receive_body(
    *,
    transaction_id: str | None = None,
    bin: str = "BIN-1",
    sku: str = "SKU-1",
    batch: str = "LOT-1",
    quantity: int = 10,
    operator: str = "alice",
    **extra: Any,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "transaction_id": transaction_id or new_tx_id(),
        "operator": operator,
        "bin": bin,
        "sku": sku,
        "batch": batch,
        "quantity": quantity,
    }
    body.update(extra)
    return body


def pick_body(
    *,
    transaction_id: str | None = None,
    bin: str = "BIN-1",
    sku: str = "SKU-1",
    batch: str = "LOT-1",
    quantity: int = 1,
    operator: str = "alice",
    **extra: Any,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "transaction_id": transaction_id or new_tx_id(),
        "operator": operator,
        "bin": bin,
        "sku": sku,
        "batch": batch,
        "quantity": quantity,
    }
    body.update(extra)
    return body


def move_body(
    *,
    transaction_id: str | None = None,
    from_bin: str = "BIN-1",
    to_bin: str = "BIN-2",
    sku: str = "SKU-1",
    batch: str = "LOT-1",
    quantity: int = 1,
    operator: str = "alice",
    **extra: Any,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "transaction_id": transaction_id or new_tx_id(),
        "operator": operator,
        "from_bin": from_bin,
        "to_bin": to_bin,
        "sku": sku,
        "batch": batch,
        "quantity": quantity,
    }
    body.update(extra)
    return body
