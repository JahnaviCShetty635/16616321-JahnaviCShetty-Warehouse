"""Subscription filters for SSE inventory streams."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class BalanceFilter:
    """Optional exact-match filters applied to balance snapshots and events."""

    warehouse: str | None = None
    bin: str | None = None
    sku: str | None = None
    batch: str | None = None

    def matches(self, balance: Mapping[str, Any]) -> bool:
        if self.warehouse is not None and balance.get("warehouse") != self.warehouse:
            return False
        if self.bin is not None and balance.get("bin") != self.bin:
            return False
        if self.sku is not None and balance.get("sku") != self.sku:
            return False
        if self.batch is not None and balance.get("batch") != self.batch:
            return False
        return True

    @property
    def is_empty(self) -> bool:
        return (
            self.warehouse is None
            and self.bin is None
            and self.sku is None
            and self.batch is None
        )
