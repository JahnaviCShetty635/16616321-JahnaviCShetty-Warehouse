"""Domain errors with stable HTTP status codes and machine-readable codes."""

from __future__ import annotations

from typing import Any


class AppError(Exception):
    """An expected, client-meaningful failure."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details
