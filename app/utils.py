"""Small shared helpers."""

from __future__ import annotations

from datetime import datetime, timezone


def to_iso_utc(value: datetime | None) -> str | None:
    """Serialize a datetime as an ISO-8601 UTC string with a ``Z`` suffix.

    The ``Z`` form matches Pydantic's JSON serialization of UTC ``datetime``
    values, keeping stored results, read endpoints, and SSE payloads identical.
    """

    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def as_utc(value: datetime | None) -> datetime | None:
    """Normalize a timezone-aware datetime to UTC."""

    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)
