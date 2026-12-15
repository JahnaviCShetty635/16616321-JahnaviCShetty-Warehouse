"""FastAPI application entrypoint."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from .api import inventory as inventory_api
from .api import stream as stream_api
from .api import transactions as transactions_api
from .config import get_settings
from .db import SessionLocal, init_db
from .errors import AppError
from .realtime.bus import InventoryEventBus
from .realtime.listener import InventoryEventListener

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Bootstrap the schema and run the per-worker event listener."""

    settings = get_settings()
    init_db()

    loop = asyncio.get_running_loop()
    event_bus = InventoryEventBus(queue_size=settings.sse_queue_size)
    listener = InventoryEventListener(
        settings=settings,
        loop=loop,
        bus=event_bus,
        session_factory=SessionLocal,
    )
    app.state.event_bus = event_bus
    app.state.event_listener = listener
    listener.start()

    try:
        yield
    finally:
        listener.stop()
        listener.join(timeout=5.0)
        event_bus.shutdown()


def _error_response(
    status_code: int,
    code: str,
    message: str,
    details: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content=jsonable_encoder(
            {"error": {"code": code, "message": message, "details": details}}
        ),
        headers=headers,
    )


def _register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(AppError)
    async def handle_app_error(_: Request, exc: AppError) -> JSONResponse:
        return _error_response(
            exc.status_code, exc.code, exc.message, exc.details
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(
        _: Request, exc: RequestValidationError
    ) -> JSONResponse:
        errors = [
            {
                "loc": list(error.get("loc", [])),
                "msg": error.get("msg", "Invalid value"),
                "type": error.get("type", "value_error"),
            }
            for error in exc.errors()
        ]
        return _error_response(
            422,
            "VALIDATION_ERROR",
            "Request validation failed.",
            {"errors": errors},
        )

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_exception(
        _: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        code = {
            404: "NOT_FOUND",
            405: "METHOD_NOT_ALLOWED",
        }.get(exc.status_code, "HTTP_ERROR")
        message = exc.detail if isinstance(exc.detail, str) else "HTTP error."
        headers = getattr(exc, "headers", None)
        return _error_response(exc.status_code, code, message, None, headers=headers)

    @app.exception_handler(Exception)
    async def handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        logger.exception(
            "Unhandled error while processing %s %s", request.method, request.url.path
        )
        return _error_response(
            500,
            "INTERNAL_ERROR",
            "An unexpected error occurred.",
        )


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(
        title=settings.app_name,
        version="1.0.0",
        description=(
            "Warehouse material flow engine with idempotent transactions, "
            "single-batch bin occupancy, immutable ledger, and SSE updates."
        ),
        lifespan=lifespan,
    )
    _register_exception_handlers(app)
    app.include_router(inventory_api.router)
    app.include_router(transactions_api.router)
    app.include_router(stream_api.router)

    @app.get("/health", include_in_schema=False)
    def health() -> dict[str, str]:
        return {"status": "ok"}

    return app


app = create_app()
