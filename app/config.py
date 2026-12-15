"""Application configuration loaded from environment variables."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings.

    Values come from environment variables and an optional, untracked ``.env``
    file. No database credentials are stored in source code.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    app_name: str = "Resilient Warehouse Material Flow Engine"
    environment: str = "development"

    # Example: postgresql+psycopg2://USER:PASSWORD@localhost:5432/warehouse
    database_url: str = Field(..., description="SQLAlchemy PostgreSQL connection URL")
    db_echo: bool = False
    db_pool_size: int = Field(default=10, ge=1)
    db_max_overflow: int = Field(default=20, ge=0)
    db_pool_timeout_seconds: int = Field(default=30, ge=1)

    default_warehouse: str = "MAIN"

    max_transaction_retries: int = Field(default=5, ge=1, le=20)
    retry_backoff_seconds: float = Field(default=0.05, ge=0.0, le=5.0)

    sse_heartbeat_seconds: float = Field(default=15.0, gt=0.0)
    sse_queue_size: int = Field(default=100, ge=1)
    sse_ready_timeout_seconds: float = Field(default=5.0, gt=0.0)

    listener_poll_seconds: float = Field(default=0.5, gt=0.0)
    listener_reconnect_min_seconds: float = Field(default=0.5, gt=0.0)
    listener_reconnect_max_seconds: float = Field(default=10.0, gt=0.0)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings singleton."""

    return Settings()  # type: ignore[call-arg]
