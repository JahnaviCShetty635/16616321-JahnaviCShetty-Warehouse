"""Database engine, session factory, and schema bootstrap."""

from __future__ import annotations

from collections.abc import Generator

from sqlalchemy import create_engine, text
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from .config import get_settings


class Base(DeclarativeBase):
    """Declarative base for all ORM models."""


_settings = get_settings()

engine = create_engine(
    _settings.database_url,
    echo=_settings.db_echo,
    pool_pre_ping=True,
    pool_size=_settings.db_pool_size,
    max_overflow=_settings.db_max_overflow,
    pool_timeout=_settings.db_pool_timeout_seconds,
)

SessionLocal = sessionmaker(
    bind=engine,
    class_=Session,
    autoflush=False,
    expire_on_commit=False,
)


def get_db() -> Generator[Session, None, None]:
    """FastAPI dependency that yields a request-scoped session for reads."""

    with SessionLocal() as session:
        yield session


# DDL that cannot be expressed through the ORM metadata. Each statement is
# executed separately. The list is idempotent and guarded by an advisory lock
# so multiple workers can start safely.
_BOOTSTRAP_STATEMENTS: tuple[str, ...] = (
    """
    CREATE OR REPLACE FUNCTION notify_inventory_event() RETURNS trigger AS $$
    BEGIN
        PERFORM pg_notify('inventory_events', NEW.event_id::text);
        RETURN NEW;
    END;
    $$ LANGUAGE plpgsql
    """,
    """
    CREATE OR REPLACE FUNCTION prevent_ledger_mutation() RETURNS trigger AS $$
    BEGIN
        RAISE EXCEPTION 'Ledger table % is append-only; % is not allowed', TG_TABLE_NAME, TG_OP
            USING ERRCODE = '55000';
    END;
    $$ LANGUAGE plpgsql
    """,
    """
    CREATE OR REPLACE FUNCTION prevent_transaction_mutation() RETURNS trigger AS $$
    BEGIN
        IF TG_OP = 'DELETE' THEN
            RAISE EXCEPTION 'transactions are append-only; DELETE is not allowed'
                USING ERRCODE = '55000';
        END IF;

        IF NEW.transaction_id IS DISTINCT FROM OLD.transaction_id
           OR NEW.seq IS DISTINCT FROM OLD.seq
           OR NEW.kind IS DISTINCT FROM OLD.kind
           OR NEW.request_hash IS DISTINCT FROM OLD.request_hash
           OR NEW.operator IS DISTINCT FROM OLD.operator
           OR NEW.device_id IS DISTINCT FROM OLD.device_id
           OR NEW.occurred_at IS DISTINCT FROM OLD.occurred_at
           OR NEW.recorded_at IS DISTINCT FROM OLD.recorded_at
           OR (OLD.result IS NOT NULL AND NEW.result IS DISTINCT FROM OLD.result)
        THEN
            RAISE EXCEPTION 'Committed transaction fields are immutable'
                USING ERRCODE = '55000';
        END IF;

        RETURN NEW;
    END;
    $$ LANGUAGE plpgsql
    """,
    "DROP TRIGGER IF EXISTS inventory_events_notify ON inventory_events",
    """
    CREATE TRIGGER inventory_events_notify
        AFTER INSERT ON inventory_events
        FOR EACH ROW EXECUTE FUNCTION notify_inventory_event()
    """,
    "DROP TRIGGER IF EXISTS inventory_events_immutable ON inventory_events",
    """
    CREATE TRIGGER inventory_events_immutable
        BEFORE UPDATE OR DELETE ON inventory_events
        FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation()
    """,
    "DROP TRIGGER IF EXISTS inventory_movements_immutable ON inventory_movements",
    """
    CREATE TRIGGER inventory_movements_immutable
        BEFORE UPDATE OR DELETE ON inventory_movements
        FOR EACH ROW EXECUTE FUNCTION prevent_ledger_mutation()
    """,
    "DROP TRIGGER IF EXISTS transactions_immutable ON transactions",
    """
    CREATE TRIGGER transactions_immutable
        BEFORE UPDATE OR DELETE ON transactions
        FOR EACH ROW EXECUTE FUNCTION prevent_transaction_mutation()
    """,
)


def init_db() -> None:
    """Create tables and database triggers if they do not exist.

    The advisory lock serializes concurrent worker startups. Production
    deployments may replace this with a migration step; the DDL is intentionally
    idempotent so it is safe either way.
    """

    from . import models  # noqa: F401  (register ORM models on Base.metadata)

    with engine.begin() as conn:
        conn.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": 732044193})
        Base.metadata.create_all(bind=conn)
        # Use the raw DB-API cursor: PL/pgSQL bodies contain '%' characters that
        # psycopg2 would otherwise try to interpret as query parameters.
        with conn.connection.cursor() as cursor:
            for statement in _BOOTSTRAP_STATEMENTS:
                cursor.execute(statement)
