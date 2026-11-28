import os
import time
from contextlib import contextmanager
from typing import Iterator

import psycopg
from psycopg.rows import dict_row

from common.observability import get_logger
from common.outbox import OUTBOX_DDL

logger = get_logger("analytics.db")

DSN = os.getenv("DATABASE_URL", "postgresql://analytics:analytics@postgres:5432/analytics")

SCHEMA = """
CREATE TABLE IF NOT EXISTS inbox (
    message_id   UUID PRIMARY KEY,
    event_type   TEXT        NOT NULL,
    saga_id      UUID,
    consumer     TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS activity (
    id           BIGSERIAL PRIMARY KEY,
    message_id   UUID        NOT NULL REFERENCES inbox(message_id),
    event_type   TEXT        NOT NULL,
    user_id      INTEGER,
    item_id      INTEGER,
    title        TEXT,
    status       TEXT,
    hours_played NUMERIC(7,1),
    rating       INTEGER,
    recorded_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS completions (
    saga_id      UUID PRIMARY KEY,
    item_id      INTEGER     NOT NULL,
    user_id      INTEGER     NOT NULL,
    title        TEXT        NOT NULL,
    genre        TEXT,
    rating       INTEGER     NOT NULL,
    hours_played NUMERIC(7,1),
    recorded_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    reverted_at  TIMESTAMPTZ
);
"""

FAULTS = {
    "reject": """
        CREATE OR REPLACE FUNCTION completions_fault() RETURNS trigger AS $$
        BEGIN
            RAISE EXCEPTION 'Simulated write failure: analytics storage rejected completion of "%"',
                NEW.title USING ERRCODE = 'P0001';
        END;
        $$ LANGUAGE plpgsql;
    """,
    "slow": """
        CREATE OR REPLACE FUNCTION completions_fault() RETURNS trigger AS $$
        BEGIN
            PERFORM pg_sleep(45);
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
    """,
}


def set_fault(mode: str) -> None:
    with connect() as conn:
        conn.execute("DROP TRIGGER IF EXISTS completions_fault ON completions")
        if mode in FAULTS:
            conn.execute(FAULTS[mode])
            conn.execute(
                "CREATE TRIGGER completions_fault BEFORE INSERT ON completions "
                "FOR EACH ROW EXECUTE FUNCTION completions_fault()"
            )
        conn.commit()


def current_fault() -> str:
    rows = query(
        "SELECT p.prosrc FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid "
        "WHERE t.tgname = 'completions_fault'"
    )
    if not rows:
        return "none"
    return "slow" if "pg_sleep" in rows[0]["prosrc"] else "reject"


def connect() -> psycopg.Connection:
    return psycopg.connect(DSN, row_factory=dict_row)


@contextmanager
def transaction() -> Iterator[psycopg.Cursor]:
    with connect() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                yield cur


def query(sql: str, params: tuple = ()) -> list[dict]:
    with connect() as conn:
        return conn.execute(sql, params).fetchall()


def init_db() -> None:
    for attempt in range(1, 31):
        try:
            with connect() as conn:
                conn.execute("SELECT pg_advisory_xact_lock(43)")
                conn.execute(SCHEMA)
                conn.execute(OUTBOX_DDL)
                conn.commit()
            logger.info("PostgreSQL schema is ready")
            return
        except psycopg.OperationalError as exc:
            logger.warning(f"waiting for PostgreSQL ({attempt}/30): {exc}")
            time.sleep(1)
    raise RuntimeError("PostgreSQL is unavailable")
