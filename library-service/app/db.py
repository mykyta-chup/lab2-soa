import os
import time
from contextlib import contextmanager
from typing import Iterator

import psycopg
from psycopg.rows import dict_row

from common.outbox import OUTBOX_DDL

DSN = os.getenv("DATABASE_URL", "postgresql://library:library@postgres:5432/library")

SCHEMA = """
CREATE TABLE IF NOT EXISTS library_items (
    id            SERIAL PRIMARY KEY,
    user_id       INTEGER     NOT NULL,
    game_id       INTEGER     NOT NULL,
    title         TEXT        NOT NULL,
    developer     TEXT        NOT NULL,
    genre         TEXT        NOT NULL,
    platform      TEXT        NOT NULL,
    status        TEXT        NOT NULL
                  CHECK (status IN ('Planned', 'Playing', 'Dropped', 'Completing', 'Completed')),
    hours_played  NUMERIC(7,1) NOT NULL DEFAULT 0,
    rating        INTEGER,
    added_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    version       INTEGER     NOT NULL DEFAULT 1,
    UNIQUE (user_id, game_id)
);

CREATE TABLE IF NOT EXISTS sagas (
    saga_id       UUID PRIMARY KEY,
    saga_type     TEXT        NOT NULL,
    item_id       INTEGER     NOT NULL,
    user_id       INTEGER     NOT NULL,
    state         TEXT        NOT NULL
                  CHECK (state IN ('AWAITING_CONSUMER', 'CONFIRMING', 'COMPLETED',
                                   'COMPENSATING', 'COMPENSATED')),
    previous      JSONB       NOT NULL,
    requested     JSONB       NOT NULL,
    reason        TEXT,
    step_attempts INTEGER     NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    deadline_at   TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS sagas_open_idx ON sagas (state, deadline_at)
    WHERE state NOT IN ('COMPLETED', 'COMPENSATED');

CREATE TABLE IF NOT EXISTS saga_log (
    id          BIGSERIAL PRIMARY KEY,
    saga_id     UUID        NOT NULL REFERENCES sagas(saga_id),
    from_state  TEXT,
    to_state    TEXT        NOT NULL,
    note        TEXT,
    logged_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dead_letters (
    message_id   UUID PRIMARY KEY,
    event_type   TEXT,
    saga_id      UUID,
    reason       TEXT        NOT NULL,
    source_queue TEXT,
    payload      JSONB       NOT NULL,
    received_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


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
                conn.execute("SELECT pg_advisory_xact_lock(42)")
                conn.execute(SCHEMA)
                conn.execute(OUTBOX_DDL)
                conn.commit()
            print("[library] PostgreSQL schema is ready", flush=True)
            return
        except psycopg.OperationalError as exc:
            print(f"[library] waiting for PostgreSQL ({attempt}/30): {exc}", flush=True)
            time.sleep(1)
    raise RuntimeError("PostgreSQL is unavailable")
