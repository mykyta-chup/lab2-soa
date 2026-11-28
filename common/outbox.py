import json
import threading
import time
import uuid
from typing import Any, Callable

import pika
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from opentelemetry.trace import SpanKind
from prometheus_client import Counter
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.registry import REGISTRY

from common.messaging import connection_parameters, declare_topology
from common.observability import count_business_event, get_logger, inject_context, span

logger = get_logger("outbox")

PUBLISHED = Counter("outbox_published_total", "Outbox messages published to RabbitMQ",
                    ["service", "event"])
PUBLISH_FAILURES = Counter("outbox_publish_failures_total", "Failed outbox publish attempts",
                           ["service", "event"])

OUTBOX_DDL = """
CREATE TABLE IF NOT EXISTS outbox (
    id              UUID PRIMARY KEY,
    aggregate_id    TEXT,
    event_type      TEXT        NOT NULL,
    exchange        TEXT        NOT NULL,
    routing_key     TEXT        NOT NULL,
    payload         JSONB       NOT NULL,
    saga_id         UUID,
    ttl_ms          INTEGER,
    status          TEXT        NOT NULL DEFAULT 'PENDING'
                    CHECK (status IN ('PENDING', 'PUBLISHED', 'DISCARDED')),
    attempts        INTEGER     NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at    TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_pending_idx
    ON outbox (next_attempt_at) WHERE status = 'PENDING';
"""

CHANNEL = "outbox_new"
MAX_BACKOFF_SECONDS = 30


def enqueue(
    cur: psycopg.Cursor,
    *,
    event_type: str,
    exchange: str,
    routing_key: str,
    payload: dict[str, Any],
    aggregate_id: Any = None,
    saga_id: str | None = None,
    ttl_ms: int | None = None,
) -> str:
    message_id = str(uuid.uuid4())
    body = {
        "message_id": message_id,
        "event": event_type,
        "saga_id": saga_id,
        "occurred_at": time.time(),
        "trace": inject_context(),
        **payload,
    }
    cur.execute(
        """
        INSERT INTO outbox (id, aggregate_id, event_type, exchange, routing_key,
                            payload, saga_id, ttl_ms)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            message_id,
            None if aggregate_id is None else str(aggregate_id),
            event_type,
            exchange,
            routing_key,
            Jsonb(body),
            saga_id,
            ttl_ms,
        ),
    )
    cur.execute(f"NOTIFY {CHANNEL}")
    count_business_event(event_type)
    return message_id


class OutboxLagCollector:
    def __init__(self, dsn: str, service: str) -> None:
        self.dsn = dsn
        self.service = service

    def collect(self):
        pending = GaugeMetricFamily("outbox_pending_messages", "PENDING rows in the outbox",
                                    labels=["service"])
        oldest = GaugeMetricFamily("outbox_oldest_pending_age_seconds",
                                   "Age of the oldest unpublished outbox row", labels=["service"])
        try:
            with psycopg.connect(self.dsn, connect_timeout=2) as conn:
                count, age = conn.execute(
                    "SELECT count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0) "
                    "FROM outbox WHERE status = 'PENDING'"
                ).fetchone()
        except Exception:
            return
        pending.add_metric([self.service], count)
        oldest.add_metric([self.service], float(age))
        yield pending
        yield oldest


def register_outbox_metrics(dsn: str, service: str) -> None:
    REGISTRY.register(OutboxLagCollector(dsn, service))


class OutboxDispatcher(threading.Thread):
    def __init__(
        self,
        dsn: str,
        name: str,
        poll_seconds: float = 2.0,
        batch_size: int = 20,
        crash_hook: Callable[[], bool] | None = None,
    ) -> None:
        super().__init__(name=f"{name}-outbox", daemon=True)
        self.dsn = dsn
        self.label = name
        self.poll_seconds = poll_seconds
        self.batch_size = batch_size
        self.crash_hook = crash_hook or (lambda: False)
        self._rabbit: pika.BlockingConnection | None = None
        self._channel = None

    def log(self, message: str, level: str = "info", **fields: Any) -> None:
        getattr(logger, level)(message, extra={"component": "outbox", **fields})

    def run(self) -> None:
        while True:
            try:
                with psycopg.connect(self.dsn, autocommit=True) as listen_conn:
                    listen_conn.execute(f"LISTEN {CHANNEL}")
                    self.log(f"{self.label} dispatcher is listening on '{CHANNEL}'")
                    while True:
                        self.dispatch_batch()
                        for _ in listen_conn.notifies(timeout=self.poll_seconds, stop_after=1):
                            pass
            except Exception as exc:
                self.log(f"dispatcher loop error: {exc!r}; restarting in 2s", "error")
                time.sleep(2)

    def _channel_or_connect(self):
        if self._channel is not None and self._channel.is_open:
            return self._channel
        self._close_rabbit()
        self._rabbit = pika.BlockingConnection(connection_parameters())
        channel = self._rabbit.channel()
        channel.confirm_delivery()
        declare_topology(channel)
        self._channel = channel
        return channel

    def _close_rabbit(self) -> None:
        try:
            if self._rabbit is not None and self._rabbit.is_open:
                self._rabbit.close()
        except Exception:
            pass
        self._rabbit = None
        self._channel = None

    def _publish(self, row: dict[str, Any]) -> None:
        channel = self._channel_or_connect()
        headers: dict[str, Any] = {"saga_id": str(row["saga_id"])} if row["saga_id"] else {}
        headers.update(inject_context())
        properties = pika.BasicProperties(
            message_id=str(row["id"]),
            type=row["event_type"],
            content_type="application/json",
            delivery_mode=2,
            expiration=str(row["ttl_ms"]) if row["ttl_ms"] else None,
            headers=headers or None,
        )
        channel.basic_publish(
            exchange=row["exchange"],
            routing_key=row["routing_key"],
            body=json.dumps(row["payload"]).encode(),
            properties=properties,
            mandatory=True,
        )

    def dispatch_batch(self) -> None:
        failures: list[tuple[str, int, str]] = []
        try:
            with psycopg.connect(self.dsn, row_factory=dict_row) as conn:
                with conn.transaction():
                    rows = conn.execute(
                        """
                        SELECT * FROM outbox
                        WHERE status = 'PENDING' AND next_attempt_at <= now()
                        ORDER BY created_at
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED
                        """,
                        (self.batch_size,),
                    ).fetchall()
                    for row in rows:
                        try:
                            with span(f"publish {row['event_type']}", row["payload"].get("trace"),
                                      SpanKind.PRODUCER, **{
                                          "messaging.system": "rabbitmq",
                                          "messaging.destination.name": row["exchange"],
                                          "messaging.message.id": str(row["id"]),
                                          "saga.id": row["saga_id"],
                                      }):
                                self._publish(row)
                        except Exception as exc:
                            PUBLISH_FAILURES.labels(self.label, row["event_type"]).inc()
                            self._close_rabbit()
                            attempts = row["attempts"] + 1
                            delay = min(MAX_BACKOFF_SECONDS, 2 ** min(attempts, 5))
                            conn.execute(
                                """
                                UPDATE outbox
                                SET attempts = %s, last_error = %s,
                                    next_attempt_at = now() + make_interval(secs => %s)
                                WHERE id = %s
                                """,
                                (attempts, repr(exc)[:300], delay, row["id"]),
                            )
                            failures.append((row["event_type"], attempts, str(row["id"])))
                            self.log(
                                f"{row['event_type']} {row['id']} attempt {attempts} failed: "
                                f"{exc!r}; retry in {delay}s", "warning",
                                event_type=row["event_type"], message_id=str(row["id"]),
                            )
                            continue
                        if self.crash_hook():
                            raise SimulatedCrash(row)
                        conn.execute(
                            """
                            UPDATE outbox
                            SET status = 'PUBLISHED', published_at = now(),
                                attempts = attempts + 1, last_error = NULL
                            WHERE id = %s
                            """,
                            (row["id"],),
                        )
                        PUBLISHED.labels(self.label, row["event_type"]).inc()
                        self.log(f"{row['event_type']} {row['id']} -> PUBLISHED",
                                 event_type=row["event_type"], message_id=str(row["id"]))
        except SimulatedCrash as crash:
            self.log(
                f"SIMULATED CRASH after publishing {crash.row['event_type']} {crash.row['id']} "
                "but before COMMIT: the row stays PENDING and will be sent again", "error"
            )


class SimulatedCrash(Exception):
    def __init__(self, row: dict[str, Any]) -> None:
        super().__init__("simulated crash")
        self.row = row
