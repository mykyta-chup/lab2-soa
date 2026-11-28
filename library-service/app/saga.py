import json
import os
import threading
import time
from typing import Any

import pika
import psycopg

from app import db
from app.clients import ServiceError, call_service
from common.messaging import (
    LIBRARY_DLQ,
    LIBRARY_DLX,
    LIBRARY_EXCHANGE,
    SAGA_REPLY_QUEUE,
    connection_parameters,
    dead_letter_reason,
    declare_topology,
)
from common.observability import get_logger, inject_context, span
from common.outbox import enqueue
from opentelemetry.trace import SpanKind
from prometheus_client import Counter, Gauge, Histogram
from psycopg.types.json import Jsonb

SAGA_TYPE = "complete-game"
SAGA_TIMEOUT_SECONDS = int(os.getenv("SAGA_TIMEOUT_SECONDS", "30"))
SAGA_MESSAGE_TTL_MS = int(os.getenv("SAGA_MESSAGE_TTL_MS", "20000"))
WATCHDOG_INTERVAL = 1.0


logger = get_logger("saga")

SAGA_TRANSITIONS = Counter("saga_transitions_total", "Saga state transitions",
                           ["saga_type", "from_state", "to_state"])
SAGA_DURATION = Histogram("saga_duration_seconds", "Time from saga start to a final state",
                          ["saga_type", "outcome"], buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 45, 60))
SAGA_OPEN = Gauge("saga_open", "Sagas that are not finished yet", ["saga_type"])


def _open_sagas() -> float:
    try:
        return db.query("SELECT count(*) AS n FROM sagas "
                        "WHERE state NOT IN ('COMPLETED', 'COMPENSATED')")[0]["n"]
    except Exception:
        return float("nan")


SAGA_OPEN.labels(SAGA_TYPE).set_function(_open_sagas)


def log(message: str, level: str = "info", **fields: Any) -> None:
    getattr(logger, level)(message, extra={"component": "saga", **fields})


def transition(
    cur: psycopg.Cursor,
    saga_id: str,
    from_state: str,
    to_state: str,
    note: str,
    reason: str | None = None,
) -> bool:
    cur.execute(
        """
        UPDATE sagas
        SET state = %s, reason = COALESCE(%s, reason), updated_at = now()
        WHERE saga_id = %s AND state = %s
        """,
        (to_state, reason, saga_id, from_state),
    )
    if cur.rowcount != 1:
        return False
    cur.execute(
        "INSERT INTO saga_log (saga_id, from_state, to_state, note) VALUES (%s, %s, %s, %s)",
        (saga_id, from_state, to_state, note),
    )
    SAGA_TRANSITIONS.labels(SAGA_TYPE, from_state, to_state).inc()
    if to_state in ("COMPLETED", "COMPENSATED"):
        cur.execute("SELECT EXTRACT(EPOCH FROM now() - created_at) AS age FROM sagas WHERE saga_id = %s",
                    (saga_id,))
        SAGA_DURATION.labels(SAGA_TYPE, to_state).observe(float(cur.fetchone()["age"]))
    log(f"{saga_id} {from_state} -> {to_state}: {note}", saga_id=str(saga_id),
        from_state=from_state, to_state=to_state)
    return True


def event_payload(item: dict[str, Any], producer: str) -> dict[str, Any]:
    return {
        "producer": producer,
        "user_id": item["user_id"],
        "item_id": item["id"],
        "game_id": item["game_id"],
        "title": item["title"],
        "developer": item["developer"],
        "genre": item["genre"],
        "status": item["status"],
        "hours_played": float(item["hours_played"]),
        "rating": item["rating"],
    }


def start(
    cur: psycopg.Cursor,
    saga_id: str,
    before: dict[str, Any],
    after: dict[str, Any],
    producer: str,
) -> str:
    previous = {
        "status": before["status"],
        "hours_played": float(before["hours_played"]),
        "rating": before["rating"],
    }
    requested = {"hours_played": float(after["hours_played"]), "rating": after["rating"]}
    cur.execute(
        """
        INSERT INTO sagas (saga_id, saga_type, item_id, user_id, state, previous, requested,
                           deadline_at, trace)
        VALUES (%s, %s, %s, %s, 'AWAITING_CONSUMER', %s, %s,
                now() + make_interval(secs => %s), %s)
        """,
        (saga_id, SAGA_TYPE, after["id"], after["user_id"], Jsonb(previous), Jsonb(requested),
         SAGA_TIMEOUT_SECONDS, Jsonb(inject_context())),
    )
    SAGA_TRANSITIONS.labels(SAGA_TYPE, "NONE", "AWAITING_CONSUMER").inc()
    cur.execute(
        "INSERT INTO saga_log (saga_id, from_state, to_state, note) VALUES (%s, NULL, %s, %s)",
        (saga_id, "AWAITING_CONSUMER", "rating reserved, item Completing, event in outbox"),
    )
    message_id = enqueue(
        cur,
        event_type="library.game-completed",
        exchange=LIBRARY_EXCHANGE,
        routing_key="library.game-completed",
        payload=event_payload(after, producer),
        aggregate_id=after["id"],
        saga_id=saga_id,
        ttl_ms=SAGA_MESSAGE_TTL_MS,
    )
    log(f"{saga_id} started for item {after['id']} ({after['title']}), "
        f"timeout {SAGA_TIMEOUT_SECONDS}s", saga_id=saga_id, item_id=after["id"])
    return message_id


def on_reply(body: dict[str, Any]) -> None:
    saga_id = body.get("saga_id")
    with db.transaction() as cur:
        if transition(cur, saga_id, "AWAITING_CONSUMER", "CONFIRMING",
                      f"confirmed by {body.get('consumer')}"):
            return
        cur.execute("SELECT state FROM sagas WHERE saga_id = %s", (saga_id,))
        row = cur.fetchone()
        if row is None:
            log(f"reply for unknown saga {saga_id} ignored")
            return
        cur.execute(
            "INSERT INTO saga_log (saga_id, from_state, to_state, note) VALUES (%s, %s, %s, %s)",
            (saga_id, row["state"], row["state"], "late reply from consumer ignored"),
        )
        log(f"{saga_id} late reply ignored, saga is already {row['state']}")


def on_dead_letter(message_id: str, body: dict[str, Any], reason: str, queue: str | None) -> None:
    saga_id = body.get("saga_id")
    with db.transaction() as cur:
        cur.execute(
            """
            INSERT INTO dead_letters (message_id, event_type, saga_id, reason, source_queue, payload)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (message_id) DO NOTHING
            """,
            (message_id, body.get("event"), saga_id, reason, queue, Jsonb(body)),
        )
        log(f"DLQ <- {body.get('event')} {message_id} reason={reason} queue={queue}", "warning",
            message_id=message_id, saga_id=saga_id, reason=reason)
        if saga_id:
            transition(cur, saga_id, "AWAITING_CONSUMER", "COMPENSATING",
                       f"message dead-lettered ({reason})", reason=f"dlq:{reason}")


def _confirm(cur: psycopg.Cursor, saga: dict[str, Any]) -> None:
    saga_id = str(saga["saga_id"])
    call_service("rating-service", "POST", f"/ratings/saga/{saga_id}/confirm")
    cur.execute(
        """
        UPDATE library_items
        SET status = 'Completed', version = version + 1, updated_at = now()
        WHERE id = %s AND status = 'Completing'
        """,
        (saga["item_id"],),
    )
    transition(cur, saga_id, "CONFIRMING", "COMPLETED", "rating confirmed, item Completed")


def _compensate(cur: psycopg.Cursor, saga: dict[str, Any]) -> None:
    saga_id = str(saga["saga_id"])
    previous = saga["previous"]
    try:
        cancelled = call_service("rating-service", "POST", f"/ratings/saga/{saga_id}/cancel")
        rating_note = f"rating {cancelled.get('state', 'CANCELLED')}"
    except ServiceError as exc:
        if exc.status_code != 404:
            raise
        rating_note = "no rating to cancel"

    cur.execute(
        """
        UPDATE outbox SET status = 'DISCARDED', last_error = 'saga compensated'
        WHERE saga_id = %s AND status = 'PENDING'
        """,
        (saga_id,),
    )
    discarded = cur.rowcount

    cur.execute(
        """
        UPDATE library_items
        SET status = %s, hours_played = %s, rating = %s,
            version = version + 1, updated_at = now()
        WHERE id = %s AND status = 'Completing'
        RETURNING *
        """,
        (previous["status"], previous["hours_played"], previous["rating"], saga["item_id"]),
    )
    item = cur.fetchone()
    if item and not discarded:
        enqueue(
            cur,
            event_type="library.game-completion-reverted",
            exchange=LIBRARY_EXCHANGE,
            routing_key="library.game-completion-reverted",
            payload={**event_payload(item, "library-service"), "reason": saga["reason"]},
            aggregate_id=item["id"],
            saga_id=saga_id,
        )
    note = (f"{rating_note}, item restored to {previous['status']}"
            + (f", {discarded} unsent event(s) discarded" if discarded else ", revert event queued"))
    transition(cur, saga_id, "COMPENSATING", "COMPENSATED", note)


def _drive(state: str, step) -> None:
    with db.connect() as conn:
        with conn.transaction():
            sagas = conn.execute(
                """
                SELECT * FROM sagas WHERE state = %s
                ORDER BY updated_at LIMIT 10
                FOR UPDATE SKIP LOCKED
                """,
                (state,),
            ).fetchall()
            for saga in sagas:
                try:
                    with span(f"saga {state.lower()}", saga.get("trace"), saga_id=saga["saga_id"]), \
                            conn.transaction():
                        with conn.cursor() as cur:
                            step(cur, saga)
                except ServiceError as exc:
                    conn.execute(
                        "UPDATE sagas SET step_attempts = step_attempts + 1 WHERE saga_id = %s",
                        (saga["saga_id"],),
                    )
                    log(f"{saga['saga_id']} {state} step failed, will retry: {exc}", "warning",
                        saga_id=str(saga["saga_id"]))


def _expire_timeouts() -> None:
    with db.transaction() as cur:
        cur.execute(
            """
            SELECT saga_id FROM sagas
            WHERE state = 'AWAITING_CONSUMER' AND deadline_at < now()
            FOR UPDATE SKIP LOCKED
            """
        )
        for row in cur.fetchall():
            transition(cur, str(row["saga_id"]), "AWAITING_CONSUMER", "COMPENSATING",
                       f"no reply within {SAGA_TIMEOUT_SECONDS}s", reason="timeout")


def watchdog() -> None:
    log(f"watchdog started (timeout {SAGA_TIMEOUT_SECONDS}s, message TTL {SAGA_MESSAGE_TTL_MS}ms)")
    while True:
        try:
            _expire_timeouts()
            _drive("CONFIRMING", _confirm)
            _drive("COMPENSATING", _compensate)
        except Exception as exc:
            logger.exception(f"watchdog error: {exc!r}")
        time.sleep(WATCHDOG_INTERVAL)


def _handle(channel, method, properties, raw: bytes) -> None:
    try:
        body = json.loads(raw)
        carrier = {k: v for k, v in (properties.headers or {}).items() if isinstance(v, str)}
        kind = "dead-letter" if method.exchange == LIBRARY_DLX else "reply"
        with span(f"saga {kind} {body.get('event')}",
                  carrier if "traceparent" in carrier else body.get("trace"),
                  SpanKind.CONSUMER, saga_id=body.get("saga_id")):
            _dispatch(method, properties, body)
        channel.basic_ack(method.delivery_tag)
    except Exception as exc:
        log(f"handler error, message requeued: {exc!r}", "error")
        time.sleep(1)
        channel.basic_nack(method.delivery_tag, requeue=True)


def _dispatch(method, properties, body: dict[str, Any]) -> None:
    if method.exchange == LIBRARY_DLX:
        reason, queue = dead_letter_reason(properties)
        on_dead_letter(properties.message_id or body.get("message_id"), body, reason, queue)
    else:
        on_reply(body)


def listener() -> None:
    while True:
        try:
            connection = pika.BlockingConnection(connection_parameters())
            channel = connection.channel()
            declare_topology(channel)
            channel.basic_qos(prefetch_count=10)
            channel.basic_consume(SAGA_REPLY_QUEUE, on_message_callback=_handle)
            channel.basic_consume(LIBRARY_DLQ, on_message_callback=_handle)
            log(f"listening on '{SAGA_REPLY_QUEUE}' and '{LIBRARY_DLQ}'")
            channel.start_consuming()
        except Exception as exc:
            log(f"broker unavailable for saga listener, retrying: {exc!r}", "warning")
            time.sleep(3)


def start_background() -> None:
    threading.Thread(target=watchdog, name="saga-watchdog", daemon=True).start()
    threading.Thread(target=listener, name="saga-listener", daemon=True).start()
