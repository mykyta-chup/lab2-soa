import json
import os
import socket
import threading
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any, Literal

import pika
import psycopg
from fastapi import Depends, FastAPI
from pydantic import BaseModel

from app import db
from common.messaging import (
    ANALYTICS_EXCHANGE,
    ANALYTICS_QUEUE,
    DELIVERY_LIMIT,
    SAGA_REPLY_KEY,
    connection_parameters,
    declare_topology,
)
from common.outbox import OutboxDispatcher, enqueue
from common.security import require_scope

SERVICE = os.getenv("SERVICE_NAME", "analytics-service")
READ = [Depends(require_scope("analytics:read"))]
ADMIN = [Depends(require_scope("ops:admin"))]
INSTANCE = socket.gethostname()
CONSUMER = f"{SERVICE}@{INSTANCE}"
RETRY_PAUSE_SECONDS = 1.0


def log(message: str) -> None:
    print(f"[Analytics] {message}", flush=True)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    db.init_db()
    OutboxDispatcher(db.DSN, SERVICE).start()
    threading.Thread(target=_consume, name="analytics-consumer", daemon=True).start()
    yield


app = FastAPI(title="Analytics Service", version="2.0.0", lifespan=lifespan)


class ContributeIn(BaseModel):
    text: str


class FaultIn(BaseModel):
    mode: Literal["none", "reject", "slow"]


def instance_payload(**extra: Any) -> dict[str, Any]:
    return {"service": SERVICE, "instance": INSTANCE, **extra}


def _process(message_id: str, body: dict[str, Any]) -> str:
    event = body.get("event", "unknown")
    saga_id = body.get("saga_id")
    with db.transaction() as cur:
        cur.execute(
            """
            INSERT INTO inbox (message_id, event_type, saga_id, consumer)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (message_id) DO NOTHING
            RETURNING message_id
            """,
            (message_id, event, saga_id, CONSUMER),
        )
        if cur.fetchone() is None:
            return "duplicate"

        cur.execute(
            """
            INSERT INTO activity (message_id, event_type, user_id, item_id, title, status,
                                  hours_played, rating)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (message_id, event, body.get("user_id"), body.get("item_id"), body.get("title"),
             body.get("status"), body.get("hours_played"), body.get("rating")),
        )

        if event == "library.game-completed" and saga_id:
            cur.execute(
                """
                INSERT INTO completions (saga_id, item_id, user_id, title, genre, rating, hours_played)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (saga_id, body["item_id"], body["user_id"], body["title"], body.get("genre"),
                 body["rating"], body.get("hours_played")),
            )
            enqueue(
                cur,
                event_type="analytics.saga-reply",
                exchange=ANALYTICS_EXCHANGE,
                routing_key=SAGA_REPLY_KEY,
                payload={"status": "recorded", "consumer": CONSUMER, "in_reply_to": message_id},
                saga_id=saga_id,
            )
        elif event == "library.game-completion-reverted" and saga_id:
            cur.execute(
                "UPDATE completions SET reverted_at = now() WHERE saga_id = %s AND reverted_at IS NULL",
                (saga_id,),
            )
            if cur.rowcount:
                log(f"completion of saga {saga_id} marked as reverted")
    return "processed"


def _callback(channel, method, properties, raw: bytes) -> None:
    try:
        body = json.loads(raw)
    except json.JSONDecodeError:
        log(f"malformed message rejected: {raw[:80]!r}")
        channel.basic_nack(method.delivery_tag, requeue=False)
        return

    message_id = properties.message_id or body.get("message_id") or str(uuid.uuid4())
    event = body.get("event")
    delivery = int((properties.headers or {}).get("x-delivery-count", 0)) + 1
    try:
        result = _process(message_id, body)
    except psycopg.Error as exc:
        error = getattr(exc.diag, "message_primary", None) or str(exc)
        log(f"write FAILED for {event} {message_id} '{body.get('title')}' "
            f"(delivery {delivery}/{DELIVERY_LIMIT + 1}): {error}")
        time.sleep(RETRY_PAUSE_SECONDS)
        channel.basic_nack(method.delivery_tag, requeue=True)
        return

    if result == "duplicate":
        log(f"duplicate {event} {message_id} skipped: already in inbox")
    else:
        log(f"processed {event} {message_id} '{body.get('title')}'"
            + (f" saga={body.get('saga_id')}" if body.get("saga_id") else ""))
    channel.basic_ack(method.delivery_tag)


def _consume() -> None:
    while True:
        try:
            connection = pika.BlockingConnection(connection_parameters())
            channel = connection.channel()
            declare_topology(channel)
            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(ANALYTICS_QUEUE, on_message_callback=_callback)
            log(f"waiting for events on '{ANALYTICS_QUEUE}' (delivery limit {DELIVERY_LIMIT})")
            channel.start_consuming()
        except Exception as exc:
            log(f"broker unavailable, retrying: {exc!r}")
            time.sleep(3)


@app.middleware("http")
async def mark_instance(request, call_next):
    response = await call_next(request)
    response.headers["X-Service-Instance"] = INSTANCE
    return response


@app.get("/health")
def health():
    return instance_payload(status="ok")


@app.get("/")
def root():
    return instance_payload(message="Game Analytics consumer")


@app.post("/contribute")
def contribute(body: ContributeIn):
    note = f"{SERVICE}@{INSTANCE}"
    return instance_payload(text=f"{body.text} -> {note}", protocol="HTTP", appended=note)


def _rows(sql: str) -> list[dict[str, Any]]:
    rows = db.query(sql)
    for row in rows:
        for key, value in list(row.items()):
            if hasattr(value, "isoformat"):
                row[key] = value.isoformat()
            elif isinstance(value, uuid.UUID):
                row[key] = str(value)
            elif key == "hours_played" and value is not None:
                row[key] = float(value)
    return rows


@app.get("/analytics/events", dependencies=READ)
def list_events():
    items = _rows("SELECT * FROM activity ORDER BY id")
    return instance_payload(items=items, total=len(items))


@app.get("/analytics/stats", dependencies=READ)
def stats():
    by_event = {r["event_type"]: r["n"] for r in db.query(
        "SELECT event_type, count(*) AS n FROM activity GROUP BY event_type ORDER BY event_type")}
    return instance_payload(total=sum(by_event.values()), by_event=by_event)


@app.get("/analytics/inbox", dependencies=READ)
def inbox():
    items = _rows("SELECT * FROM inbox ORDER BY processed_at")
    return instance_payload(items=items, total=len(items))


@app.get("/analytics/completions", dependencies=READ)
def completions():
    return instance_payload(items=_rows("SELECT * FROM completions ORDER BY recorded_at"))


@app.get("/analytics/faults", dependencies=ADMIN)
def get_fault():
    return instance_payload(mode=db.current_fault())


@app.post("/analytics/faults", dependencies=ADMIN)
def set_fault(body: FaultIn):
    db.set_fault(body.mode)
    log(f"fault mode set to '{body.mode}'")
    return instance_payload(mode=db.current_fault())
