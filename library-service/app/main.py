import asyncio
import os
import socket
import threading
import uuid
from contextlib import asynccontextmanager
from typing import Any, Literal

from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel, Field

from app import db, saga
from app.clients import ServiceError, call_service
from common.messaging import LIBRARY_EXCHANGE
from common.observability import get_logger, setup_observability
from common.outbox import OutboxDispatcher, enqueue, register_outbox_metrics
from common.security import require_scope

SERVICE = os.getenv("SERVICE_NAME", "library-service")
INSTANCE = socket.gethostname()
PRODUCER = f"{SERVICE}@{INSTANCE}"

logger = get_logger("library")
_faults: dict[str, Any] = {"dispatcher_crash_after_publish": False, "latency_ms": 0}
_faults_lock = threading.Lock()


def _take_crash_fault() -> bool:
    with _faults_lock:
        armed = _faults["dispatcher_crash_after_publish"]
        _faults["dispatcher_crash_after_publish"] = False
        return armed


@asynccontextmanager
async def lifespan(_app: FastAPI):
    db.init_db()
    register_outbox_metrics(db.DSN, SERVICE)
    OutboxDispatcher(db.DSN, SERVICE, crash_hook=_take_crash_fault).start()
    saga.start_background()
    yield


app = FastAPI(title="Library Service", version="2.0.0", lifespan=lifespan)


class AddIn(BaseModel):
    game_id: int


class ProgressIn(BaseModel):
    status: Literal["Planned", "Playing", "Dropped"] | None = None
    hours_played: float | None = Field(default=None, ge=0)


class CompleteIn(BaseModel):
    rating: int = Field(ge=1, le=10)
    hours_played: float | None = Field(default=None, ge=0)


class ContributeIn(BaseModel):
    text: str


class FaultsIn(BaseModel):
    dispatcher_crash_after_publish: bool = False
    latency_ms: int = Field(default=0, ge=0, le=10000)


def instance_payload(**extra: Any) -> dict[str, Any]:
    return {"service": SERVICE, "instance": INSTANCE, **extra}


def _http(exc: ServiceError) -> HTTPException:
    return HTTPException(status_code=exc.status_code, detail=exc.detail)


def _local_user(claims: dict[str, Any]) -> dict[str, Any]:
    username = claims.get("preferred_username")
    with db.transaction() as cur:
        cur.execute(
            """
            INSERT INTO user_accounts (subject, username) VALUES (%s, %s)
            ON CONFLICT (subject) DO UPDATE SET username = EXCLUDED.username
            RETURNING id
            """,
            (claims["sub"], username),
        )
        user_id = cur.fetchone()["id"]
    return {"user_id": user_id, "subject": claims["sub"], "username": username}


def reader(claims: dict[str, Any] = Depends(require_scope("library:read"))) -> dict[str, Any]:
    return _local_user(claims)


def writer(claims: dict[str, Any] = Depends(require_scope("library:write"))) -> dict[str, Any]:
    return _local_user(claims)


ADMIN = [Depends(require_scope("ops:admin"))]


def _public(item: dict[str, Any]) -> dict[str, Any]:
    out = dict(item)
    out["hours_played"] = float(out["hours_played"])
    for key in ("added_at", "updated_at"):
        if out.get(key) is not None:
            out[key] = out[key].isoformat()
    return out


def _owned_item(cur, item_id: int, user_id: int, lock: bool = False) -> dict[str, Any]:
    cur.execute(
        "SELECT * FROM library_items WHERE id = %s AND user_id = %s" + (" FOR UPDATE" if lock else ""),
        (item_id, user_id),
    )
    item = cur.fetchone()
    if item is None:
        raise HTTPException(status_code=404, detail="Library item not found")
    return item


def _emit(cur, event_type: str, item: dict[str, Any], **extra: Any) -> str:
    return enqueue(
        cur,
        event_type=event_type,
        exchange=LIBRARY_EXCHANGE,
        routing_key=event_type,
        payload={**saga.event_payload(item, PRODUCER), **extra},
        aggregate_id=item["id"],
    )


@app.middleware("http")
async def mark_instance(request, call_next):
    delay = _faults["latency_ms"]
    if delay and request.url.path.startswith("/library/") and "/faults" not in request.url.path:
        await asyncio.sleep(delay / 1000)
    response = await call_next(request)
    response.headers["X-Service-Instance"] = INSTANCE
    return response


@app.get("/health")
def health():
    return instance_payload(status="ok")


@app.get("/")
def root():
    return instance_payload(message="Game Library Management context")


@app.post("/contribute")
def contribute(body: ContributeIn):
    note = f"{SERVICE}@{INSTANCE}"
    return instance_payload(text=f"{body.text} -> {note}", protocol="HTTP", appended=note)


@app.post("/library/items", status_code=201)
def add_item(body: AddIn, user: dict[str, Any] = Depends(writer)):
    try:
        game = call_service("metadata-service", "GET", f"/games/{body.game_id}")
    except ServiceError as exc:
        raise _http(exc)
    with db.transaction() as cur:
        cur.execute(
            """
            INSERT INTO library_items (user_id, game_id, title, developer, genre, platform, status)
            VALUES (%s, %s, %s, %s, %s, %s, 'Planned')
            ON CONFLICT (user_id, game_id) DO NOTHING
            RETURNING *
            """,
            (user["user_id"], game["game_id"], game["title"], game["developer"],
             game["genre"], game["platform"]),
        )
        item = cur.fetchone()
        if item is None:
            raise HTTPException(status_code=409, detail="Game is already in the library")
        message_id = _emit(cur, "library.game-added", item)
    return instance_payload(item=_public(item), outbox_message_id=message_id)


@app.get("/library/me")
def my_library(user: dict[str, Any] = Depends(reader)):
    items = db.query("SELECT * FROM library_items WHERE user_id = %s ORDER BY id", (user["user_id"],))
    return instance_payload(user_id=user["user_id"], items=[_public(i) for i in items],
                            total=len(items))


@app.patch("/library/items/{item_id}")
def update_progress(item_id: int, body: ProgressIn, user: dict[str, Any] = Depends(writer)):
    with db.transaction() as cur:
        item = _owned_item(cur, item_id, user["user_id"])
        if item["status"] in ("Completed", "Completing"):
            raise HTTPException(status_code=409, detail=f"Item is {item['status']}, progress is closed")
        cur.execute(
            """
            UPDATE library_items
            SET status = COALESCE(%s, status), hours_played = COALESCE(%s, hours_played),
                version = version + 1, updated_at = now()
            WHERE id = %s AND version = %s
            RETURNING *
            """,
            (body.status, body.hours_played, item_id, item["version"]),
        )
        updated = cur.fetchone()
        if updated is None:
            raise HTTPException(status_code=409, detail="Item was modified concurrently, retry")
        message_id = _emit(cur, "library.progress-updated", updated)
    return instance_payload(item=_public(updated), outbox_message_id=message_id)


@app.post("/library/items/{item_id}/complete", status_code=202)
def complete_item(item_id: int, body: CompleteIn, user: dict[str, Any] = Depends(writer)):
    with db.transaction() as cur:
        item = _owned_item(cur, item_id, user["user_id"])
    if item["status"] in ("Completed", "Completing"):
        raise HTTPException(status_code=409, detail=f"Item is already {item['status']}")

    saga_id = str(uuid.uuid4())
    hours = body.hours_played if body.hours_played is not None else float(item["hours_played"])

    try:
        rating = call_service(
            "rating-service", "POST", "/ratings",
            json_body={
                "saga_id": saga_id,
                "user_id": item["user_id"],
                "game_id": item["game_id"],
                "title": item["title"],
                "developer": item["developer"],
                "genre": item["genre"],
                "rating": body.rating,
            },
        )
    except ServiceError as exc:
        raise _http(exc)

    try:
        with db.transaction() as cur:
            cur.execute(
                """
                UPDATE library_items
                SET status = 'Completing', hours_played = %s, rating = %s,
                    version = version + 1, updated_at = now()
                WHERE id = %s AND version = %s
                RETURNING *
                """,
                (hours, body.rating, item_id, item["version"]),
            )
            updated = cur.fetchone()
            if updated is None:
                raise HTTPException(status_code=409, detail="Item was modified concurrently, retry")
            message_id = saga.start(cur, saga_id, item, updated, PRODUCER)
    except Exception:
        try:
            call_service("rating-service", "POST", f"/ratings/saga/{saga_id}/cancel")
        except ServiceError as exc:
            logger.error(f"could not cancel rating for {saga_id}: {exc}", extra={"saga_id": saga_id})
        raise

    return instance_payload(
        saga_id=saga_id,
        saga_state="AWAITING_CONSUMER",
        outbox_message_id=message_id,
        item=_public(updated),
        rating=rating,
        timeout_seconds=saga.SAGA_TIMEOUT_SECONDS,
    )


@app.delete("/library/items/{item_id}")
def remove_item(item_id: int, user: dict[str, Any] = Depends(writer)):
    with db.transaction() as cur:
        item = _owned_item(cur, item_id, user["user_id"], lock=True)
        if item["status"] == "Completing":
            raise HTTPException(status_code=409, detail="Completion saga is still running")
        cur.execute("DELETE FROM library_items WHERE id = %s", (item_id,))
        removed = {**item, "status": "Removed"}
        message_id = _emit(cur, "library.game-removed", removed)
    return instance_payload(removed=_public(removed), outbox_message_id=message_id)


def _rows(sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    rows = db.query(sql, params)
    for row in rows:
        for key, value in list(row.items()):
            if hasattr(value, "isoformat"):
                row[key] = value.isoformat()
            elif isinstance(value, uuid.UUID):
                row[key] = str(value)
            elif key == "hours_played" and value is not None:
                row[key] = float(value)
    return rows


@app.get("/library/sagas", dependencies=ADMIN)
def list_sagas():
    return instance_payload(items=_rows("SELECT * FROM sagas ORDER BY created_at"))


@app.get("/library/sagas/{saga_id}")
def get_saga(saga_id: uuid.UUID, user: dict[str, Any] = Depends(reader)):
    sagas = _rows("SELECT * FROM sagas WHERE saga_id = %s", (saga_id,))
    if not sagas or sagas[0]["user_id"] != user["user_id"]:
        raise HTTPException(status_code=404, detail="Saga not found")
    log = _rows("SELECT from_state, to_state, note, logged_at FROM saga_log WHERE saga_id = %s ORDER BY id",
                (saga_id,))
    return instance_payload(saga=sagas[0], log=log)


@app.get("/library/outbox", dependencies=ADMIN)
def list_outbox():
    return instance_payload(items=_rows(
        "SELECT id, event_type, saga_id, status, attempts, last_error, created_at, published_at "
        "FROM outbox ORDER BY created_at"))


@app.get("/library/dead-letters", dependencies=ADMIN)
def list_dead_letters():
    return instance_payload(items=_rows("SELECT * FROM dead_letters ORDER BY received_at"))


@app.post("/library/faults", dependencies=ADMIN)
def set_faults(body: FaultsIn):
    with _faults_lock:
        _faults["dispatcher_crash_after_publish"] = body.dispatcher_crash_after_publish
        _faults["latency_ms"] = body.latency_ms
        current = dict(_faults)
    logger.warning(f"fault injection changed: {current}", extra={"faults": current})
    return instance_payload(faults=current)


setup_observability(app, SERVICE)
