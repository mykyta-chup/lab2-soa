import os
import socket
from typing import Any

import threading

from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel, Field

from common.observability import count_business_event, get_logger, setup_observability
from common.security import require_scope

logger = get_logger("rating")

SERVICE = os.getenv("SERVICE_NAME", "rating-service")
READ = [Depends(require_scope("ratings:read"))]
WRITE = [Depends(require_scope("ratings:write"))]
INSTANCE = socket.gethostname()

app = FastAPI(title="Rating Service", version="1.0.0")
setup_observability(app, SERVICE)

entries: list[dict[str, Any]] = []
lock = threading.Lock()


class RatingIn(BaseModel):
    saga_id: str | None = None
    user_id: int
    game_id: int
    title: str
    developer: str
    genre: str
    rating: int = Field(ge=1, le=10)


class ContributeIn(BaseModel):
    text: str


def instance_payload(**extra: Any) -> dict[str, Any]:
    return {"service": SERVICE, "instance": INSTANCE, **extra}


def _confirmed() -> list[dict[str, Any]]:
    with lock:
        return [e for e in entries if e["state"] == "CONFIRMED"]


def _by_saga(saga_id: str) -> dict[str, Any]:
    for entry in entries:
        if entry["saga_id"] == saga_id:
            return entry
    raise HTTPException(status_code=404, detail="No rating for this saga")


def _average(group: str) -> list[dict[str, Any]]:
    buckets: dict[str, list[int]] = {}
    for entry in _confirmed():
        buckets.setdefault(entry[group], []).append(entry["rating"])
    result = []
    for name, values in sorted(buckets.items()):
        result.append(
            {
                "name": name,
                "votes": len(values),
                "average": round(sum(values) / len(values), 2),
            }
        )
    return result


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
    return instance_payload(message="Game Rating Management context")


@app.post("/contribute")
def contribute(body: ContributeIn):
    note = f"{SERVICE}@{INSTANCE}"
    return instance_payload(text=f"{body.text} -> {note}", protocol="HTTP", appended=note)


@app.post("/ratings", status_code=201, dependencies=WRITE)
def add_rating(body: RatingIn):
    record = body.model_dump()
    record["state"] = "PENDING" if body.saga_id else "CONFIRMED"
    with lock:
        if body.saga_id and any(e["saga_id"] == body.saga_id for e in entries):
            existing = _by_saga(body.saga_id)
            return instance_payload(**existing, stored=False)
        entries.append(record)
    count_business_event(f"rating.{record['state'].lower()}")
    logger.info(f"{record['state']} rating {record['rating']} for {record['title']}"
                + (f" (saga {body.saga_id})" if body.saga_id else ""),
                extra={"saga_id": body.saga_id, "rating": record["rating"], "game_id": body.game_id})
    return instance_payload(**record, stored=True)


@app.post("/ratings/saga/{saga_id}/confirm", dependencies=WRITE)
def confirm_rating(saga_id: str):
    with lock:
        entry = _by_saga(saga_id)
        if entry["state"] == "CANCELLED":
            raise HTTPException(status_code=409, detail="Rating was already cancelled")
        entry["state"] = "CONFIRMED"
    count_business_event("rating.confirmed")
    logger.info(f"CONFIRMED rating {entry['rating']} for {entry['title']} (saga {saga_id})",
                extra={"saga_id": saga_id})
    return instance_payload(**entry)


@app.post("/ratings/saga/{saga_id}/cancel", dependencies=WRITE)
def cancel_rating(saga_id: str):
    with lock:
        entry = _by_saga(saga_id)
        if entry["state"] == "CONFIRMED":
            raise HTTPException(status_code=409, detail="Rating is already confirmed")
        entry["state"] = "CANCELLED"
    count_business_event("rating.cancelled")
    logger.info(f"CANCELLED rating {entry['rating']} for {entry['title']} (saga {saga_id})",
                extra={"saga_id": saga_id})
    return instance_payload(**entry)


@app.get("/ratings/entries", dependencies=READ)
def list_entries():
    with lock:
        return instance_payload(items=list(entries))


@app.get("/ratings/games", dependencies=READ)
def game_ratings():
    buckets: dict[int, dict[str, Any]] = {}
    for entry in _confirmed():
        bucket = buckets.setdefault(
            entry["game_id"],
            {"game_id": entry["game_id"], "title": entry["title"], "ratings": []},
        )
        bucket["ratings"].append(entry["rating"])
    items = []
    for bucket in buckets.values():
        values = bucket["ratings"]
        items.append(
            {
                "game_id": bucket["game_id"],
                "title": bucket["title"],
                "votes": len(values),
                "average": round(sum(values) / len(values), 2),
            }
        )
    return instance_payload(items=items)


@app.get("/ratings/genres", dependencies=READ)
def genre_ratings():
    return instance_payload(items=_average("genre"))


@app.get("/ratings/developers", dependencies=READ)
def developer_ratings():
    return instance_payload(items=_average("developer"))
