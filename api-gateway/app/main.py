import os
import socket
import time
from typing import Any

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from fastapi.security import HTTPAuthorizationCredentials
from prometheus_client import Counter, Histogram
from pydantic import BaseModel, Field

from app.discovery import next_url
from common.observability import LATENCY_BUCKETS, get_logger, setup_observability
from common.security import bearer, verify_token

logger = get_logger("gateway")

UPSTREAM_LATENCY = Histogram(
    "gateway_upstream_request_duration_seconds",
    "Latency of calls from the gateway (coordinator) to each service (shard)",
    ["upstream", "method", "status_class"], buckets=LATENCY_BUCKETS,
)
UPSTREAM_ERRORS = Counter(
    "gateway_upstream_errors_total", "Failed calls from the gateway to a service",
    ["upstream", "reason"],
)
UPSTREAM_ROUTED = Counter(
    "gateway_routed_requests_total", "Requests routed by the gateway to a concrete instance",
    ["upstream", "target"],
)

SERVICE = os.getenv("SERVICE_NAME", "api-gateway")
INSTANCE = socket.gethostname()
CONSUL_HOST = os.getenv("CONSUL_HOST", "consul")
CONSUL_PORT = int(os.getenv("CONSUL_PORT", "8500"))

CORS_ALLOW_ORIGINS = [
    origin.strip()
    for origin in os.getenv("CORS_ALLOW_ORIGINS", "https://cad.kpi.ua,http://cad.kpi.ua").split(",")
    if origin.strip()
]

app = FastAPI(
    title="Game Library Tracker API Gateway",
    version="2.0.0",
)
setup_observability(app, SERVICE)

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ALLOW_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET", "POST", "PATCH", "DELETE"],
    allow_headers=["Authorization", "Content-Type"],
    expose_headers=["X-Routed-To", "X-Trace-Id"],
    max_age=600,
)


class RefreshIn(BaseModel):
    refresh_token: str


class AddIn(BaseModel):
    game_id: int


class ProgressIn(BaseModel):
    status: str | None = None
    hours_played: float | None = Field(default=None, ge=0)


class CompleteIn(BaseModel):
    rating: int = Field(ge=1, le=10)
    hours_played: float | None = Field(default=None, ge=0)


class ContributeIn(BaseModel):
    text: str


PIPELINE = (
    "auth-service",
    "metadata-service",
    "library-service",
    "rating-service",
    "analytics-service",
)


def auth_header(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
) -> dict[str, str]:
    if credentials is None:
        raise HTTPException(status_code=401, detail="Missing bearer token",
                            headers={"WWW-Authenticate": "Bearer"})
    verify_token(credentials.credentials)
    return {"authorization": f"Bearer {credentials.credentials}"}


async def call_service(
    service_name: str,
    method: str,
    path: str,
    json_body: dict | None = None,
    params: dict | None = None,
    headers: dict | None = None,
) -> tuple[int, Any, str | None]:
    try:
        base = next_url(service_name)
    except LookupError:
        UPSTREAM_ERRORS.labels(service_name, "not_registered").inc()
        logger.error(f"{service_name} is not registered in Consul", extra={"upstream": service_name})
        raise HTTPException(status_code=503, detail=f"{service_name} is not registered in Consul")
    except Exception as exc:
        UPSTREAM_ERRORS.labels(service_name, "discovery").inc()
        raise HTTPException(status_code=503, detail=f"Discovery failed for {service_name}: {exc}")

    target = base.removeprefix("http://")
    UPSTREAM_ROUTED.labels(service_name, target).inc()
    logger.info(f"{method} {service_name} -> {base}{path}",
                extra={"upstream": service_name, "target": target})
    started = time.perf_counter()
    try:
        async with httpx.AsyncClient(timeout=8) as client:
            response = await client.request(
                method,
                f"{base}{path}",
                json=json_body,
                params=params,
                headers=headers,
            )
    except httpx.HTTPError as exc:
        UPSTREAM_LATENCY.labels(service_name, method, "error").observe(time.perf_counter() - started)
        UPSTREAM_ERRORS.labels(service_name, type(exc).__name__).inc()
        logger.error(f"{service_name} call failed: {exc!r}",
                     extra={"upstream": service_name, "target": target})
        raise HTTPException(status_code=502, detail=f"{service_name} call failed: {exc}")
    UPSTREAM_LATENCY.labels(service_name, method, f"{response.status_code // 100}xx").observe(
        time.perf_counter() - started)
    if response.status_code >= 500:
        UPSTREAM_ERRORS.labels(service_name, f"http_{response.status_code}").inc()

    instance = response.headers.get("x-service-instance")
    try:
        payload: Any = response.json()
    except Exception:
        payload = {"detail": response.text}
    if isinstance(payload, dict):
        payload["routed_to"] = instance
    return response.status_code, payload, instance


def forward(
    service_name: str,
    method: str,
    path: str,
    json_body: dict | None = None,
    params: dict | None = None,
    headers: dict | None = None,
):
    async def _respond():
        status, payload, instance = await call_service(
            service_name, method, path, json_body, params, headers
        )
        extra = {"X-Routed-To": instance} if instance else {}
        return JSONResponse(status_code=status, content=payload, headers=extra)

    return _respond()


@app.get("/health")
def health():
    return {"status": "ok", "service": SERVICE, "instance": INSTANCE}


@app.get("/")
def root():
    return {
        "system": "Game Library Tracker",
        "service": SERVICE,
        "instance": INSTANCE,
        "docs": "/docs",
        "contexts": [
            "auth-service",
            "metadata-service",
            "library-service",
            "rating-service",
            "analytics-service",
        ],
    }


@app.get("/discovery/{service_name}")
def discovery(service_name: str):
    url = f"http://{CONSUL_HOST}:{CONSUL_PORT}/v1/health/service/{service_name}"
    try:
        response = httpx.get(url, timeout=3)
        response.raise_for_status()
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=503, detail=f"Consul is unavailable: {exc}")
    instances = []
    for item in response.json():
        service = item["Service"]
        instances.append(
            {
                "id": service["ID"],
                "address": service["Address"],
                "port": service["Port"],
                "checks": [check["Status"] for check in item.get("Checks", [])],
            }
        )
    return {"service": service_name, "count": len(instances), "instances": instances}


@app.post("/demo/pipeline")
async def pipeline(body: ContributeIn):
    text = body.text
    steps = []
    for service_name in PIPELINE:
        status, data, instance = await call_service(
            service_name, "POST", "/contribute", {"text": text}
        )
        if status >= 400:
            raise HTTPException(status_code=status, detail=data)
        text = data["text"]
        steps.append(
            {
                "service": service_name,
                "instance": instance,
                "protocol": "HTTP",
                "text": text,
            }
        )
    return {"pattern": "orchestration", "protocol": "HTTP", "text": text, "steps": steps}


@app.get("/demo/balance/{service_name}")
async def balance(service_name: str, n: int = 6):
    if service_name not in PIPELINE:
        raise HTTPException(status_code=404, detail="Unknown service")
    hits = []
    for _ in range(max(1, min(n, 20))):
        status, payload, instance = await call_service(service_name, "GET", "/health")
        hits.append(
            {
                "status": status,
                "instance": payload.get("instance") if isinstance(payload, dict) else instance,
            }
        )
    return {"service": service_name, "hits": hits}


async def proxy_redirect(path: str, request: Request) -> Response:
    try:
        base = next_url("auth-service")
    except LookupError:
        raise HTTPException(status_code=503, detail="auth-service is not registered in Consul")
    async with httpx.AsyncClient(timeout=10, follow_redirects=False) as client:
        upstream = await client.get(f"{base}{path}", params=request.query_params)
    keep = ("location", "content-type", "cache-control")
    headers = {k: v for k, v in upstream.headers.items() if k.lower() in keep}
    return Response(content=upstream.content, status_code=upstream.status_code, headers=headers)


@app.get("/auth/login")
async def login(request: Request):
    return await proxy_redirect("/auth/login", request)


@app.get("/auth/callback")
async def callback(request: Request):
    return await proxy_redirect("/auth/callback", request)


@app.get("/auth/logout")
async def logout(request: Request):
    return await proxy_redirect("/auth/logout", request)


@app.post("/auth/refresh")
async def refresh(body: RefreshIn):
    return await forward("auth-service", "POST", "/auth/refresh", body.model_dump())


@app.get("/auth/me")
async def me(headers: dict = Depends(auth_header)):
    return await forward("auth-service", "GET", "/auth/me", headers=headers)


@app.get("/games")
async def games(q: str = ""):
    return await forward("metadata-service", "GET", "/games", params={"q": q})


@app.get("/games/{game_id}")
async def game(game_id: int):
    return await forward("metadata-service", "GET", f"/games/{game_id}")


@app.post("/library/items", status_code=201)
async def add_item(body: AddIn, headers: dict = Depends(auth_header)):
    return await forward(
        "library-service",
        "POST",
        "/library/items",
        body.model_dump(),
        headers=headers,
    )


@app.get("/library/me")
async def my_library(headers: dict = Depends(auth_header)):
    return await forward(
        "library-service",
        "GET",
        "/library/me",
        headers=headers,
    )


@app.patch("/library/items/{item_id}")
async def update_progress(
    item_id: int,
    body: ProgressIn,
    headers: dict = Depends(auth_header),
):
    return await forward(
        "library-service",
        "PATCH",
        f"/library/items/{item_id}",
        body.model_dump(exclude_none=True),
        headers=headers,
    )


@app.post("/library/items/{item_id}/complete")
async def complete_item(
    item_id: int,
    body: CompleteIn,
    headers: dict = Depends(auth_header),
):
    return await forward(
        "library-service",
        "POST",
        f"/library/items/{item_id}/complete",
        body.model_dump(exclude_none=True),
        headers=headers,
    )


@app.delete("/library/items/{item_id}")
async def remove_item(item_id: int, headers: dict = Depends(auth_header)):
    return await forward(
        "library-service",
        "DELETE",
        f"/library/items/{item_id}",
        headers=headers,
    )


@app.get("/ratings/games")
async def rating_games(headers: dict = Depends(auth_header)):
    return await forward("rating-service", "GET", "/ratings/games", headers=headers)


@app.get("/ratings/genres")
async def rating_genres(headers: dict = Depends(auth_header)):
    return await forward("rating-service", "GET", "/ratings/genres", headers=headers)


@app.get("/ratings/developers")
async def rating_developers(headers: dict = Depends(auth_header)):
    return await forward("rating-service", "GET", "/ratings/developers", headers=headers)


@app.get("/analytics/events")
async def analytics_events(headers: dict = Depends(auth_header)):
    return await forward("analytics-service", "GET", "/analytics/events", headers=headers)


@app.get("/analytics/stats")
async def analytics_stats(headers: dict = Depends(auth_header)):
    return await forward("analytics-service", "GET", "/analytics/stats", headers=headers)


class LibraryFaultsIn(BaseModel):
    dispatcher_crash_after_publish: bool = False
    latency_ms: int = Field(default=0, ge=0, le=10000)


class AnalyticsFaultIn(BaseModel):
    mode: str


@app.get("/library/sagas")
async def library_sagas(headers: dict = Depends(auth_header)):
    return await forward("library-service", "GET", "/library/sagas", headers=headers)


@app.get("/library/sagas/{saga_id}")
async def library_saga(saga_id: str, headers: dict = Depends(auth_header)):
    return await forward("library-service", "GET", f"/library/sagas/{saga_id}", headers=headers)


@app.get("/library/outbox")
async def library_outbox(headers: dict = Depends(auth_header)):
    return await forward("library-service", "GET", "/library/outbox", headers=headers)


@app.get("/library/dead-letters")
async def library_dead_letters(headers: dict = Depends(auth_header)):
    return await forward("library-service", "GET", "/library/dead-letters", headers=headers)


@app.post("/library/faults")
async def library_faults(body: LibraryFaultsIn, headers: dict = Depends(auth_header)):
    return await forward("library-service", "POST", "/library/faults", body.model_dump(), headers=headers)


@app.get("/ratings/entries")
async def rating_entries(headers: dict = Depends(auth_header)):
    return await forward("rating-service", "GET", "/ratings/entries", headers=headers)


@app.get("/analytics/inbox")
async def analytics_inbox(headers: dict = Depends(auth_header)):
    return await forward("analytics-service", "GET", "/analytics/inbox", headers=headers)


@app.get("/analytics/completions")
async def analytics_completions(headers: dict = Depends(auth_header)):
    return await forward("analytics-service", "GET", "/analytics/completions", headers=headers)


@app.get("/analytics/faults")
async def analytics_fault(headers: dict = Depends(auth_header)):
    return await forward("analytics-service", "GET", "/analytics/faults", headers=headers)


@app.post("/analytics/faults")
async def analytics_set_fault(body: AnalyticsFaultIn, headers: dict = Depends(auth_header)):
    return await forward("analytics-service", "POST", "/analytics/faults", body.model_dump(), headers=headers)
