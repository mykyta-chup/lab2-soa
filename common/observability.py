import json
import logging
import os
import socket
import sys
import time
from contextlib import contextmanager
from typing import Any, Iterator

from fastapi import FastAPI, Request
from fastapi.responses import Response
from opentelemetry import propagate, trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import SpanKind, Status, StatusCode
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

INSTANCE = socket.gethostname()
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4318")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
QUIET_PATHS = ("/health", "/metrics")

LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 0.75,
                   1.0, 1.5, 2.5, 5.0, 10.0)

HTTP_REQUESTS = Counter(
    "http_server_requests_total", "HTTP requests handled by the service",
    ["service", "method", "route", "status"],
)
HTTP_LATENCY = Histogram(
    "http_server_request_duration_seconds", "HTTP request latency seen by the service",
    ["service", "method", "route"], buckets=LATENCY_BUCKETS,
)
BUSINESS_EVENTS = Counter(
    "game_library_business_events_total", "Domain events produced by the system",
    ["service", "event"],
)

_service_name = "unknown"
_tracer: trace.Tracer = trace.get_tracer("game-library")


class JsonFormatter(logging.Formatter):
    RESERVED = set(vars(logging.makeLogRecord({}))) | {"message", "asctime", "taskName",
                                                       "color_message"}

    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, Any] = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created))
                  + f".{int(record.msecs):03d}Z",
            "level": record.levelname,
            "service": _service_name,
            "instance": INSTANCE,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        ctx = trace.get_current_span().get_span_context()
        if ctx.is_valid:
            entry["trace_id"] = format(ctx.trace_id, "032x")
            entry["span_id"] = format(ctx.span_id, "016x")
        for key, value in vars(record).items():
            if key not in self.RESERVED and not key.startswith("_"):
                entry[key] = value
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, ensure_ascii=False, default=str)


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


def _setup_logging() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(LOG_LEVEL)
    for name in ("uvicorn", "uvicorn.error"):
        logger = logging.getLogger(name)
        logger.handlers = []
        logger.propagate = True
    logging.getLogger("uvicorn.access").disabled = True
    for noisy in ("httpx", "httpcore", "urllib3"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    logging.getLogger("pika").setLevel(logging.CRITICAL)


def _setup_tracing(service: str) -> None:
    global _tracer
    provider = TracerProvider(resource=Resource.create({
        "service.name": service,
        "service.instance.id": INSTANCE,
        "deployment.environment": os.getenv("DEPLOY_ENV", "docker-compose"),
    }))
    provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{OTLP_ENDPOINT}/v1/traces"))
    )
    trace.set_tracer_provider(provider)
    _tracer = trace.get_tracer(service)
    HTTPXClientInstrumentor().instrument()


def _route_of(request: Request) -> str:
    route = request.scope.get("route")
    return getattr(route, "path", None) or "unmatched"


def setup_observability(app: FastAPI, service: str) -> None:
    global _service_name
    _service_name = service
    _setup_logging()
    _setup_tracing(service)
    access = get_logger("access")

    @app.middleware("http")
    async def observe(request: Request, call_next):
        started = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
        finally:
            elapsed = time.perf_counter() - started
            route = _route_of(request)
            if request.url.path not in QUIET_PATHS:
                HTTP_REQUESTS.labels(service, request.method, route, str(status)).inc()
                HTTP_LATENCY.labels(service, request.method, route).observe(elapsed)
                level = logging.ERROR if status >= 500 else (
                    logging.WARNING if status >= 400 else logging.INFO)
                access.log(level, f"{request.method} {request.url.path} -> {status}", extra={
                    "event": "http_request", "method": request.method, "route": route,
                    "status": status, "duration_ms": round(elapsed * 1000, 1),
                    "client": request.client.host if request.client else None,
                })
        ctx = trace.get_current_span().get_span_context()
        if ctx.is_valid:
            response.headers["X-Trace-Id"] = format(ctx.trace_id, "032x")
        return response

    @app.get("/metrics", include_in_schema=False)
    def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    FastAPIInstrumentor.instrument_app(app, excluded_urls="health,metrics",
                                       exclude_spans=["receive", "send"])


def count_business_event(event: str) -> None:
    BUSINESS_EVENTS.labels(_service_name, event).inc()


def inject_context() -> dict[str, str]:
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return carrier


@contextmanager
def span(name: str, carrier: dict | None = None, kind: SpanKind = SpanKind.INTERNAL,
         **attributes: Any) -> Iterator[trace.Span]:
    context = propagate.extract(carrier) if carrier else None
    with _tracer.start_as_current_span(name, context=context, kind=kind) as current:
        for key, value in attributes.items():
            if value is not None:
                current.set_attribute(key, value if isinstance(value, (int, float, bool)) else str(value))
        try:
            yield current
        except Exception as exc:
            current.set_status(Status(StatusCode.ERROR, str(exc)))
            current.record_exception(exc)
            raise
