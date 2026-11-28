from typing import Any

import os

import httpx

from app.discovery import next_url
from common.observability import get_logger
from common.security import ServiceToken

logger = get_logger("library.client")

SERVICE_TOKEN = ServiceToken(
    os.getenv("OIDC_CLIENT_ID", "library-service"),
    os.getenv("OIDC_CLIENT_SECRET", "library-service-secret"),
)


class ServiceError(Exception):
    def __init__(self, status_code: int, detail: Any) -> None:
        super().__init__(f"{status_code}: {detail}")
        self.status_code = status_code
        self.detail = detail


def call_service(
    service_name: str,
    method: str,
    path: str,
    json_body: dict | None = None,
    headers: dict | None = None,
    timeout: float = 5,
) -> dict[str, Any]:
    try:
        url = next_url(service_name)
    except LookupError:
        raise ServiceError(503, f"{service_name} is not registered in Consul")
    except Exception as exc:
        raise ServiceError(503, f"Discovery failed for {service_name}: {exc}")

    if headers is None:
        try:
            headers = SERVICE_TOKEN.header()
        except httpx.HTTPError as exc:
            raise ServiceError(503, f"Could not get a service token: {exc!r}")

    logger.info(f"{method} {service_name} -> {url}{path}",
                extra={"upstream": service_name, "upstream_url": f"{url}{path}"})
    try:
        with httpx.Client(timeout=timeout) as client:
            response = client.request(method, f"{url}{path}", json=json_body, headers=headers)
    except httpx.HTTPError as exc:
        raise ServiceError(502, f"{service_name} call failed: {exc!r}")

    try:
        payload = response.json()
    except Exception:
        payload = {"detail": response.text}
    if response.status_code >= 400:
        detail = payload.get("detail", payload) if isinstance(payload, dict) else payload
        raise ServiceError(response.status_code, detail)
    if not isinstance(payload, dict):
        raise ServiceError(502, f"Unexpected response from {service_name}")
    return payload
