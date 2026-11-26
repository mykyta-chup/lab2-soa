import os
import threading
import time
from typing import Any

import httpx
import jwt
from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

OIDC_ISSUER = os.getenv("OIDC_ISSUER", "http://localhost:8080/realms/game-library")
OIDC_INTERNAL_URL = os.getenv("OIDC_INTERNAL_URL", "http://keycloak:8080/realms/game-library")
OIDC_AUDIENCE = os.getenv("OIDC_AUDIENCE", "game-library-api")
JWKS_URL = f"{OIDC_INTERNAL_URL}/protocol/openid-connect/certs"
TOKEN_URL = f"{OIDC_INTERNAL_URL}/protocol/openid-connect/token"

_jwks = jwt.PyJWKClient(JWKS_URL, cache_keys=True, lifespan=300, timeout=5)
bearer = HTTPBearer(auto_error=False)


def _unauthorized(detail: str) -> HTTPException:
    return HTTPException(status_code=401, detail=detail, headers={"WWW-Authenticate": "Bearer"})


def verify_token(token: str) -> dict[str, Any]:
    try:
        key = _jwks.get_signing_key_from_jwt(token).key
        return jwt.decode(
            token,
            key,
            algorithms=["RS256"],
            audience=OIDC_AUDIENCE,
            issuer=OIDC_ISSUER,
            options={"require": ["exp", "iat", "iss", "sub"]},
            leeway=10,
        )
    except jwt.ExpiredSignatureError:
        raise _unauthorized("Token expired")
    except jwt.PyJWKClientConnectionError:
        raise HTTPException(status_code=503, detail="Identity provider is unavailable")
    except (jwt.InvalidTokenError, jwt.PyJWKClientError) as exc:
        raise _unauthorized(f"Invalid token: {exc}")


def current_claims(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
) -> dict[str, Any]:
    if credentials is None:
        raise _unauthorized("Missing bearer token")
    return verify_token(credentials.credentials)


def token_scopes(claims: dict[str, Any]) -> set[str]:
    return set(claims.get("scope", "").split())


def require_scope(*required: str):
    def checker(claims: dict[str, Any] = Depends(current_claims)) -> dict[str, Any]:
        missing = [scope for scope in required if scope not in token_scopes(claims)]
        if missing:
            raise HTTPException(
                status_code=403,
                detail=f"Insufficient scope, required: {' '.join(required)}",
                headers={
                    "WWW-Authenticate": f'Bearer error="insufficient_scope", scope="{" ".join(required)}"'
                },
            )
        return claims

    return checker


class ServiceToken:

    def __init__(self, client_id: str, client_secret: str, token_url: str = TOKEN_URL) -> None:
        self.client_id = client_id
        self.client_secret = client_secret
        self.token_url = token_url
        self._token: str | None = None
        self._expires_at = 0.0
        self._lock = threading.Lock()

    def get(self) -> str:
        with self._lock:
            if self._token is None or time.time() > self._expires_at - 30:
                response = httpx.post(
                    self.token_url,
                    data={"grant_type": "client_credentials"},
                    auth=(self.client_id, self.client_secret),
                    timeout=5,
                )
                response.raise_for_status()
                body = response.json()
                self._token = body["access_token"]
                self._expires_at = time.time() + int(body.get("expires_in", 60))
            return self._token

    def header(self) -> dict[str, str]:
        return {"authorization": f"Bearer {self.get()}"}
