import base64
import hashlib
import os
import secrets
import socket
import threading
import time
from typing import Any
from urllib.parse import urlencode

import httpx
import jwt
from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from pydantic import BaseModel

from common.observability import setup_observability
from common.security import OIDC_INTERNAL_URL, OIDC_ISSUER, current_claims, token_scopes, verify_token

SERVICE = os.getenv("SERVICE_NAME", "auth-service")
INSTANCE = socket.gethostname()

AUTHORIZE_URL = f"{OIDC_ISSUER}/protocol/openid-connect/auth"
LOGOUT_URL = f"{OIDC_ISSUER}/protocol/openid-connect/logout"
TOKEN_URL = f"{OIDC_INTERNAL_URL}/protocol/openid-connect/token"
CLIENT_ID = os.getenv("OIDC_CLIENT_ID", "game-library-web")
CLIENT_SECRET = os.getenv("OIDC_CLIENT_SECRET", "game-library-web-secret")
REDIRECT_URI = os.getenv("OIDC_REDIRECT_URI", "http://localhost:8000/auth/callback")
DEFAULT_SCOPES = os.getenv("OIDC_SCOPES", "openid library:read library:write ratings:read analytics:read")
LOGIN_TTL_SECONDS = 300

app = FastAPI(title="Auth Service", version="2.0.0")
setup_observability(app, SERVICE)

_pending: dict[str, dict[str, Any]] = {}
_pending_lock = threading.Lock()


class ContributeIn(BaseModel):
    text: str


class RefreshIn(BaseModel):
    refresh_token: str


def instance_payload(**extra: Any) -> dict[str, Any]:
    return {"service": SERVICE, "instance": INSTANCE, **extra}


def _pkce_pair() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(64)
    digest = hashlib.sha256(verifier.encode()).digest()
    return verifier, base64.urlsafe_b64encode(digest).rstrip(b"=").decode()


def _take_pending(state: str) -> dict[str, Any]:
    now = time.time()
    with _pending_lock:
        for key in [k for k, v in _pending.items() if now - v["created"] > LOGIN_TTL_SECONDS]:
            del _pending[key]
        login = _pending.pop(state, None)
    if login is None:
        raise HTTPException(status_code=400, detail="Unknown or expired state, start the login again")
    return login


def _token_request(data: dict[str, str]) -> dict[str, Any]:
    try:
        response = httpx.post(TOKEN_URL, data=data, auth=(CLIENT_ID, CLIENT_SECRET), timeout=8)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=503, detail=f"Keycloak is unavailable: {exc!r}")
    body = response.json()
    if response.status_code != 200:
        raise HTTPException(status_code=401, detail=body.get("error_description") or body.get("error"))
    return body


def _session(tokens: dict[str, Any], nonce: str | None = None) -> dict[str, Any]:
    claims = verify_token(tokens["access_token"])
    if nonce is not None:
        id_claims = jwt.decode(tokens["id_token"], options={"verify_signature": False})
        if id_claims.get("nonce") != nonce:
            raise HTTPException(status_code=401, detail="ID token nonce mismatch")
    return instance_payload(
        token_type=tokens["token_type"],
        access_token=tokens["access_token"],
        expires_in=tokens["expires_in"],
        refresh_token=tokens.get("refresh_token"),
        scope=" ".join(sorted(token_scopes(claims))),
        user=_user(claims),
    )


def _user(claims: dict[str, Any]) -> dict[str, Any]:
    return {
        "sub": claims["sub"],
        "username": claims.get("preferred_username"),
        "email": claims.get("email"),
        "roles": claims.get("roles", []),
        "scopes": sorted(token_scopes(claims)),
        "client": claims.get("azp"),
    }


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
    return instance_payload(message="User Management context (Keycloak OAuth2 client)")


@app.post("/contribute")
def contribute(body: ContributeIn):
    note = f"{SERVICE}@{INSTANCE}"
    return instance_payload(text=f"{body.text} -> {note}", protocol="HTTP", appended=note)


@app.get("/auth/login")
def login(scope: str = DEFAULT_SCOPES):
    if "openid" not in scope.split():
        scope = f"openid {scope}"
    state = secrets.token_urlsafe(24)
    nonce = secrets.token_urlsafe(24)
    verifier, challenge = _pkce_pair()
    with _pending_lock:
        _pending[state] = {"verifier": verifier, "nonce": nonce, "created": time.time()}
    query = urlencode({
        "client_id": CLIENT_ID,
        "response_type": "code",
        "redirect_uri": REDIRECT_URI,
        "scope": scope,
        "state": state,
        "nonce": nonce,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
    })
    return RedirectResponse(f"{AUTHORIZE_URL}?{query}", status_code=302)


@app.get("/auth/callback")
def callback(state: str, code: str | None = None, error: str | None = None,
             error_description: str | None = None):
    login = _take_pending(state)
    if error:
        raise HTTPException(status_code=401, detail=error_description or error)
    if not code:
        raise HTTPException(status_code=400, detail="Missing authorization code")
    tokens = _token_request({
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": REDIRECT_URI,
        "code_verifier": login["verifier"],
    })
    return _session(tokens, login["nonce"])


@app.post("/auth/refresh")
def refresh(body: RefreshIn):
    return _session(_token_request({"grant_type": "refresh_token", "refresh_token": body.refresh_token}))


@app.get("/auth/me")
def me(claims: dict[str, Any] = Depends(current_claims)):
    return instance_payload(**_user(claims), expires_at=claims["exp"])


@app.get("/auth/logout")
def logout():
    query = urlencode({"client_id": CLIENT_ID, "post_logout_redirect_uri": "http://localhost:8000/"})
    return RedirectResponse(f"{LOGOUT_URL}?{query}", status_code=302)
