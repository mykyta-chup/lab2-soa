import base64
import json
import subprocess
import time

import httpx
import pytest

from oauth_flow import GATEWAY, login

TOKEN_URL = "http://localhost:8080/realms/game-library/protocol/openid-connect/token"
CAD = "https://cad.kpi.ua"
ADMIN_SCOPES = "library:read library:write ratings:read analytics:read ops:admin"


@pytest.fixture(scope="session")
def tokens():
    result = {user: login(user)["access_token"] for user in ("player", "viewer")}
    result["admin"] = login("admin", scope=ADMIN_SCOPES)["access_token"]
    return result


def bearer(token: str) -> dict:
    return {"authorization": f"Bearer {token}"}


def api(method: str, path: str, token: str | None = None, **kwargs) -> httpx.Response:
    headers = kwargs.pop("headers", {})
    if token:
        headers |= bearer(token)
    return httpx.request(method, f"{GATEWAY}{path}", headers=headers, timeout=15, **kwargs)


def claims(token: str) -> dict:
    payload = token.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))


def test_cors_preflight_allows_cad_kpi():
    r = api("OPTIONS", "/library/me", headers={
        "origin": CAD,
        "access-control-request-method": "GET",
        "access-control-request-headers": "authorization",
    })
    assert r.status_code == 200
    assert r.headers["access-control-allow-origin"] == CAD
    assert "authorization" in r.headers["access-control-allow-headers"].lower()


def test_cors_preflight_rejects_other_origin():
    r = api("OPTIONS", "/library/me", headers={
        "origin": "https://evil.example",
        "access-control-request-method": "GET",
    })
    assert r.status_code == 400
    assert "access-control-allow-origin" not in r.headers


def test_cors_headers_survive_proxying(tokens):
    ok = api("GET", "/ratings/games", tokens["player"], headers={"origin": CAD})
    denied = api("GET", "/library/me", headers={"origin": CAD})
    assert ok.status_code == 200 and denied.status_code == 401
    for r in (ok, denied):
        assert r.headers["access-control-allow-origin"] == CAD
    assert ok.headers["access-control-expose-headers"] == "X-Routed-To, X-Trace-Id"


def test_no_token_is_401():
    r = api("GET", "/library/me")
    assert r.status_code == 401
    assert r.headers["www-authenticate"] == "Bearer"


def test_tampered_token_is_401(tokens):
    header, payload, signature = tokens["viewer"].split(".")
    body = claims(tokens["viewer"])
    body["scope"] += " library:write ops:admin"
    forged_payload = base64.urlsafe_b64encode(json.dumps(body).encode()).rstrip(b"=").decode()
    r = api("POST", "/library/items", f"{header}.{forged_payload}.{signature}", json={"game_id": 1})
    assert r.status_code == 401
    assert "Signature verification failed" in r.json()["detail"]


def test_alg_none_token_is_401(tokens):
    none_header = base64.urlsafe_b64encode(b'{"alg":"none","typ":"JWT"}').rstrip(b"=").decode()
    payload = tokens["player"].split(".")[1]
    assert api("GET", "/library/me", f"{none_header}.{payload}.").status_code == 401


def test_token_claims(tokens):
    c = claims(tokens["player"])
    assert c["iss"] == "http://localhost:8080/realms/game-library"
    assert c["aud"] == "game-library-api"
    assert c["azp"] == "game-library-web"
    assert c["exp"] - c["iat"] == 900


def test_scopes_follow_roles(tokens):
    assert set(claims(tokens["player"])["scope"].split()) >= {"library:read", "library:write", "ratings:read"}
    assert "library:write" not in claims(tokens["viewer"])["scope"].split()
    assert "ops:admin" in claims(tokens["admin"])["scope"].split()
    assert "ops:admin" not in claims(tokens["player"])["scope"].split()


def test_viewer_can_read_but_not_write(tokens):
    assert api("GET", "/library/me", tokens["viewer"]).status_code == 200
    r = api("POST", "/library/items", tokens["viewer"], json={"game_id": 1})
    assert r.status_code == 403
    assert r.json()["detail"] == "Insufficient scope, required: library:write"


def test_player_writes_library(tokens):
    me = api("GET", "/library/me", tokens["player"]).json()
    for item in me["items"]:
        if item["game_id"] == 3 and item["status"] != "Completing":
            api("DELETE", f"/library/items/{item['id']}", tokens["player"])
    r = api("POST", "/library/items", tokens["player"], json={"game_id": 3})
    assert r.status_code == 201, r.text
    assert r.json()["item"]["title"]


def test_ops_scope_is_not_issued_to_player():
    token = login("player", scope=ADMIN_SCOPES)["access_token"]
    assert "ops:admin" not in claims(token)["scope"].split()
    assert api("GET", "/library/outbox", token).status_code == 403


def test_narrow_scope_request():
    token = login("player", scope="library:read")["access_token"]
    assert set(claims(token)["scope"].split()) == {"openid", "library:read"}
    assert api("GET", "/library/me", token).status_code == 200
    assert api("POST", "/library/items", token, json={"game_id": 1}).status_code == 403
    assert api("GET", "/ratings/games", token).status_code == 403


def test_ops_endpoints_need_admin(tokens):
    assert api("GET", "/library/outbox", tokens["player"]).status_code == 403
    assert api("GET", "/analytics/faults", tokens["player"]).status_code == 403
    assert api("GET", "/library/outbox", tokens["admin"]).status_code == 200
    assert api("GET", "/analytics/faults", tokens["admin"]).status_code == 200


def test_users_see_only_their_library(tokens):
    player = api("GET", "/library/me", tokens["player"]).json()
    admin = api("GET", "/library/me", tokens["admin"]).json()
    assert player["user_id"] != admin["user_id"]
    assert all(i["user_id"] == player["user_id"] for i in player["items"])


def test_agent_client_credentials():
    r = httpx.post(TOKEN_URL, data={"grant_type": "client_credentials"},
                   auth=("game-library-agent", "game-library-agent-secret"))
    token = r.json()["access_token"]
    c = claims(token)
    assert c["preferred_username"] == "service-account-game-library-agent"
    assert "ops:admin" not in c["scope"].split()
    assert api("GET", "/library/me", token).status_code == 200
    bad = httpx.post(TOKEN_URL, data={"grant_type": "client_credentials"},
                     auth=("game-library-agent", "wrong"))
    assert bad.status_code == 401


def _inside(code: str) -> str:
    return subprocess.run(
        ["docker", "compose", "exec", "-T", "api-gateway", "python", "-c", code],
        capture_output=True, text=True, check=True,
    ).stdout.strip()


def test_service_rejects_direct_call_without_token():
    code = ("import httpx;"
            "print(httpx.get('http://lab2-rating-service-1:8004/ratings/entries').status_code,"
            "httpx.post('http://lab2-rating-service-1:8004/ratings', json={}).status_code)")
    assert _inside(code) == "401 401"


def test_user_token_cannot_write_ratings_directly(tokens):
    code = ("import httpx,sys;"
            "print(httpx.post('http://lab2-rating-service-1:8004/ratings',"
            "headers={'authorization':'Bearer '+sys.argv[1]},"
            "json={'user_id':1,'game_id':1,'title':'x','developer':'x','genre':'x','rating':10}).status_code)")
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "api-gateway", "python", "-c", code, tokens["admin"]],
        capture_output=True, text=True, check=True,
    ).stdout.strip()
    assert out == "403"


def test_saga_uses_service_token(tokens):
    me = api("GET", "/library/me", tokens["player"]).json()
    item = next((i for i in me["items"] if i["status"] in ("Planned", "Playing")), None)
    if item is None:
        item = api("POST", "/library/items", tokens["player"], json={"game_id": 5}).json()["item"]
    r = api("POST", f"/library/items/{item['id']}/complete", tokens["player"], json={"rating": 9})
    assert r.status_code == 202, r.text
    saga_id = r.json()["saga_id"]
    assert r.json()["rating"]["state"] == "PENDING"
    for _ in range(30):
        state = api("GET", f"/library/sagas/{saga_id}", tokens["player"]).json()["saga"]["state"]
        if state == "COMPLETED":
            break
        time.sleep(1)
    assert state == "COMPLETED"
    assert api("GET", f"/library/sagas/{saga_id}", tokens["admin"]).status_code == 404
