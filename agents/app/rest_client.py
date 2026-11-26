from typing import Any

import httpx

from app import config


class ApiError(Exception):
    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(f"HTTP {status_code}: {detail}")
        self.status_code = status_code
        self.detail = detail


class GameLibraryClient:
    def __init__(
        self,
        base_url: str = config.GATEWAY_URL,
        client_id: str = config.AGENT_CLIENT_ID,
        client_secret: str = config.AGENT_CLIENT_SECRET,
        token_url: str = config.OIDC_TOKEN_URL,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._client_id = client_id
        self._client_secret = client_secret
        self._token_url = token_url
        self._token: str | None = None
        self._http = httpx.AsyncClient(base_url=base_url, timeout=15, transport=transport)

    async def close(self) -> None:
        await self._http.aclose()

    async def _login(self) -> None:
        response = await self._http.post(
            self._token_url,
            data={"grant_type": "client_credentials"},
            auth=(self._client_id, self._client_secret),
        )
        if response.status_code != 200:
            raise ApiError(response.status_code, "Keycloak rejected the agent credentials")
        self._token = response.json()["access_token"]

    @staticmethod
    def _body(response: httpx.Response) -> dict[str, Any]:
        try:
            body = response.json()
        except ValueError:
            body = {"detail": "Non-JSON response"}
        if response.status_code >= 400:
            detail = body.get("detail") if isinstance(body, dict) else body
            raise ApiError(response.status_code, str(detail))
        for key in ("service", "instance", "routed_to"):
            body.pop(key, None)
        return body

    async def request(
        self,
        method: str,
        path: str,
        *,
        json: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        auth: bool = False,
    ) -> dict[str, Any]:
        try:
            if auth and self._token is None:
                await self._login()
            response = await self._send(method, path, json, params, auth)
            if auth and response.status_code == 401:
                await self._login()
                response = await self._send(method, path, json, params, auth)
        except httpx.HTTPError as exc:
            raise ApiError(503, f"API Gateway is unavailable ({type(exc).__name__})") from exc
        return self._body(response)

    async def _send(self, method, path, json, params, auth) -> httpx.Response:
        headers = {"authorization": f"Bearer {self._token}"} if auth else None
        return await self._http.request(method, path, json=json, params=params, headers=headers)

    async def search_games(self, query: str = "") -> dict[str, Any]:
        return await self.request("GET", "/games", params={"q": query})

    async def get_game(self, game_id: int) -> dict[str, Any]:
        return await self.request("GET", f"/games/{game_id}")

    async def my_library(self) -> dict[str, Any]:
        return await self.request("GET", "/library/me", auth=True)

    async def add_game(self, game_id: int) -> dict[str, Any]:
        return await self.request("POST", "/library/items", json={"game_id": game_id}, auth=True)

    async def update_progress(
        self, item_id: int, status: str | None = None, hours_played: float | None = None
    ) -> dict[str, Any]:
        body = {"status": status, "hours_played": hours_played}
        return await self.request(
            "PATCH",
            f"/library/items/{item_id}",
            json={k: v for k, v in body.items() if v is not None},
            auth=True,
        )

    async def complete_game(
        self, item_id: int, rating: int, hours_played: float | None = None
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"rating": rating}
        if hours_played is not None:
            body["hours_played"] = hours_played
        return await self.request(
            "POST", f"/library/items/{item_id}/complete", json=body, auth=True
        )

    async def remove_game(self, item_id: int) -> dict[str, Any]:
        return await self.request("DELETE", f"/library/items/{item_id}", auth=True)

    async def get_saga(self, saga_id: str) -> dict[str, Any]:
        return await self.request("GET", f"/library/sagas/{saga_id}", auth=True)

    async def game_ratings(self) -> dict[str, Any]:
        return await self.request("GET", "/ratings/games", auth=True)

    async def analytics_inbox(self) -> dict[str, Any]:
        return await self.request("GET", "/analytics/inbox", auth=True)

    async def analytics_events(self) -> dict[str, Any]:
        return await self.request("GET", "/analytics/events", auth=True)

    async def analytics_stats(self) -> dict[str, Any]:
        return await self.request("GET", "/analytics/stats", auth=True)

    async def analytics_completions(self) -> dict[str, Any]:
        return await self.request("GET", "/analytics/completions", auth=True)
