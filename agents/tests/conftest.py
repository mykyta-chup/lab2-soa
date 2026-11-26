import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
os.environ.setdefault("AGENT_LOG_DIR", "/tmp/game-library-agent-tests")
os.environ["CONSUMER_WAIT_SECONDS"] = "1"

import httpx
import pytest

from app.llm import LLMReply, ToolCall
from app.rest_client import GameLibraryClient

UUID_1 = "11111111-1111-1111-1111-111111111111"


class FakeGateway:

    def __init__(self) -> None:
        self.items: list[dict] = []
        self.log: list[str] = []
        self.description = "Roguelike about escaping the Underworld."

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path, method = request.url.path, request.method
        self.log.append(f"{method} {path}")
        if path.endswith("/protocol/openid-connect/token"):
            return httpx.Response(200, json={"access_token": "secret-token", "expires_in": 900})
        body = json.loads(request.content or b"{}")
        if path == "/games":
            return httpx.Response(200, json={"items": [self.game()]})
        if path == "/library/me":
            return httpx.Response(200, json={"user_id": 1, "items": self.items})
        if path == "/library/items" and method == "POST":
            if body["game_id"] != 2:
                return httpx.Response(404, json={"detail": "Game not found"})
            item = {"id": 7, "user_id": 1, "game_id": 2, "title": "Hades", "status": "Planned",
                    "hours_played": 0.0, "rating": None}
            self.items.append(item)
            return httpx.Response(201, json={"item": item, "outbox_message_id": UUID_1})
        if path == "/library/items/7" and method == "PATCH":
            self.items[0].update(body)
            return httpx.Response(200, json={"item": self.items[0], "outbox_message_id": UUID_1})
        if path == "/library/items/7" and method == "DELETE":
            return httpx.Response(200, json={"removed": self.items.pop()})
        if path == "/analytics/inbox":
            return httpx.Response(200, json={"items": [{"message_id": UUID_1, "event_type": "library.game-added"}]})
        if path == "/analytics/events":
            return httpx.Response(200, json={"items": [
                {"user_id": 1, "event_type": "library.game-added", "title": "Hades",
                 "status": "Planned", "hours_played": 0.0, "rating": None}]})
        return httpx.Response(404, json={"detail": f"no route {method} {path}"})

    def game(self) -> dict:
        return {"game_id": 2, "title": "Hades", "genre": "Roguelike", "description": self.description}


class ScriptedLLM:

    model = "scripted"

    def __init__(self, *replies, tokens: int = 100) -> None:
        self.replies = list(replies)
        self.tokens = tokens
        self.seen: list[list[dict]] = []

    async def complete(self, messages, tools, max_tokens):
        self.seen.append([dict(m) for m in messages])
        reply = self.replies.pop(0)
        if isinstance(reply, str):
            return LLMReply(reply, [], self.tokens, 10)
        calls = [ToolCall(f"c{i}", name, json.dumps(args)) for i, (name, args) in enumerate(reply)]
        return LLMReply("", calls, self.tokens, 10)


@pytest.fixture
def gateway():
    return FakeGateway()


@pytest.fixture
def client(gateway):
    return GameLibraryClient(base_url="http://gateway", transport=httpx.MockTransport(gateway))
