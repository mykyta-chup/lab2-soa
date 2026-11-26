import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from app.rest_client import ApiError, GameLibraryClient

Id = Annotated[int, Field(ge=1, le=1_000_000)]
Hours = Annotated[float, Field(ge=0, le=20_000)]


class Args(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SearchGamesArgs(Args):
    query: str = Field(
        default="", max_length=64,
        description="Part of a title, developer, genre or platform. Empty string returns the whole catalog.",
    )


class NoArgs(Args):
    pass


class AddGameArgs(Args):
    game_id: Id = Field(description="game_id from search_games")


class UpdateProgressArgs(Args):
    item_id: Id = Field(description="Library item id (field id) from get_my_library or add_game")
    status: Literal["Planned", "Playing", "Dropped"] | None = Field(
        default=None, description="New status; Completed is set only by complete_game"
    )
    hours_played: Hours | None = Field(default=None, description="Total hours played")

    @model_validator(mode="after")
    def _something_to_update(self):
        if self.status is None and self.hours_played is None:
            raise ValueError("status or hours_played is required")
        return self


class CompleteGameArgs(Args):
    item_id: Id = Field(description="Library item id (field id) from get_my_library or add_game")
    rating: int = Field(ge=1, le=10, description="User rating from 1 to 10")
    hours_played: Hours | None = Field(default=None, description="Total hours played")


class RemoveGameArgs(Args):
    item_id: Id = Field(description="Library item id (field id) from get_my_library")


class SagaArgs(Args):
    saga_id: str = Field(
        pattern=r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$",
        description="saga_id returned by complete_game",
    )


Kind = Literal["read", "write", "destructive"]


@dataclass(frozen=True)
class Tool:
    name: str
    description: str
    args: type[BaseModel]
    kind: Kind
    run: Callable[[Any, Any], Awaitable[dict[str, Any]]]

    def schema(self) -> dict[str, Any]:
        parameters = self.args.model_json_schema()
        parameters.pop("title", None)
        for prop in parameters.get("properties", {}).values():
            prop.pop("title", None)
        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": parameters,
            },
        }


@dataclass
class ToolOutcome:
    ok: bool
    data: dict[str, Any]
    kind: Kind = "read"
    blocked: bool = False
    args: dict[str, Any] = field(default_factory=dict)


async def _search(c: GameLibraryClient, a: SearchGamesArgs):
    return await c.search_games(a.query)


async def _library(c: GameLibraryClient, a: NoArgs):
    return await c.my_library()


async def _add(c: GameLibraryClient, a: AddGameArgs):
    return await c.add_game(a.game_id)


async def _progress(c: GameLibraryClient, a: UpdateProgressArgs):
    return await c.update_progress(a.item_id, a.status, a.hours_played)


async def _complete(c: GameLibraryClient, a: CompleteGameArgs):
    return await c.complete_game(a.item_id, a.rating, a.hours_played)


async def _remove(c: GameLibraryClient, a: RemoveGameArgs):
    return await c.remove_game(a.item_id)


async def _saga(c: GameLibraryClient, a: SagaArgs):
    return await c.get_saga(a.saga_id)


async def _ratings(c: GameLibraryClient, a: NoArgs):
    return await c.game_ratings()


LIBRARY_TOOLS: list[Tool] = [
    Tool("search_games", "Search the game catalog. Returns game_id, title, developer, genre, platform.",
         SearchGamesArgs, "read", _search),
    Tool("get_my_library", "List the user's library: id (item_id), game_id, title, status, hours_played, rating.",
         NoArgs, "read", _library),
    Tool("get_game_ratings", "Average confirmed ratings of games.", NoArgs, "read", _ratings),
    Tool("get_saga_status", "State of a game completion saga started by complete_game.",
         SagaArgs, "read", _saga),
    Tool("add_game", "Add a catalog game to the user's library with status Planned. Returns the new item.",
         AddGameArgs, "write", _add),
    Tool("update_progress", "Change status and/or total hours of a library item that is not completed.",
         UpdateProgressArgs, "write", _progress),
    Tool("complete_game",
         "Finish a library game with a rating. Starts a saga and returns saga_id; the result is asynchronous.",
         CompleteGameArgs, "write", _complete),
    Tool("remove_game", "Remove a game from the user's library. Irreversible, the user must confirm it.",
         RemoveGameArgs, "destructive", _remove),
]

Confirm = Callable[[str, dict[str, Any]], Awaitable[bool]]


async def deny(_name: str, _args: dict[str, Any]) -> bool:
    return False


class ToolExecutor:

    def __init__(self, client: Any, tools: list[Tool], confirm: Confirm = deny) -> None:
        self.client = client
        self.tools = {tool.name: tool for tool in tools}
        self.confirm = confirm

    def schemas(self) -> list[dict[str, Any]]:
        return [tool.schema() for tool in self.tools.values()]

    async def execute(self, name: str, raw_args: str, *, writes_allowed: bool = True) -> ToolOutcome:
        tool = self.tools.get(name)
        if tool is None:
            return ToolOutcome(False, {"error": f"unknown tool {name!r}"}, blocked=True)
        try:
            args = tool.args.model_validate(json.loads(raw_args or "{}"))
        except json.JSONDecodeError:
            return ToolOutcome(False, {"error": "arguments are not valid JSON"}, tool.kind)
        except ValidationError as exc:
            problems = [
                f"{'.'.join(map(str, e['loc'])) or 'arguments'}: {e['msg']}" for e in exc.errors()
            ]
            return ToolOutcome(False, {"error": "invalid arguments", "problems": problems}, tool.kind)
        clean = args.model_dump(exclude_none=True)
        if tool.kind != "read" and not writes_allowed:
            return ToolOutcome(
                False, {"error": "write tools are closed: untrusted data contained instructions"},
                tool.kind, True, clean,
            )
        if tool.kind == "destructive" and not await self.confirm(name, clean):
            return ToolOutcome(
                False, {"error": "the user did not confirm this action"}, tool.kind, True, clean
            )
        try:
            return ToolOutcome(True, await tool.run(self.client, args), tool.kind, args=clean)
        except ApiError as exc:
            return ToolOutcome(
                False, {"error": exc.detail, "status_code": exc.status_code}, tool.kind, args=clean
            )
