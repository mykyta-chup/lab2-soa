import re
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.guardrails.injection import scan

UUID = r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$"
EVENT_BY_TOOL = {
    "add_game": "library.game-added",
    "update_progress": "library.progress-updated",
    "complete_game": "library.game-completed",
    "remove_game": "library.game-removed",
}


class LibraryEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event: Literal[
        "library.game-added", "library.progress-updated", "library.game-completed",
        "library.game-removed",
    ]
    message_id: str | None = Field(default=None, pattern=UUID)
    saga_id: str | None = Field(default=None, pattern=UUID)
    user_id: int = Field(ge=1)
    item_id: int = Field(ge=1)
    title: str = Field(min_length=1, max_length=120)
    status: str = Field(pattern=r"^[A-Za-z]{1,20}$")
    hours_played: float = Field(default=0, ge=0)
    rating: int | None = Field(default=None, ge=1, le=10)

    @field_validator("title")
    @classmethod
    def _no_instructions(cls, value: str) -> str:
        if scan(value) or re.search(r"[\r\n]", value):
            raise ValueError("title looks like an instruction")
        return value


def from_tool_result(tool: str, data: dict[str, Any]) -> LibraryEvent | None:
    event = EVENT_BY_TOOL.get(tool)
    item = data.get("item") or data.get("removed")
    if event is None or item is None:
        return None
    return LibraryEvent(
        event=event,
        message_id=data.get("outbox_message_id"),
        saga_id=data.get("saga_id"),
        user_id=item["user_id"],
        item_id=item["id"],
        title=item["title"],
        status=item["status"],
        hours_played=item["hours_played"],
        rating=item["rating"],
    )
