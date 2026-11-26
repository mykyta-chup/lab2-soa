import asyncio
import os
from typing import Annotated, Any

from a2a.helpers import get_data_parts, new_data_part, new_task_from_user_message, new_text_part
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.tasks import TaskUpdater
from a2a.types import AgentSkill, Part
from pydantic import Field, ValidationError

from app import config
from app.a2a_common import agent_card, build_app, ints, log
from app.agent import Agent
from app.events import UUID, LibraryEvent
from app.guardrails.injection import InjectionGuard
from app.guardrails.tokens import TokenBudget
from app.llm import LLM, OpenAICompatibleLLM
from app.rest_client import ApiError, GameLibraryClient
from app.tools import Args, NoArgs, Tool, ToolExecutor

PORT = int(os.getenv("SERVICE_PORT", "9002"))
PUBLIC_URL = os.getenv("PUBLIC_URL", f"http://127.0.0.1:{PORT}/")
WAIT_SECONDS = float(os.getenv("CONSUMER_WAIT_SECONDS", "10"))


class MessageArgs(Args):
    message_id: str = Field(pattern=UUID, description="message_id of the event")


class SagaIdArgs(Args):
    saga_id: str = Field(pattern=UUID, description="saga_id of the event")


class UserArgs(Args):
    user_id: Annotated[int, Field(ge=1)] = Field(description="user_id of the event")


async def _find_event(c: GameLibraryClient, a: MessageArgs) -> dict[str, Any]:
    items = (await c.analytics_inbox())["items"]
    found = next((i for i in items if i["message_id"] == a.message_id), None)
    return {"processed": found is not None, "inbox": found}


async def _find_completion(c: GameLibraryClient, a: SagaIdArgs) -> dict[str, Any]:
    items = (await c.analytics_completions())["items"]
    found = next((i for i in items if i["saga_id"] == a.saga_id), None)
    saga = (await c.get_saga(a.saga_id))["saga"]
    return {"completion": found, "saga_state": saga["state"], "reason": saga["reason"]}


async def _user_activity(c: GameLibraryClient, a: UserArgs) -> dict[str, Any]:
    items = [i for i in (await c.analytics_events())["items"] if i["user_id"] == a.user_id]
    by_event: dict[str, int] = {}
    for item in items:
        by_event[item["event_type"]] = by_event.get(item["event_type"], 0) + 1
    last = [{k: i[k] for k in ("event_type", "title", "status", "hours_played", "rating")}
            for i in items[-3:]]
    return {"user_id": a.user_id, "total": len(items), "by_event": by_event, "last": last}


async def _stats(c: GameLibraryClient, a: NoArgs) -> dict[str, Any]:
    return await c.analytics_stats()


ANALYTICS_TOOLS = [
    Tool("find_event", "Check that analytics-service processed the event (its inbox).",
         MessageArgs, "read", _find_event),
    Tool("find_completion", "Completion record and saga state of a finished game.",
         SagaIdArgs, "read", _find_completion),
    Tool("get_user_activity", "Number of events of the user by type and the last three events.",
         UserArgs, "read", _user_activity),
    Tool("get_stats", "Number of processed events by type for all users.", NoArgs, "read", _stats),
]


class ConsumerExecutor(AgentExecutor):
    def __init__(self, llm: LLM, client: GameLibraryClient) -> None:
        self.llm = llm
        self.client = client

    async def _wait_processed(self, event: LibraryEvent) -> bool:
        for _ in range(max(1, int(WAIT_SECONDS / 0.5))):
            if event.message_id:
                items = (await self.client.analytics_inbox())["items"]
                if any(i["message_id"] == event.message_id for i in items):
                    return True
            if event.saga_id:
                saga = (await self.client.get_saga(event.saga_id))["saga"]
                if saga["state"] in ("COMPLETED", "COMPENSATED"):
                    return saga["state"] == "COMPLETED"
            await asyncio.sleep(0.5)
        return False

    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        task = context.current_task
        if task is None:
            task = new_task_from_user_message(context.message)
            await event_queue.enqueue_event(task)
        updater = TaskUpdater(event_queue, task.id, task.context_id)

        data = [ints(d) for d in get_data_parts(context.message.parts)]
        try:
            if len(data) != 1 or len(context.message.parts) != 1:
                raise ValueError("exactly one data part with an event is expected")
            event = LibraryEvent.model_validate(data[0])
        except (ValidationError, ValueError) as exc:
            reason = (
                "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())
                if isinstance(exc, ValidationError) else str(exc)
            )
            log(f"[consumer-agent] task {task.id} REJECTED: {reason}")
            await updater.reject(updater.new_agent_message([Part(text=f"Invalid event: {reason}")]))
            return

        await updater.start_work()
        log(f"[consumer-agent] task {task.id}: {event.event} '{event.title}' "
            f"message_id={event.message_id} saga_id={event.saga_id}")
        try:
            processed = await self._wait_processed(event)
        except ApiError as exc:
            await updater.failed(updater.new_agent_message([Part(text=f"Analytics is unavailable: {exc.detail}")]))
            return

        agent = Agent(
            self.llm,
            ToolExecutor(self.client, ANALYTICS_TOOLS),
            TokenBudget(log_path=f"{config.LOG_DIR}/consumer_tokens.json"),
            InjectionGuard(log_path=f"{config.LOG_DIR}/consumer_injection.jsonl"),
            style="consumer",
        )
        result = await agent.ask(f"Event: {event.model_dump_json(exclude_none=True)}")
        if result.status == "llm_error":
            log(f"[consumer-agent] task {task.id} LLM error: {result.reasons}")
            await updater.failed(updater.new_agent_message([Part(text="LLM is unavailable")]))
            return
        for name, outcome in result.outcomes:
            log(f"[consumer-agent]   tool {name}({outcome.args}) -> {'ok' if outcome.ok else outcome.data}")
        await updater.add_artifact(
            [
                new_text_part(result.text),
                new_data_part(
                    {
                        "processed": processed,
                        "event": event.event,
                        "message_id": event.message_id,
                        "saga_id": event.saga_id,
                        "tools": [name for name, _ in result.outcomes],
                        "tokens": agent.budget.session_tokens,
                    }
                ),
            ],
            name="analytics-report",
        )
        await (updater.complete() if result.status == "ok" else updater.failed())
        log(f"[consumer-agent] task {task.id} done: processed={processed}, "
            f"{agent.budget.session_tokens} tokens")

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        await TaskUpdater(event_queue, context.task_id, context.context_id).cancel()


CARD = agent_card(
    "Game Analytics Consumer Agent",
    "Accepts library domain events, checks their processing by analytics-service and reports on them.",
    PUBLIC_URL,
    [
        AgentSkill(
            id="analyze_library_event",
            name="Analyze library event",
            description="Verifies that a library event was consumed and returns an analytics report. "
                        "Input: one data part with the event.",
            tags=["analytics", "events", "consumer"],
            examples=['{"event": "library.game-added", "message_id": "...", "user_id": 1, "item_id": 5, '
                      '"title": "Hades", "status": "Planned"}'],
            input_modes=["application/json"],
            output_modes=["text/plain", "application/json"],
        )
    ],
)


def create_app(llm: LLM | None = None, client: GameLibraryClient | None = None):
    return build_app(CARD, ConsumerExecutor(llm or OpenAICompatibleLLM(), client or GameLibraryClient()))
