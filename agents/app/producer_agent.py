import os

from a2a.helpers import get_text_parts, new_data_part, new_task_from_user_message, new_text_part
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.tasks import TaskUpdater
from a2a.types import AgentSkill, Part

from app import config
from app.a2a_common import agent_card, build_app, discover, log, send, task_view
from app.agent import Agent
from app.events import LibraryEvent, from_tool_result
from app.guardrails.injection import InjectionGuard
from app.guardrails.tokens import TokenBudget
from app.llm import LLM, OpenAICompatibleLLM
from app.rest_client import GameLibraryClient
from app.tools import LIBRARY_TOOLS, ToolExecutor

PORT = int(os.getenv("SERVICE_PORT", "9001"))
PUBLIC_URL = os.getenv("PUBLIC_URL", f"http://127.0.0.1:{PORT}/")
CONSUMER_SERVICE = os.getenv("CONSUMER_SERVICE", "consumer-agent")
CONSUMER_URL = os.getenv("CONSUMER_URL", "http://127.0.0.1:9002")

PRODUCER_TOOLS = [tool for tool in LIBRARY_TOOLS if tool.kind != "destructive"]


class ProducerExecutor(AgentExecutor):
    def __init__(self, llm: LLM, client: GameLibraryClient) -> None:
        self.llm = llm
        self.client = client

    async def _notify(self, event: LibraryEvent) -> dict:
        try:
            base = await discover(CONSUMER_SERVICE, CONSUMER_URL)
            task = await send(base, [new_data_part(event.model_dump())])
        except Exception as exc:
            log(f"[producer-agent] consumer is unavailable: {exc!r}")
            return {"event": event.event, "state": "CONSUMER_UNAVAILABLE"}
        view = task_view(task)
        log(f"[producer-agent] A2A -> consumer task {task.id}: {view['state']}")
        return {"event": event.event, "title": event.title, **view}

    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        task = context.current_task
        if task is None:
            task = new_task_from_user_message(context.message)
            await event_queue.enqueue_event(task)
        updater = TaskUpdater(event_queue, task.id, task.context_id)

        text = "\n".join(get_text_parts(context.message.parts))
        log(f"[producer-agent] task {task.id}: {text[:120]!r}")
        agent = Agent(
            self.llm,
            ToolExecutor(self.client, PRODUCER_TOOLS),
            TokenBudget(log_path=f"{config.LOG_DIR}/producer_tokens.json"),
            InjectionGuard(log_path=f"{config.LOG_DIR}/producer_injection.jsonl"),
        )
        await updater.start_work()
        result = await agent.ask(text)
        if result.status == "llm_error":
            log(f"[producer-agent] task {task.id} LLM error: {result.reasons}")
            if not result.outcomes:
                await updater.failed(updater.new_agent_message([Part(text="LLM is unavailable")]))
                return
        if result.status == "blocked_input":
            log(f"[producer-agent] task {task.id} REJECTED: {result.reasons}")
            await updater.reject(
                updater.new_agent_message([Part(text=f"{result.text} {result.reasons}")])
            )
            return

        events: list[LibraryEvent] = []
        for name, outcome in result.outcomes:
            log(f"[producer-agent]   tool {name}({outcome.args}) -> {'ok' if outcome.ok else outcome.data}")
            event = from_tool_result(name, outcome.data) if outcome.ok else None
            if event:
                events.append(event)
        reports = [await self._notify(event) for event in events]
        await updater.add_artifact(
            [
                new_text_part(result.text),
                new_data_part(
                    {
                        "events_sent": len(events),
                        "consumer_reports": reports,
                        "tokens": agent.budget.session_tokens,
                    }
                ),
            ],
            name="producer-result",
        )
        await (updater.complete() if result.status == "ok" else updater.failed())
        log(f"[producer-agent] task {task.id} done: {len(events)} events, "
            f"{agent.budget.session_tokens} tokens")

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        await TaskUpdater(event_queue, context.task_id, context.context_id).cancel()


def _skill(skill_id: str, name: str, description: str, tags: list[str], example: str) -> AgentSkill:
    return AgentSkill(id=skill_id, name=name, description=description, tags=tags, examples=[example])


CARD = agent_card(
    "Game Library Producer Agent",
    "Manages the game library in natural language. Every change is published as a domain event "
    "through the outbox of library-service and reported to the analytics agent.",
    PUBLIC_URL,
    [
        _skill("add_game", "Add game", "Adds a catalog game; produces library.game-added.",
               ["library", "producer"], "Додай Hades до моєї бібліотеки"),
        _skill("update_progress", "Update progress",
               "Changes status or hours; produces library.progress-updated.",
               ["library", "producer"], "Онови прогрес Hades на 25 годин"),
        _skill("complete_game", "Complete game",
               "Starts the completion saga; produces library.game-completed.",
               ["library", "producer", "saga"], "Заверши Hades з оцінкою 9"),
        _skill("browse", "Browse", "Searches the catalog and shows the library; produces no events.",
               ["library", "read"], "Покажи мою бібліотеку"),
    ],
)


def create_app(llm: LLM | None = None, client: GameLibraryClient | None = None):
    return build_app(CARD, ProducerExecutor(llm or OpenAICompatibleLLM(), client or GameLibraryClient()))
