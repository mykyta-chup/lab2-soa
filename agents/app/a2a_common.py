import logging
import os
from typing import Any

import httpx
from a2a.client import A2ACardResolver, ClientConfig, create_client
from a2a.helpers import get_data_parts, get_text_parts, new_message
from a2a.server.agent_execution import AgentExecutor
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.routes import create_agent_card_routes, create_jsonrpc_routes
from a2a.server.tasks import InMemoryTaskStore
from a2a.types import (
    AgentCapabilities,
    AgentCard,
    AgentInterface,
    AgentSkill,
    Part,
    Role,
    SendMessageRequest,
    Task,
    TaskState,
)
from fastapi import FastAPI

CONSUL_HOST = os.getenv("CONSUL_HOST", "")
CONSUL_PORT = int(os.getenv("CONSUL_PORT", "8500"))
A2A_TIMEOUT_SECONDS = float(os.getenv("A2A_TIMEOUT_SECONDS", "300"))


def log(message: str) -> None:
    print(message, flush=True)


def agent_card(name: str, description: str, url: str, skills: list[AgentSkill]) -> AgentCard:
    return AgentCard(
        name=name,
        description=description,
        version="1.0.0",
        supported_interfaces=[
            AgentInterface(url=url, protocol_binding="JSONRPC", protocol_version="1.0")
        ],
        capabilities=AgentCapabilities(streaming=True, push_notifications=False),
        default_input_modes=["text/plain", "application/json"],
        default_output_modes=["text/plain", "application/json"],
        skills=skills,
    )


def build_app(card: AgentCard, executor: AgentExecutor) -> FastAPI:
    logging.getLogger("a2a").setLevel(logging.WARNING)
    handler = DefaultRequestHandler(
        agent_executor=executor, task_store=InMemoryTaskStore(), agent_card=card
    )
    app = FastAPI(title=card.name, docs_url=None, redoc_url=None, openapi_url=None)
    app.router.routes.extend(create_agent_card_routes(card))
    app.router.routes.extend(create_jsonrpc_routes(handler, "/"))

    @app.get("/health")
    async def health():
        return {"status": "ok", "agent": card.name}

    return app


async def discover(service_name: str, fallback: str) -> str:
    if not CONSUL_HOST:
        return fallback
    url = f"http://{CONSUL_HOST}:{CONSUL_PORT}/v1/health/service/{service_name}"
    async with httpx.AsyncClient(timeout=3) as http:
        response = await http.get(url, params={"passing": "true"})
        response.raise_for_status()
    instances = response.json()
    if not instances:
        raise LookupError(f"{service_name} is not registered in Consul")
    service = instances[0]["Service"]
    return f"http://{service['Address']}:{service['Port']}"


def ints(value: Any) -> Any:
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, dict):
        return {k: ints(v) for k, v in value.items()}
    if isinstance(value, list):
        return [ints(v) for v in value]
    return value


async def fetch_card(base_url: str) -> AgentCard:
    async with httpx.AsyncClient(timeout=10) as http:
        return await A2ACardResolver(http, base_url).get_agent_card()


async def send(base_url: str, parts: list[Part], metadata: dict[str, Any] | None = None) -> Task:
    async with httpx.AsyncClient(timeout=A2A_TIMEOUT_SECONDS) as http:
        card = await A2ACardResolver(http, base_url).get_agent_card()
        client = await create_client(
            card, client_config=ClientConfig(streaming=False, httpx_client=http)
        )
        request = SendMessageRequest(message=new_message(parts, role=Role.ROLE_USER))
        if metadata:
            request.metadata.update(metadata)
        task: Task | None = None
        async for response in client.send_message(request):
            if response.HasField("task"):
                task = response.task
    if task is None:
        raise RuntimeError("the agent did not return a task")
    return task


def task_view(task: Task) -> dict[str, Any]:
    return {
        "task_id": task.id,
        "state": TaskState.Name(task.status.state),
        "message": "\n".join(get_text_parts(task.status.message.parts)),
        "artifacts": [
            {
                "name": artifact.name,
                "text": "\n".join(get_text_parts(artifact.parts)),
                "data": [ints(d) for d in get_data_parts(artifact.parts)],
            }
            for artifact in task.artifacts
        ],
    }
