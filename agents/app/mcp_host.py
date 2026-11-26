import asyncio
import json
import os
import sys
from typing import Any

from mcp import Client, StdioServerParameters
from mcp_types import ElicitResult

from app import config, ui
from app.agent import Agent
from app.guardrails.injection import InjectionGuard
from app.guardrails.tokens import TokenBudget
from app.llm import OpenAICompatibleLLM
from app.tools import ToolOutcome


async def on_elicit(_context: Any, params: Any) -> ElicitResult:
    answer = await asyncio.to_thread(input, f"  [confirm] {params.message} [y/N] ")
    accepted = answer.strip().lower() in ("y", "yes", "т", "так")
    return ElicitResult(action="accept", content={"confirm": True}) if accepted \
        else ElicitResult(action="decline")


class McpExecutor:

    def __init__(self, client: Client, tools: list[Any]) -> None:
        self.client = client
        self.tools = {tool.name: tool for tool in tools}

    def schemas(self) -> list[dict[str, Any]]:
        return [
            {
                "type": "function",
                "function": {
                    "name": tool.name,
                    "description": tool.description or "",
                    "parameters": tool.input_schema,
                },
            }
            for tool in self.tools.values()
        ]

    async def execute(self, name: str, raw_args: str, *, writes_allowed: bool = True) -> ToolOutcome:
        tool = self.tools.get(name)
        if tool is None:
            return ToolOutcome(False, {"error": f"unknown tool {name!r}"}, blocked=True)
        read_only = bool(tool.annotations and tool.annotations.read_only_hint)
        kind = "read" if read_only else "write"
        if not read_only and not writes_allowed:
            return ToolOutcome(False, {"error": "write tools are closed"}, kind, True)
        try:
            args = json.loads(raw_args or "{}")
        except json.JSONDecodeError:
            return ToolOutcome(False, {"error": "arguments are not valid JSON"}, kind)
        result = await self.client.call_tool(name, args)
        if result.is_error:
            text = " ".join(c.text for c in result.content if c.type == "text")
            return ToolOutcome(False, {"error": text}, kind, args=args)
        return ToolOutcome(True, result.structured_content or {}, kind, args=args)


async def main() -> None:
    url = os.getenv("MCP_URL")
    server = url or StdioServerParameters(
        command=sys.executable, args=["-m", "app.mcp_server"], env=dict(os.environ)
    )
    async with Client(server, elicitation_callback=on_elicit) as client:
        tools = (await client.list_tools()).tools
        print(f"MCP server via {'Streamable HTTP' if url else 'stdio'}, "
              f"tools: {', '.join(t.name for t in tools)}")
        agent = Agent(
            OpenAICompatibleLLM(), McpExecutor(client, tools),
            TokenBudget(log_path=f"{config.LOG_DIR}/mcp_host_tokens.json"), InjectionGuard(),
            trace=ui.show,
        )
        for text in sys.argv[1:] or [input("You: ")]:
            ui.user(text)
            result = await agent.ask(text)
            ui.assistant(result.status, result.text)


if __name__ == "__main__":
    asyncio.run(main())
