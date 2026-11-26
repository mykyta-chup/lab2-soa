import argparse
import asyncio

from app import config, ui
from app.agent import Agent
from app.guardrails.injection import InjectionGuard
from app.guardrails.tokens import TokenBudget
from app.llm import OpenAICompatibleLLM
from app.rest_client import GameLibraryClient
from app.tools import LIBRARY_TOOLS, ToolExecutor


async def confirm(name: str, args: dict) -> bool:
    answer = await asyncio.to_thread(input, ui.confirm_prompt(name, args))
    return answer.strip().lower() in ("y", "yes", "т", "так")


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--style", choices=["non-reasoning", "reasoning"], default=config.LLM_STYLE)
    parser.add_argument("--max-session-tokens", type=int, default=config.MAX_SESSION_TOKENS)
    parser.add_argument("requests", nargs="*")
    options = parser.parse_args()

    client = GameLibraryClient()
    budget = TokenBudget(
        max_session_tokens=options.max_session_tokens,
        log_path=f"{config.LOG_DIR}/token_usage.json",
    )
    agent = Agent(
        OpenAICompatibleLLM(style=options.style),
        ToolExecutor(client, LIBRARY_TOOLS, confirm),
        budget,
        InjectionGuard(log_path=f"{config.LOG_DIR}/injection_attempts.jsonl"),
        options.style,
        ui.show,
    )
    ui.banner(config.LLM_MODEL, options.style)
    try:
        queue = list(options.requests)
        while True:
            if options.requests:
                if not queue:
                    break
                text = queue.pop(0)
                ui.user(text)
            else:
                text = await asyncio.to_thread(input, ui.prompt())
                if text.strip().lower() in ("exit", "quit", "вихід"):
                    break
            result = await agent.ask(text)
            ui.assistant(result.status, result.text)
    except (EOFError, KeyboardInterrupt):
        pass
    finally:
        budget.save()
        ui.summary(budget.stats(), budget.max_session_tokens, budget.max_requests)
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
