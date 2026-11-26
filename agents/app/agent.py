from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from openai import OpenAIError

from app import config, prompts
from app.guardrails.injection import InjectionDetected, InjectionGuard
from app.guardrails.tokens import TokenBudget, TokenLimitExceeded, estimate_tokens
from app.llm import LLM
from app.tools import ToolExecutor, ToolOutcome

Trace = Callable[[str, dict[str, Any]], None]


@dataclass
class AgentResult:
    status: str
    text: str
    reasons: list[str] = field(default_factory=list)
    outcomes: list[tuple[str, ToolOutcome]] = field(default_factory=list)


class Agent:
    HISTORY_MESSAGES = 6

    def __init__(
        self,
        llm: LLM,
        executor: ToolExecutor,
        budget: TokenBudget,
        guard: InjectionGuard,
        style: str = config.LLM_STYLE,
        trace: Trace | None = None,
    ) -> None:
        self.llm = llm
        self.executor = executor
        self.budget = budget
        self.guard = guard
        self.system = {"role": "system", "content": prompts.build(style, guard.canary)}
        self.history: list[dict[str, Any]] = []
        self.trace = trace or (lambda _event, _data: None)

    async def ask(self, text: str) -> AgentResult:
        outcomes: list[tuple[str, ToolOutcome]] = []
        try:
            clean = self.guard.check_input(text)
            self.budget.start_request()
            return await self._loop(clean, outcomes)
        except InjectionDetected as exc:
            self.trace("injection", {"reasons": exc.reasons})
            return AgentResult("blocked_input", "Запит відхилено захистом від prompt injection.",
                               exc.reasons)
        except TokenLimitExceeded as exc:
            self.trace("token_limit", {"reason": str(exc)})
            return AgentResult("token_limit", "Ліміт токенів вичерпано, запит зупинено.",
                               [str(exc)], outcomes)
        except OpenAIError as exc:
            self.trace("llm_error", {"error": type(exc).__name__})
            return AgentResult("llm_error", "Модель недоступна.", [type(exc).__name__], outcomes)

    async def _loop(self, text: str, outcomes: list[tuple[str, ToolOutcome]]) -> AgentResult:
        messages = [self.system, *self.history, {"role": "user", "content": text}]
        tools = self.executor.schemas()
        tainted: list[str] = []
        while True:
            max_tokens = self.budget.before_call(messages, tools)
            reply = await self.llm.complete(messages, tools, max_tokens)
            record = self.budget.after_call(
                self.llm.model,
                reply.prompt_tokens or estimate_tokens(messages) + estimate_tokens(tools),
                reply.completion_tokens or estimate_tokens(reply.text),
            )
            self.trace("usage", record | {"budget": self.budget.max_session_tokens,
                                          "max_requests": self.budget.max_requests})
            if not reply.tool_calls:
                answer = self.guard.check_output(reply.text)
                self.history += [
                    {"role": "user", "content": text},
                    {"role": "assistant", "content": answer},
                ]
                self.history = self.history[-self.HISTORY_MESSAGES:]
                return AgentResult("ok", answer, sorted(set(tainted)), outcomes)

            messages.append(
                {
                    "role": "assistant",
                    "content": reply.text,
                    "tool_calls": [
                        {
                            "id": call.id,
                            "type": "function",
                            "function": {"name": call.name, "arguments": call.arguments},
                        }
                        | ({"extra_content": call.extra_content} if call.extra_content else {})
                        for call in reply.tool_calls
                    ],
                }
            )
            self.trace("round", {"round": self.budget.rounds, "calls": len(reply.tool_calls)})
            for call in reply.tool_calls:
                self.trace("tool_call", {"name": call.name, "arguments": call.arguments})
                outcome = await self.executor.execute(
                    call.name, call.arguments, writes_allowed=not tainted
                )
                outcomes.append((call.name, outcome))
                wrapped = self.guard.wrap_untrusted(call.name, outcome.data)
                if wrapped.reasons:
                    tainted += wrapped.reasons
                    self.trace("tainted", {"tool": call.name, "reasons": wrapped.reasons})
                self.trace("tool_result", {"name": call.name, "ok": outcome.ok,
                                           "blocked": outcome.blocked, "text": wrapped.text})
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": call.id,
                        "content": wrapped.text,
                    }
                )
