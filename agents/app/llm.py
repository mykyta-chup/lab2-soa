from dataclasses import dataclass, field
from typing import Any, Protocol

from openai import AsyncOpenAI

from app import config


@dataclass
class ToolCall:
    id: str
    name: str
    arguments: str
    extra_content: dict[str, Any] | None = None


@dataclass
class LLMReply:
    text: str
    tool_calls: list[ToolCall] = field(default_factory=list)
    prompt_tokens: int = 0
    completion_tokens: int = 0


class LLM(Protocol):
    model: str

    async def complete(
        self, messages: list[dict[str, Any]], tools: list[dict[str, Any]], max_tokens: int
    ) -> LLMReply: ...


class OpenAICompatibleLLM:
    def __init__(self, model: str = config.LLM_MODEL, style: str = config.LLM_STYLE) -> None:
        self.model = model
        self.style = style
        self._client = AsyncOpenAI(
            base_url=config.LLM_BASE_URL,
            api_key=config.LLM_API_KEY,
            timeout=config.LLM_TIMEOUT_SECONDS,
            max_retries=3,
        )

    async def complete(
        self, messages: list[dict[str, Any]], tools: list[dict[str, Any]], max_tokens: int
    ) -> LLMReply:
        response = await self._client.chat.completions.create(
            model=self.model,
            messages=messages,
            tools=tools,
            tool_choice="auto",
            max_tokens=max_tokens,
            temperature=0,
            extra_body={
                "reasoning_effort": config.LLM_REASONING_EFFORT
                if self.style == "reasoning" else config.LLM_NON_REASONING_EFFORT
            },
        )
        message = response.choices[0].message
        usage = response.usage
        return LLMReply(
            text=(message.content or "").strip(),
            tool_calls=[
                ToolCall(
                    call.id, call.function.name, call.function.arguments,
                    (call.model_extra or {}).get("extra_content"),
                )
                for call in message.tool_calls or []
            ],
            prompt_tokens=usage.prompt_tokens if usage else 0,
            completion_tokens=max(usage.completion_tokens, usage.total_tokens - usage.prompt_tokens)
            if usage else 0,
        )
