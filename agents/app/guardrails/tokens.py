import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app import config


class TokenLimitExceeded(Exception):
    pass


def estimate_tokens(payload: Any) -> int:
    text = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False)
    return max(1, len(text) // 3)


def truncate(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    return text[:limit] + f"... [truncated {len(text) - limit} chars]"


class TokenBudget:
    def __init__(
        self,
        max_session_tokens: int = config.MAX_SESSION_TOKENS,
        max_request_tokens: int = config.MAX_REQUEST_TOKENS,
        max_completion_tokens: int = config.MAX_COMPLETION_TOKENS,
        max_requests: int = config.MAX_SESSION_REQUESTS,
        max_tool_rounds: int = config.MAX_TOOL_ROUNDS,
        log_path: str | Path | None = None,
    ) -> None:
        self.max_session_tokens = max_session_tokens
        self.max_request_tokens = max_request_tokens
        self.max_completion_tokens = max_completion_tokens
        self.max_requests = max_requests
        self.max_tool_rounds = max_tool_rounds
        self.log_path = Path(log_path) if log_path else None
        self.started_at = time.time()
        self.session_tokens = 0
        self.requests = 0
        self.request_tokens = 0
        self.rounds = 0
        self.calls: list[dict[str, Any]] = []
        self.blocked: list[str] = []

    def start_request(self) -> None:
        if self.requests >= self.max_requests:
            self._block(f"session request limit reached ({self.requests}/{self.max_requests})")
        if self.session_tokens >= self.max_session_tokens:
            self._block(
                f"session token limit reached ({self.session_tokens}/{self.max_session_tokens})"
            )
        self.requests += 1
        self.request_tokens = 0
        self.rounds = 0

    def before_call(self, messages: list[dict[str, Any]], tools: list[dict[str, Any]]) -> int:
        self.rounds += 1
        if self.rounds > self.max_tool_rounds:
            self._block(f"tool round limit reached ({self.max_tool_rounds})")
        prompt = estimate_tokens(messages) + estimate_tokens(tools)
        left = min(
            self.max_session_tokens - self.session_tokens,
            self.max_request_tokens - self.request_tokens,
        )
        if left - prompt < 64:
            self._block(
                f"estimated prompt ~{prompt} tokens does not fit the remaining budget of {left} "
                f"(session {self.session_tokens}/{self.max_session_tokens}, "
                f"request {self.request_tokens}/{self.max_request_tokens})"
            )
        return min(self.max_completion_tokens, left - prompt)

    def after_call(self, model: str, prompt_tokens: int, completion_tokens: int) -> dict[str, Any]:
        total = prompt_tokens + completion_tokens
        self.session_tokens += total
        self.request_tokens += total
        record = {
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "request": self.requests,
            "round": self.rounds,
            "model": model,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": total,
            "cumulative_tokens": self.session_tokens,
        }
        self.calls.append(record)
        self.save()
        return record

    def _block(self, reason: str) -> None:
        self.blocked.append(reason)
        self.save()
        raise TokenLimitExceeded(reason)

    def stats(self) -> dict[str, Any]:
        return {
            "session_duration_seconds": round(time.time() - self.started_at, 1),
            "total_tokens": self.session_tokens,
            "tokens_remaining": self.max_session_tokens - self.session_tokens,
            "total_requests": self.requests,
            "requests_remaining": self.max_requests - self.requests,
            "llm_calls": len(self.calls),
            "average_tokens_per_request": round(self.session_tokens / max(1, self.requests), 1),
            "blocked": self.blocked,
        }

    def save(self) -> None:
        if self.log_path is None:
            return
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.log_path.write_text(
            json.dumps({"stats": self.stats(), "calls": self.calls}, ensure_ascii=False, indent=2)
        )
