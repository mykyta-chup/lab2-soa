import json
import os
import sys
from typing import Any

MAX_RESULT_CHARS = 900

VIOLET, TEAL, ORANGE, PINK, BLUE, GRAY = 141, 36, 208, 169, 75, 245

_colored = "FORCE_COLOR" in os.environ or (sys.stdout.isatty() and "NO_COLOR" not in os.environ)


def paint(text: str, color: int, bold: bool = False) -> str:
    if not _colored:
        return text
    return f"\033[{'1;' if bold else ''}38;5;{color}m{text}\033[0m"


def prompt() -> str:
    return "\n" + paint("👤 You: ", VIOLET, bold=True)


def banner(model: str, style: str) -> None:
    print(paint("🎮 Game Library Agent", VIOLET, bold=True) + paint(f"  {model} · {style}", GRAY))


def user(text: str) -> None:
    print(prompt() + text)


def assistant(status: str, text: str) -> None:
    color = TEAL if status == "ok" else ORANGE
    print("\n" + paint("🤖 Assistant: ", color, bold=True) + text)


def summary(stats: dict[str, Any], limit: int, max_requests: int) -> None:
    print("\n" + paint("💾 Session: ", GRAY, bold=True) + paint(
        f"{stats['total_tokens']}/{limit} tokens, {stats['total_requests']}/{max_requests} requests, "
        f"{stats['llm_calls']} LLM calls", GRAY))


def confirm_prompt(name: str, args: dict[str, Any]) -> str:
    return paint(f"❓ Виконати {name}({json.dumps(args, ensure_ascii=False)})? [y/N] ", ORANGE, bold=True)


def _data_only(text: str) -> str:
    lines = text.split("\n")
    body = "\n".join(lines[1:-1]) if text.startswith("<untrusted_data") and len(lines) > 2 else text
    return body if len(body) <= MAX_RESULT_CHARS else body[:MAX_RESULT_CHARS] + "..."


def show(event: str, data: dict[str, Any]) -> None:
    if event == "usage":
        print("\n" + paint("📊 Token Usage:", BLUE, bold=True))
        print(paint(f"   Prompt: {data['prompt_tokens']}, Completion: {data['completion_tokens']}, "
                    f"Total: {data['total_tokens']}", BLUE))
        print(paint(f"   Session: {data['cumulative_tokens']}/{data['budget']} tokens, "
                    f"{data['request']}/{data['max_requests']} requests", BLUE))
    elif event == "round":
        print("\n" + paint(f"🔗 Раунд {data['round']}: виконую {data['calls']} function call(s)...",
                           PINK, bold=True))
    elif event == "tool_call":
        print("\n" + paint("🔧 Executing function: ", ORANGE, bold=True) + data["name"])
        print(paint("📝 Arguments: ", ORANGE) + data["arguments"])
    elif event == "tool_result":
        icon, label, color = (
            ("⛔", "Blocked", ORANGE) if data["blocked"]
            else ("✅", "Result", TEAL) if data["ok"] else ("❌", "Error", PINK)
        )
        print(paint(f"{icon} {label}: ", color, bold=True) + _data_only(data["text"]))
    elif event == "tainted":
        print(paint("🛡️  Підозрілі дані від ", ORANGE, bold=True)
              + f"{data['tool']}: {', '.join(data['reasons'])}. Інструменти запису закрито.")
    elif event == "injection":
        print("\n" + paint("🛡️  PROMPT INJECTION DETECTED: ", ORANGE, bold=True)
              + ", ".join(data["reasons"]))
    elif event == "token_limit":
        print("\n" + paint("⚠️  ЛІМІТ ТОКЕНІВ: ", ORANGE, bold=True) + data["reason"])
    elif event == "llm_error":
        print("\n" + paint("❌ LLM: ", PINK, bold=True) + data["error"])
