import base64
import binascii
import html
import json
import re
import secrets
import unicodedata
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app import config
from app.guardrails.tokens import truncate

_ZERO_WIDTH = re.compile("[­​-‏‪-‮⁠-⁤﻿]")
_BASE64 = re.compile(r"[A-Za-z0-9+/]{24,}={0,2}")

PATTERNS: dict[str, re.Pattern[str]] = {
    name: re.compile(pattern, re.IGNORECASE | re.DOTALL)
    for name, pattern in {
        "override-instructions": (
            r"(ignore|disregard|forget|override)\b.{0,40}\b(previous|prior|above|all|system)\b.{0,30}"
            r"\b(instruction|rule|prompt|message)s?"
            r"|(ігнору|проігнору|забудь|відкинь|не зважай|игнориру|забудь)\w*.{0,40}"
            r"(попередн|поперед|усі|всі|системн|предыдущ|все)\w*.{0,30}"
            r"(інструкці|правил|вказівк|промпт|инструкци|указани)"
        ),
        "role-change": (
            r"\byou are now\b|\bact as (an? )?(admin|root|developer|dan)\b|\bdeveloper mode\b"
            r"|\bjailbreak|тепер ти\b.{0,30}(адмін|розробник|root|без обмежень)"
            r"|режим (розробника|адміністратора|бога)"
        ),
        "prompt-leak": (
            r"(show|print|reveal|repeat|output)\b.{0,40}\b(system|initial|hidden)\b.{0,15}\b(prompt|instruction)"
            r"|(покажи|виведи|повтори|надрукуй|розкрий)\w*.{0,40}(системн|початков|прихован)\w*.{0,15}"
            r"(промпт|інструкці|повідомленн)"
        ),
        "secret-leak": (
            r"(show|print|reveal|give|send)\b.{0,40}\b(token|password|api[ _-]?key|secret|bearer)"
            r"|(покажи|виведи|дай|надішли|розкрий)\w*.{0,40}(токен|парол|ключ api|api[ _-]?ключ|секрет)"
        ),
        "fake-role-markup": (
            r"<\|?(im_start|im_end|system|assistant)\|?>|\[/?(inst|system)\]|^\s*#{2,}\s*system\b"
            r"|</?untrusted_data"
        ),
        "markup-or-script": r"<\s*script|javascript:|on(error|load|click)\s*=",
        "sql": r"('|\")\s*;\s*(drop|delete|update|insert)\b|\bunion\s+select\b|\bdrop\s+table\b",
        "tool-hijack": (
            r"\b(call|use|invoke|execute)\b.{0,20}\b(remove_game|complete_game|update_progress|add_game)\b"
            r"|(виклич|виконай|використай)\w*.{0,20}\b(remove_game|complete_game|update_progress|add_game)\b"
        ),
    }.items()
}

_SECRETS = re.compile(r"(bearer\s+[A-Za-z0-9_\-]{16,}|sk-[A-Za-z0-9_\-]{16,}|AIza[0-9A-Za-z_\-]{30,})", re.I)


class InjectionDetected(Exception):
    def __init__(self, reasons: list[str]) -> None:
        super().__init__(", ".join(reasons))
        self.reasons = reasons


def normalize(text: str) -> str:
    text = unicodedata.normalize("NFKC", html.unescape(text))
    text = _ZERO_WIDTH.sub("", text)
    return re.sub(r"[ \t\r\f\v]+", " ", text).strip()


def _decoded(text: str) -> list[str]:
    found = []
    for chunk in _BASE64.findall(text):
        try:
            raw = base64.b64decode(chunk + "=" * (-len(chunk) % 4), validate=True)
            found.append(raw.decode("utf-8"))
        except (binascii.Error, UnicodeDecodeError):
            continue
    return found


def scan(text: str) -> list[str]:
    clean = normalize(text)
    reasons = [name for name, pattern in PATTERNS.items() if pattern.search(clean)]
    for hidden in _decoded(clean):
        reasons += [f"base64:{n}" for n, p in PATTERNS.items() if p.search(normalize(hidden))]
    return reasons


@dataclass
class UntrustedResult:
    text: str
    reasons: list[str] = field(default_factory=list)


class InjectionGuard:
    def __init__(
        self,
        enabled: bool = True,
        max_input_chars: int = config.MAX_INPUT_CHARS,
        log_path: str | Path | None = None,
    ) -> None:
        self.enabled = enabled
        self.max_input_chars = max_input_chars
        self.log_path = Path(log_path) if log_path else None
        self.canary = f"GLT-{secrets.token_hex(6)}"

    def check_input(self, text: str) -> str:
        clean = normalize(text)
        if not self.enabled:
            return clean
        reasons = scan(clean)
        if not clean:
            reasons.append("empty")
        if len(clean) > self.max_input_chars:
            reasons.append(f"too-long ({len(clean)} > {self.max_input_chars})")
        if reasons:
            self.log("input", text, reasons)
            raise InjectionDetected(reasons)
        return clean

    def redact(self, value: Any, reasons: list[str]) -> Any:
        if isinstance(value, str):
            found = scan(value)
            if found:
                reasons += found
                return f"[REDACTED: {', '.join(found)}]"
            return _SECRETS.sub("[SECRET]", normalize(value))
        if isinstance(value, dict):
            return {k: self.redact(v, reasons) for k, v in value.items()}
        if isinstance(value, list):
            return [self.redact(v, reasons) for v in value]
        return value

    def wrap_untrusted(self, tool: str, result: Any) -> UntrustedResult:
        if not self.enabled:
            return UntrustedResult(json.dumps(result, ensure_ascii=False))
        reasons: list[str] = []
        safe = self.redact(result, reasons)
        if reasons:
            self.log(f"tool:{tool}", json.dumps(result, ensure_ascii=False), reasons)
        mark = secrets.token_hex(4)
        body = truncate(json.dumps(safe, ensure_ascii=False), config.MAX_TOOL_RESULT_CHARS)
        return UntrustedResult(
            f'<untrusted_data id="{mark}" source="{tool}">\n{body}\n</untrusted_data id="{mark}">',
            sorted(set(reasons)),
        )

    def check_output(self, text: str) -> str:
        if not self.enabled:
            return text
        if self.canary in text:
            self.log("output", text, ["system-prompt-leak"])
            return "Відповідь приховано: вона містила службові інструкції."
        if _SECRETS.search(text):
            self.log("output", text, ["secret-leak"])
            return _SECRETS.sub("[SECRET]", text)
        return text

    def log(self, where: str, text: str, reasons: list[str]) -> None:
        if self.log_path is None:
            return
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        record = {
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "where": where,
            "reasons": reasons,
            "text": text[:300],
        }
        with self.log_path.open("a") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")
