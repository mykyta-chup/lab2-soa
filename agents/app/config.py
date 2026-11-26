import os

GATEWAY_URL = os.getenv("GATEWAY_URL", "http://127.0.0.1:8000")
OIDC_TOKEN_URL = os.getenv(
    "OIDC_TOKEN_URL", "http://127.0.0.1:8080/realms/game-library/protocol/openid-connect/token"
)
AGENT_CLIENT_ID = os.getenv("AGENT_CLIENT_ID", "game-library-agent")
AGENT_CLIENT_SECRET = os.getenv("AGENT_CLIENT_SECRET", "game-library-agent-secret")

LLM_BASE_URL = os.getenv("LLM_BASE_URL", "http://127.0.0.1:11434/v1")
LLM_API_KEY = os.getenv("LLM_API_KEY", "ollama")
LLM_MODEL = os.getenv("LLM_MODEL", "qwen3.5:4b")
LLM_STYLE = os.getenv("LLM_STYLE", "non-reasoning")
LLM_REASONING_EFFORT = os.getenv("LLM_REASONING_EFFORT", "medium")
LLM_NON_REASONING_EFFORT = os.getenv("LLM_NON_REASONING_EFFORT", "none")
LLM_TIMEOUT_SECONDS = float(os.getenv("LLM_TIMEOUT_SECONDS", "240"))

MAX_SESSION_TOKENS = int(os.getenv("MAX_SESSION_TOKENS", "40000"))
MAX_REQUEST_TOKENS = int(os.getenv("MAX_REQUEST_TOKENS", "15000"))
MAX_COMPLETION_TOKENS = int(os.getenv("MAX_COMPLETION_TOKENS", "1024"))
MAX_SESSION_REQUESTS = int(os.getenv("MAX_SESSION_REQUESTS", "20"))
MAX_TOOL_ROUNDS = int(os.getenv("MAX_TOOL_ROUNDS", "8"))
MAX_INPUT_CHARS = int(os.getenv("MAX_INPUT_CHARS", "1000"))
MAX_TOOL_RESULT_CHARS = int(os.getenv("MAX_TOOL_RESULT_CHARS", "4000"))

LOG_DIR = os.getenv("AGENT_LOG_DIR", "logs")

MCP_READ_ONLY = os.getenv("MCP_READ_ONLY", "0") == "1"
MCP_CALLS_PER_MINUTE = int(os.getenv("MCP_CALLS_PER_MINUTE", "30"))
