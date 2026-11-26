#!/bin/sh
set -eu

case "${AGENT_ROLE}" in
  mcp) python -m app.mcp_server --http --host 0.0.0.0 --port "${SERVICE_PORT}" & ;;
  *)   uvicorn --factory "app.${AGENT_ROLE}_agent:create_app" --host 0.0.0.0 --port "${SERVICE_PORT}" & ;;
esac
pid=$!

python app/register_consul.py
wait "$pid"
