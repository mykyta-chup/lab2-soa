#!/bin/sh
set -eu

until curl -fs http://localhost:5678/healthz >/dev/null; do sleep 2; done

curl -s -o /dev/null -X POST http://localhost:5678/rest/owner/setup \
  -H 'content-type: application/json' \
  -d '{"email":"ops@game-library.local","firstName":"Ops","lastName":"Team","password":"GameLibrary6!"}' || true

docker exec n8n n8n import:credentials --input=/workflows/credentials.json
docker exec n8n n8n import:workflow --input=/workflows/incident-response.json
docker exec n8n n8n update:workflow --id=IncidentResponse01 --active=true
docker restart n8n >/dev/null
until curl -fs http://localhost:5678/healthz >/dev/null; do sleep 2; done
echo "n8n is ready: http://localhost:5678 (ops@game-library.local / GameLibrary6!)"
echo "Alertmanager webhook: http://n8n:5678/webhook/alertmanager"
