#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ -f .env ]]; then
  set -a
  source .env
  set +a
fi

TOKEN="${TELEMETRY_AUTH_TOKEN:-cambiar-esto}"
COMPOSE=(docker compose -f docker/docker-compose.yml)

"${COMPOSE[@]}" stop worker
sleep 3
"${COMPOSE[@]}" start worker

"${COMPOSE[@]}" stop redis
sleep 5
"${COMPOSE[@]}" start redis

sleep 15
curl -fsS -H "Authorization: Bearer ${TOKEN}" http://localhost:8000/health
echo
curl -fsS -H "Authorization: Bearer ${TOKEN}" http://localhost:8000/agents
echo
"${COMPOSE[@]}" ps
