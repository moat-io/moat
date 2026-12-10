#!/bin/bash
# Tear down and start a fresh local postgres (localhost:5433) and redis (localhost:6380) from
# docker-compose.performance.yaml, separate from the shared stack's containers. Only those two: moat
# itself runs from the repo with the other scripts (scripts/start_docker.sh --performance runs it in containers).
#   ./scripts/start_local.sh
set -euo pipefail
cd "$(dirname "$0")/.."

if command -v podman-compose >/dev/null; then
  COMPOSE="podman-compose"; ENGINE="podman"
else
  COMPOSE="docker compose"; ENGINE="docker"
fi
COMPOSE="$COMPOSE -p moat_local -f docker-compose.performance.yaml"

# -v drops the data too, so every start is empty
$COMPOSE down -v
$COMPOSE up -d postgres redis

container=$($ENGINE ps -q --filter "label=com.docker.compose.project=moat_local" --filter "label=com.docker.compose.service=postgres" | head -1)
if [ -z "$container" ]; then
  container=$($ENGINE ps --format '{{.ID}} {{.Names}}' | awk '$2 ~ /^moat_local[-_]postgres/ {print $1; exit}')
fi
if [ -z "$container" ]; then
  echo "Could not find moat_local postgres container" >&2
  exit 1
fi
echo "Waiting for postgres..."
for _ in $(seq 1 60); do
  if $ENGINE exec "$container" pg_isready -U test_user -d testdb >/dev/null 2>&1; then
    echo "postgres is ready on localhost:5433, redis on localhost:6380"
    exit 0
  fi
  sleep 2
done
echo "postgres did not become ready" >&2
exit 1
