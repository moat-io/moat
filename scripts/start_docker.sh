#!/bin/bash
# The whole flow in containers from docker-compose.local.yaml: postgres, redis, the moat UI (which
# migrates and seeds the performance dataset on start), and the celery workflow worker and
# scheduler that refresh the bundle and evaluate policy. Tears down first, so every start is fresh.
#   ./scripts/start_docker.sh        # then open http://localhost:8000/workflows/
#   ./scripts/start_docker.sh logs   # follow the worker and scheduler logs
set -euo pipefail
cd "$(dirname "$0")/.."

if command -v podman-compose >/dev/null; then
  COMPOSE="podman-compose"
else
  COMPOSE="docker compose"
fi
COMPOSE="$COMPOSE -p moat_local -f docker-compose.local.yaml"

if [ "${1:-}" = "logs" ]; then
  exec $COMPOSE logs -f workflow_worker workflow_scheduler
fi

$COMPOSE down -v
$COMPOSE up -d --build

echo "Waiting for moat to migrate, seed and start..."
for _ in $(seq 1 90); do
  if curl -sf http://localhost:8000/healthz/ >/dev/null; then
    echo "moat is up: http://localhost:8000/workflows/ (workflow logs: $0 logs)"
    exit 0
  fi
  sleep 2
done
echo "moat did not start; see: $COMPOSE logs moat" >&2
exit 1
