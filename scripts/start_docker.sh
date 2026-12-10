#!/bin/bash
# The whole flow in containers: postgres, redis, the moat UI (which migrates and seeds on start), and
# the celery workflow worker and scheduler that refresh the bundle and evaluate policy.
#   ./scripts/start_docker.sh                   # docker-compose.yaml, small seed, http://localhost:8001/workflows/
#   ./scripts/start_docker.sh --performance     # docker-compose.performance.yaml, torn down and fresh,
#                                               # 1,244 users / 12,245 tables, http://localhost:8000/workflows/
#   ./scripts/start_docker.sh [--performance] logs   # follow the worker and scheduler logs
set -euo pipefail
cd "$(dirname "$0")/.."

if command -v podman-compose >/dev/null; then
  COMPOSE="podman-compose"
else
  COMPOSE="docker compose"
fi

mode=""
if [ "${1:-}" = "--performance" ]; then
  mode="--performance "
  shift
  COMPOSE="$COMPOSE -p moat_local -f docker-compose.performance.yaml"
  services=(moat workflow_worker workflow_scheduler)
  port=8000
else
  # only moat's part of the shared dev stack, which also runs trino, keycloak and others
  COMPOSE="$COMPOSE -f docker-compose.yaml"
  services=(moat moat_workflow_worker moat_workflow_scheduler mock_api)
  port=8001
fi

if [ "${1:-}" = "logs" ]; then
  exec $COMPOSE logs -f "${services[@]:1:2}"
fi

if [ -n "$mode" ]; then
  $COMPOSE down -v
fi
$COMPOSE up -d --build "${services[@]}"

echo "Waiting for moat to migrate, seed and start..."
for _ in $(seq 1 90); do
  if curl -sf "http://localhost:$port/healthz/" >/dev/null; then
    echo "moat is up: http://localhost:$port/workflows/ (workflow logs: $0 ${mode}logs)"
    exit 0
  fi
  sleep 2
done
echo "moat did not start; see: $COMPOSE logs moat" >&2
exit 1
