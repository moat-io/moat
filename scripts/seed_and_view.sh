#!/bin/bash
# Migrate and seed the postgres from scripts/start_local.sh, then serve the moat UI on http://localhost:8000
#   ./scripts/seed_and_view.sh           # performance dataset (moat/seed_data/performance) into testdb
#   ./scripts/seed_and_view.sh --small   # the small moat/seed_data into smalldb
# The seeder skips a database that is already seeded. PORT=8002 serves on another port.
set -euo pipefail
cd "$(dirname "$0")/.."

ENGINE=$(command -v podman >/dev/null && echo podman || echo docker)
export PYTHONPATH=moat/src
export FLASK_SECRET_KEY="${FLASK_SECRET_KEY:-local-dev}"
export CONFIG_FILE_PATH=moat/config/config.local.yaml

if [ "${1:-}" = "--small" ]; then
  export CONFIG_FILE_PATH=moat/config/config.local.small.yaml
  container=$($ENGINE ps -q --filter "label=com.docker.compose.project=moat_local" --filter "label=com.docker.compose.service=postgres" | head -1)
  if [ -z "$container" ]; then
    container=$($ENGINE ps --format '{{.ID}} {{.Names}}' | awk '$2 ~ /^moat_local[-_]postgres/ {print $1; exit}')
  fi
  if [ -z "$container" ]; then
    echo "Could not find moat_local postgres container; run ./scripts/start_local.sh first" >&2
    exit 1
  fi
  if [ -z "$($ENGINE exec "$container" psql -U test_user -d testdb -tAc "SELECT 1 FROM pg_database WHERE datname = 'smalldb'")" ]; then
    $ENGINE exec "$container" psql -U test_user -d testdb -c "CREATE DATABASE smalldb"
  fi
fi

echo "Using $CONFIG_FILE_PATH"
./venv/bin/alembic -c moat/alembic.ini upgrade head
./venv/bin/python moat/src/_scripts/seed_db.py

PORT="${PORT:-8000}"
echo "Open http://localhost:$PORT/principals/, /resources/tables or /acls/"
exec ./venv/bin/flask --app app:create_app run --port "$PORT"
