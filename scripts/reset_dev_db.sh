#!/bin/bash
# Drop and recreate testdb on the shared stack's postgres (localhost:5432), then migrate and seed it from this
# checkout. testdb is only used by moat run from the repo (config.yaml): the containers use containerdb and the
# unit tests use unittest, so neither is touched.
#   ./scripts/reset_dev_db.sh          # asks before dropping
#   ./scripts/reset_dev_db.sh --yes
set -euo pipefail
cd "$(dirname "$0")/.."

ENGINE=$(command -v podman >/dev/null && echo podman || echo docker)
container=$($ENGINE ps -q --filter "label=com.docker.compose.project=moat" --filter "label=com.docker.compose.service=postgres" | head -1)
if [ -z "$container" ]; then
  container=$($ENGINE ps --format '{{.ID}} {{.Names}}' | awk '$2 ~ /^moat[-_]postgres[-_]/ {print $1; exit}')
fi
if [ -z "$container" ]; then
  echo "Could not find the moat postgres container; start the stack with podman-compose up -d postgres" >&2
  exit 1
fi

if [ "${1:-}" != "--yes" ]; then
  read -r -p "Drop every table and row in testdb on localhost:5432? [y/N] " answer
  [ "$answer" = "y" ] || [ "$answer" = "Y" ] || { echo "Aborted"; exit 1; }
fi

# FORCE disconnects a moat still running against it; the owner gets the public schema on postgres 15+
$ENGINE exec "$container" psql -v ON_ERROR_STOP=1 -U postgres -d postgres \
  -c "DROP DATABASE IF EXISTS testdb WITH (FORCE)" \
  -c "CREATE DATABASE testdb OWNER test_user"

export PYTHONPATH=moat/src
export CONFIG_FILE_PATH="${CONFIG_FILE_PATH:-moat/config/config.yaml}"
export FLASK_SECRET_KEY="${FLASK_SECRET_KEY:-local-dev}"
./venv/bin/alembic -c moat/alembic.ini upgrade head
./venv/bin/python moat/src/_scripts/seed_db.py
echo "testdb is migrated to this checkout's head and seeded"
