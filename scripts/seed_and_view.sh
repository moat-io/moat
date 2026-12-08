#!/bin/bash
# Migrate and seed the postgres from scripts/start_local.sh, then serve the moat UI on http://localhost:8000
#   ./scripts/seed_and_view.sh                 # moat/seed_data into testdb
#   ./scripts/seed_and_view.sh --performance   # 1,244 users and 12,245 tables into perfdb
# The seeder skips a database that is already seeded. PORT=8002 serves on another port.
set -euo pipefail
cd "$(dirname "$0")/.."

ENGINE=$(command -v podman >/dev/null && echo podman || echo docker)
export PYTHONPATH=moat/src
export FLASK_SECRET_KEY="${FLASK_SECRET_KEY:-local-dev}"
export CONFIG_FILE_PATH=moat/config/config.local.yaml
seed_args=()

if [ "${1:-}" = "--performance" ]; then
  export CONFIG_FILE_PATH=moat/config/config.performance.yaml
  seed_args=(--performance /tmp/moat_perf)
  container=$($ENGINE ps -q --filter "name=moat_local_postgres" | head -1)
  if [ -z "$($ENGINE exec "$container" psql -U test_user -d testdb -tAc "SELECT 1 FROM pg_database WHERE datname = 'perfdb'")" ]; then
    $ENGINE exec "$container" psql -U test_user -d testdb -c "CREATE DATABASE perfdb"
  fi
fi

echo "Using $CONFIG_FILE_PATH"
./venv/bin/alembic -c moat/alembic.ini upgrade head
./venv/bin/python moat/src/_scripts/seed_db.py "${seed_args[@]+"${seed_args[@]}"}"

PORT="${PORT:-8000}"
echo "Open http://localhost:$PORT/principals/, /resources/tables or /acls/"
exec ./venv/bin/flask --app app:create_app run --port "$PORT"
