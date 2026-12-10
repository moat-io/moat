#!/bin/bash
# Run moat's workflows locally: celery beat and a celery worker, on the redis from
# scripts/start_local.sh. With config.local.yaml it refreshes the bundle every 30s and
# evaluates policy whenever the bundle changed. Stop with Ctrl+C.
#   ./scripts/start_workflows.sh [--small]   # performance dataset by default
set -euo pipefail
cd "$(dirname "$0")/.."

export PYTHONPATH=moat/src
export CONFIG_FILE_PATH=moat/config/config.local.yaml
if [ "${1:-}" = "--small" ]; then
  export CONFIG_FILE_PATH=moat/config/config.local.small.yaml
fi
echo "Using $CONFIG_FILE_PATH"

# beat starts cron and interval workflows, the worker runs them; solo avoids fork crashes on macOS
./venv/bin/celery -A workflow.src.celery_app beat --loglevel=INFO --schedule /tmp/moat-celerybeat-schedule &
beat_pid=$!
trap 'kill "$beat_pid" 2>/dev/null || true' EXIT
./venv/bin/celery -A workflow.src.celery_app worker --pool=solo --loglevel=INFO
