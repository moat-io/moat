#!/bin/bash
# Build an OPA bundle from the seeded local postgres and run the policy evaluator once, in this
# process, which fills the ACL page. The evaluator starts its own OPA on the bundle.
#   ./scripts/evaluate_local.sh                 # testdb, the policies in opa/
#   ./scripts/evaluate_local.sh --performance   # perfdb, the mock policy in /tmp/moat_perf/opa
# Needs opa on the PATH (brew install opa). scripts/start_workflows.sh does the same on every change.
set -euo pipefail
cd "$(dirname "$0")/.."

export PYTHONPATH=moat/src
export CONFIG_FILE_PATH=moat/config/config.local.yaml
if [ "${1:-}" = "--performance" ]; then
  export CONFIG_FILE_PATH=moat/config/config.performance.yaml
fi
echo "Using $CONFIG_FILE_PATH"

./venv/bin/python - <<'PY'
from database import Database
from events import EventLogger
from services.bundle import BundleService

database = Database()
database.connect()
BundleService.refresh_bundle(database=database, event_logger=EventLogger(), platform="trino")
PY

./venv/bin/python -m cli.src.cli evaluate-policy
