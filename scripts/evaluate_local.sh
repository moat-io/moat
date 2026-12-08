#!/bin/bash
# Build an OPA bundle from the seeded local postgres, serve it on a local OPA
# (localhost:8282) and run the policy evaluator, which fills the ACL page.
#   ./scripts/evaluate_local.sh                 # testdb, the policies in opa/
#   ./scripts/evaluate_local.sh --performance   # perfdb, the mock policy in /tmp/moat_perf/opa
# Needs opa on the PATH (brew install opa).
set -euo pipefail
cd "$(dirname "$0")/.."

export PYTHONPATH=moat/src
export CONFIG_FILE_PATH=moat/config/config.local.yaml
if [ "${1:-}" = "--performance" ]; then
  export CONFIG_FILE_PATH=moat/config/config.performance.yaml
fi
echo "Using $CONFIG_FILE_PATH"

# the last line printed is the bundle path; logging goes before it
bundle=$(./venv/bin/python - <<'EOF' | tail -1
import os
from database import Database
from events import EventLogger
from services.bundle import BundleService

database = Database()
database.connect()
BundleService.refresh_bundle(database=database, event_logger=EventLogger(), platform="trino")
with database.Session() as session:
    opa_bundle = BundleService.get_current_bundle_metadata(session=session, platform="trino")
    print(os.path.join(opa_bundle.bundle_directory, opa_bundle.bundle_filename))
EOF
)
echo "Built $bundle"

opa run --server --addr 127.0.0.1:8282 --bundle "$bundle" >/dev/null 2>&1 &
opa_pid=$!
trap 'kill $opa_pid' EXIT
for _ in $(seq 1 50); do
  curl -sf localhost:8282/health >/dev/null && break
  sleep 0.2
done

./venv/bin/python -m cli.src.cli evaluate-policy
