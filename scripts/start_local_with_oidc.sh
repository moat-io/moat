#!/bin/bash
# Run the moat UI from the repo with the OIDC login switched on (moat/config/config.oidc.yaml), against the
# shared stack's postgres (5432) and keycloak (8080). Keycloak only imports the realm file on its first start,
# so the moat roles, the `roles` claim mapper and the demo users' roles are pushed into the running realm.
# Moat's own database starts from scratch every time: a new postgres on 5433 (scripts/start_local.sh), migrated and
# seeded from this checkout, so the shared testdb on 5432 is never touched.
#   ./scripts/start_local_with_oidc.sh
# then open http://127.0.0.1:8000 (not localhost - the login cookie is set on the redirect_uri host) and log in as
#   bob (viewer), alice (privileged) or demo (administrator)
set -euo pipefail
cd "$(dirname "$0")/.."

KEYCLOAK=http://localhost:8080
REALM_FILE=docker/keycloak/moat_realm.json

if command -v podman-compose >/dev/null; then
  COMPOSE="podman-compose"
else
  COMPOSE="docker compose"
fi
COMPOSE="$COMPOSE -f docker-compose.yaml"

# the podman VM's clock drifts while the Mac sleeps, and moat then rejects keycloak's tokens as expired
if [ "$(uname)" = Darwin ] && command -v podman >/dev/null; then
  podman machine ssh "sudo date -u -s @$(date +%s)" >/dev/null
fi

# `up` recreates containers that are already running (podman-compose), so only touch the stack when keycloak is down
if ! curl -sf "$KEYCLOAK/realms/moat/.well-known/openid-configuration" >/dev/null; then
  $COMPOSE start postgres keycloak 2>/dev/null || $COMPOSE up -d postgres keycloak
fi

echo "Waiting for keycloak..."
for _ in $(seq 1 60); do
  curl -sf "$KEYCLOAK/realms/moat/.well-known/openid-configuration" >/dev/null && break
  sleep 2
done
curl -sf "$KEYCLOAK/realms/moat/.well-known/openid-configuration" >/dev/null \
  || { echo "keycloak did not become ready on $KEYCLOAK" >&2; exit 1; }

admin_token=$(curl -sf "$KEYCLOAK/realms/master/protocol/openid-connect/token" \
  -d grant_type=password -d client_id=admin-cli -d username=admin -d password=admin \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])')

# only the moat roles, moat-client and the users holding them; the rest of the realm is left alone
import_file=$(mktemp)
python3 - "$REALM_FILE" > "$import_file" <<'EOF'
import json, sys
realm = json.load(open(sys.argv[1]))
roles = [r for r in realm["roles"]["realm"] if r["name"].startswith("moat-")]
names = {r["name"] for r in roles}
print(json.dumps({
    "ifResourceExists": "OVERWRITE",
    "roles": {"realm": roles},
    "clients": [c for c in realm["clients"] if c["clientId"] == "moat-client"],
    "users": [u for u in realm["users"] if names & set(u.get("realmRoles", []))],
}))
EOF
curl -sf -X POST "$KEYCLOAK/admin/realms/moat/partialImport" \
  -H "Authorization: Bearer $admin_token" -H "Content-Type: application/json" \
  --data @"$import_file" >/dev/null
rm "$import_file"
echo "keycloak realm moat has the moat roles"

# the moat login theme: copied in so a keycloak built before it existed shows it too (start-dev does not cache themes)
ENGINE=$(command -v podman >/dev/null && echo podman || echo docker)
keycloak_container=$($ENGINE ps -q --filter "label=com.docker.compose.service=keycloak" | head -1)
if [ -z "$keycloak_container" ]; then
  keycloak_container=$($ENGINE ps --format '{{.ID}} {{.Names}}' | awk '$2 ~ /keycloak/ {print $1; exit}')
fi
$ENGINE cp docker/keycloak/themes/moat "$keycloak_container":/opt/keycloak/themes/
curl -sf -X PUT "$KEYCLOAK/admin/realms/moat" \
  -H "Authorization: Bearer $admin_token" -H "Content-Type: application/json" \
  --data '{"loginTheme": "moat"}' >/dev/null
echo "keycloak realm moat uses the moat login theme"

export PYTHONPATH=moat/src
export CONFIG_FILE_PATH=moat/config/config.oidc.local.yaml
export FLASK_SECRET_KEY="${FLASK_SECRET_KEY:-local-oidc-dev-secret}"
# moat-client's secret in the dev realm file
export OIDC_CLIENT_SECRET="${OIDC_CLIENT_SECRET:-v7Yku3CSBSVfZOxTetGmA5tCRhzDXZeY}"

./scripts/start_local.sh
./venv/bin/alembic -c moat/alembic.ini upgrade head
./venv/bin/python moat/src/_scripts/seed_db.py

echo "Starting moat on http://127.0.0.1:8000"
exec ./venv/bin/flask --app moat.src.app run --debug --host 127.0.0.1 --port 8000
