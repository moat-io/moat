#!/bin/bash
# Run the moat UI from the repo with the OIDC login against an Okta org (moat/config/config.oidc.okta.local.yaml),
# on a fresh postgres (5433, scripts/start_local.sh). Set up the Okta app and default authorization server as in docs/oidc.md, with the
# sign-in redirect URI http://127.0.0.1:8000/oidccallback and sign-out redirect URI http://127.0.0.1:8000/logout.
#   OIDC_ISSUER=https://<org>.okta.com/oauth2/default OIDC_CLIENT_ID=0oa... OIDC_CLIENT_SECRET=... \
#     ./scripts/run_local_okta.sh
# then open http://127.0.0.1:8000 (not localhost - the login cookie is set on the redirect_uri host)
set -euo pipefail
cd "$(dirname "$0")/.."

: "${OIDC_ISSUER:?set OIDC_ISSUER to the issuer URI of the authorization server, e.g. https://<org>.okta.com/oauth2/default}"
: "${OIDC_CLIENT_ID:?set OIDC_CLIENT_ID to the client ID of the Okta app}"
: "${OIDC_CLIENT_SECRET:?set OIDC_CLIENT_SECRET to the client secret of the Okta app}"
# the IdP's discovery document is fetched at startup, so fail here rather than in flask
curl -sf "${OIDC_ISSUER%/}/.well-known/openid-configuration" >/dev/null \
  || { echo "no OIDC discovery document at $OIDC_ISSUER" >&2; exit 1; }

export PYTHONPATH=moat/src
export CONFIG_FILE_PATH=moat/config/config.oidc.okta.local.yaml
export FLASK_SECRET_KEY="${FLASK_SECRET_KEY:-local-oidc-dev-secret}"

./scripts/start_local.sh
./venv/bin/alembic -c moat/alembic.ini upgrade head
./venv/bin/python moat/src/_scripts/seed_db.py

echo "Starting moat on http://127.0.0.1:8000"
exec ./venv/bin/flask --app moat.src.app run --debug --host 127.0.0.1 --port 8000
