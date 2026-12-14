#!/bin/bash
# Bring testdb on localhost:5432 back onto this checkout's migrations when another branch migrated it past them,
# keeping its data. The other branch's own downgrade scripts undo its migrations down to the newest revision this
# checkout also has, then this checkout upgrades to its head.
#   ./scripts/downgrade_dev_db.sh                     # finds a branch that has the database's revision
#   ./scripts/downgrade_dev_db.sh feature/workflows
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD
VERSIONS=moat/src/alembic/versions

ENGINE=$(command -v podman >/dev/null && echo podman || echo docker)
container=$($ENGINE ps -q --filter "label=com.docker.compose.project=moat" --filter "label=com.docker.compose.service=postgres" | head -1)
if [ -z "$container" ]; then
  container=$($ENGINE ps --format '{{.ID}} {{.Names}}' | awk '$2 ~ /^moat[-_]postgres[-_]/ {print $1; exit}')
fi
if [ -z "$container" ]; then
  echo "Could not find the moat postgres container; start the stack with podman-compose up -d postgres" >&2
  exit 1
fi

export PYTHONPATH=moat/src
export CONFIG_FILE_PATH="${CONFIG_FILE_PATH:-moat/config/config.yaml}"
export FLASK_SECRET_KEY="${FLASK_SECRET_KEY:-local-dev}"

current=$($ENGINE exec "$container" psql -U test_user -d testdb -tAc "SELECT version_num FROM alembic_version")
echo "testdb is at $current"

if ! grep -qs "$current" $VERSIONS/*.py; then
  branch="${1:-}"
  if [ -z "$branch" ]; then
    for ref in $(git for-each-ref --format='%(refname:short)' refs/heads refs/remotes); do
      if git grep -q "$current" "$ref" -- $VERSIONS 2>/dev/null; then branch=$ref; break; fi
    done
  fi
  if [ -z "$branch" ]; then
    echo "No branch has revision $current; use ./scripts/reset_dev_db.sh instead" >&2
    exit 1
  fi

  worktree=$(mktemp -d)
  trap 'git -C "$ROOT" worktree remove --force "$worktree"' EXIT
  git worktree add --quiet --detach "$worktree" "$branch"

  # walk the branch's down_revisions until reaching a revision this checkout has
  # shortcut: follows the first parent of a merge revision, fine while these branches stay linear
  target=$(python3 - "$worktree/$VERSIONS" "$VERSIONS" "$current" <<'EOF'
import pathlib, re, sys
def down_revisions(path):
    result = {}
    for f in pathlib.Path(path).glob("*.py"):
        text = f.read_text()
        rev = re.search(r"^revision[^=]*=\s*['\"](\w+)", text, re.M)
        down = re.search(r"^down_revision[^=]*=\s*(.+)$", text, re.M)
        if rev:
            ids = re.findall(r"['\"](\w+)['\"]", down.group(1)) if down else []
            result[rev.group(1)] = ids[0] if ids else None
    return result
branch, here, rev = down_revisions(sys.argv[1]), down_revisions(sys.argv[2]), sys.argv[3]
while rev and rev not in here:
    rev = branch[rev]
print(rev or "base")
EOF
)
  echo "Downgrading testdb to $target with $branch's migrations"
  (cd "$worktree" && "$ROOT/venv/bin/alembic" -c moat/alembic.ini downgrade "$target")
fi

./venv/bin/alembic -c moat/alembic.ini upgrade head
echo "testdb is at this checkout's head"
