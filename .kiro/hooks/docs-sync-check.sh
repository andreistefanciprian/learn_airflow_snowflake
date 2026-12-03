#!/usr/bin/env bash
# Stop hook: ask the agent to run docs-sync once per set of changes to files
# that affect the documented setup.
#
# Exit 0: nothing new to sync, the response stays finished.
# Exit 1: Kiro starts another turn and shows STDERR to the agent.
#
# The last-synced fingerprint lives in .git, so it is never committed. Docs are
# not part of the fingerprint, so the docs-sync turn cannot retrigger the hook.
set -euo pipefail
cd "$(dirname "$0")/../.."

PATHS=(
  'dags/*.py' 'dbt/models' 'dbt/macros' 'dbt/tests' 'dbt/dbt_project.yml'
  'snowflake/*.sql' 'scripts' 'values' 'helmfile.yaml' 'kind-config.yaml'
  'dags-pvc.yaml' 'logs-pv.yaml' 'Dockerfile' 'requirements-dbt.txt'
  '.env.example'
)
STATE_FILE="$(git rev-parse --git-dir)/docs-sync-state"

changed="$(git status --porcelain --untracked-files=all -- "${PATHS[@]}" \
  | sed 's/^...//' | sort -u)"

fingerprint=""
if [ -n "$changed" ]; then
  fingerprint="$(while IFS= read -r file; do
    if [ -f "$file" ]; then shasum "$file"; else echo "deleted $file"; fi
  done <<< "$changed" | shasum | cut -d' ' -f1)"
fi

last="$(cat "$STATE_FILE" 2>/dev/null || true)"
if [ "$fingerprint" = "$last" ]; then
  exit 0
fi
printf '%s\n' "$fingerprint" > "$STATE_FILE"
[ -z "$fingerprint" ] && exit 0

{
  echo "Files that affect the documented setup changed:"
  echo "$changed" | sed 's/^/  /'
  echo "Run the docs-sync agent once with invoke_sub_agent to update README.md,"
  echo "dbt/README.md and docs/*.md. Docs read as a first-run tutorial for the"
  echo "current setup only: no migration, upgrade, backfill or 'previously/now'"
  echo "wording. If invoke_sub_agent fails, tell the user in one line, then follow"
  echo ".kiro/agents/docs-sync.json yourself. If no documented command, name,"
  echo "path, schedule, table or step changed, make no doc edit and say so in"
  echo "one line."
} >&2
exit 1
