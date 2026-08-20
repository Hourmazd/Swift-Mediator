#!/usr/bin/env bash
set -euo pipefail
# Sets GitHub environment variables for one environment from deploy/github-vars/<env>.env.
# Usage:  ./deploy/bootstrap-vars.sh <environment> [org/repo]
# Token:  GH_TOKEN env var must be set (PAT with repo scope, or GITHUB_TOKEN in CI).

ENV="${1:?Usage: $0 <environment> [org/repo]}"
REPO="${2:-$(gh repo view --json nameWithOwner -q .nameWithOwner)}"
VARS_FILE="deploy/github-vars/${ENV}.env"

[[ -f "$VARS_FILE" ]] || { echo "error: $VARS_FILE not found"; exit 1; }

echo "Setting GitHub variables for '$ENV' on $REPO"
count=0
skipped=0
while IFS= read -r line; do
  # strip CRLF and skip blank/comment lines
  line="${line%$'\r'}"
  [[ -z "$line" || "$line" =~ ^[[:space:]]*# ]] && continue
  key="${line%%=*}"
  value="${line#*=}"
  [[ -z "$key" ]] && continue
  # skip empty values — GitHub Variables API rejects them
  if [[ -z "$value" ]]; then
    echo "  skip $key (empty)"
    (( skipped++ )) || true
    continue
  fi
  gh variable set "$key" --body "$value" --env "$ENV" --repo "$REPO"
  echo "  set $key"
  (( count++ )) || true
done < "$VARS_FILE"
echo "Done — $count variable(s) set, $skipped skipped (empty)."
