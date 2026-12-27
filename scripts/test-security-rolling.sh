#!/usr/bin/env bash
set -euo pipefail
root="$(git rev-parse --show-toplevel)"
: "${HARNESS_PG_TEST_URL:?HARNESS_PG_TEST_URL is required}"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
cd "$root"
mkdir "$tmp/old"
git archive HEAD | tar -x -C "$tmp/old"
(cd "$tmp/old" && go build -o "$tmp/harness-old" ./cmd/harness)
go build -o "$tmp/harness-new" ./cmd/harness
export HARNESS_DATABASE_URL="$HARNESS_PG_TEST_URL"
export HARNESS_AUTH_MODE=token HARNESS_AUTH_TOKENS_FILE="$tmp/tokens.json"
printf '[{"sha256":"%s","tenant":"test","subject":"validator","roles":["viewer"]}]\n' \
  "$(openssl rand -hex 32)" >"$HARNESS_AUTH_TOKENS_FILE"
unset HARNESS_SECURITY_MODE
"$tmp/harness-new" migrate
"$tmp/harness-old" validate-config --tier staging
"$tmp/harness-new" validate-config --tier staging
if HARNESS_SECURITY_MODE=legacy "$tmp/harness-new" validate-config --tier staging; then
  echo "retired security mode was accepted" >&2
  exit 1
fi
HARNESS_SECURITY_MODE=shadow "$tmp/harness-new" validate-config --tier staging
HARNESS_SECURITY_MODE=enforce "$tmp/harness-new" validate-config --tier staging
