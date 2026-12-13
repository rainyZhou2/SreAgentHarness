#!/usr/bin/env bash
# Current control-plane demo, fully offline (no model provider needed):
#
#   simulated alert → incident Work (correlated, deduplicated)
#   → deployment.rollback planned (R2: waits for approval, pinned to the
#     target generation and an intent hash)
#   → approval bound to the intent hash → dispatch (ledger first, idempotent)
#   → error rate verified by the metric source until stable
#   → Work SUCCEEDED with a SATISFIED outcome
#
# Usage: scripts/work/demo.sh            (builds and starts harness-local)
#        BASE_URL=... TOKEN=... scripts/work/demo.sh   (use a running server with
#        HARNESS_WORK_ENGINE_ENABLED=1 HARNESS_EVENT_SHADOW_MODE=0
#        HARNESS_ACTIONS_ENABLED=1 and the sre-sim work_extension)
set -euo pipefail
cd "$(dirname "$0")/../.."
json() { python3 -c "import sys,json; d=json.load(sys.stdin); print($1)"; }

PORT=${PORT:-18080}
if [[ -z "${BASE_URL:-}" ]]; then
  DATA=$(mktemp -d "${TMPDIR:-/tmp}/harness-work-demo.XXXXXX")
  TOKEN=$(python3 -c "import secrets; print(secrets.token_hex(24))")
  SHA=$(printf '%s' "$TOKEN" | shasum -a 256 | cut -d' ' -f1)
  printf '[{"sha256":"%s","tenant":"local","subject":"demo-oncall","roles":["admin"]}]\n' "$SHA" >"$DATA/tokens.json"
  echo "building harness-local…"
  go build -o "$DATA/harness-local" ./cmd/harness-local
  HARNESS_LOCAL_DATA="$DATA" HARNESS_AUTH_TOKENS_FILE="$DATA/tokens.json" HARNESS_HTTP_ADDR="127.0.0.1:$PORT" \
    HARNESS_LOCAL_CONFIG="$PWD/scripts/work/harness.local.json" \
    HARNESS_WORK_ENGINE_ENABLED=1 HARNESS_EVENT_SHADOW_MODE=0 HARNESS_ACTIONS_ENABLED=1 \
    "$DATA/harness-local" >"$DATA/server.log" 2>&1 &
  SERVER=$!
  trap 'kill $SERVER 2>/dev/null || true; echo "logs and data: $DATA"' EXIT
  BASE_URL="http://127.0.0.1:$PORT"
fi
H=(-H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json")

for _ in $(seq 1 100); do curl -sf -o /dev/null "$BASE_URL/healthz" && break; sleep 0.2; done
curl -sf -o /dev/null "$BASE_URL/healthz" || { echo "server did not start"; exit 1; }
echo "server: $BASE_URL"
curl -sf "${H[@]}" "$BASE_URL/api/service" | json '"service: %s release=%s build=%s api=%s" % (d["name"], d["release_version"], d["build_revision"], d["api_prefix"])'
LEGACY_STATUS=$(curl -s -o /dev/null -w "%{http_code}" "${H[@]}" "$BASE_URL/v1/whoami")
[[ "$LEGACY_STATUS" == 404 ]] || { echo "removed /v1 route returned HTTP $LEGACY_STATUS, want 404"; exit 1; }
echo "removed /v1 business routes: HTTP 404"

echo "waiting for the simulated alert to open an incident Work…"
WORK=""
for _ in $(seq 1 60); do
  WORK=$(curl -sf "${H[@]}" "$BASE_URL/api/works?kind=incident" | json 'd["items"][0]["id"] if d["items"] else ""')
  [[ -n "$WORK" ]] && break
  sleep 1
done
[[ -n "$WORK" ]] || { echo "no Work was created"; exit 1; }
echo "work: $WORK"

echo "waiting for the rollback plan…"
for _ in $(seq 1 60); do
  STATE=$(curl -sf "${H[@]}" "$BASE_URL/api/works/$WORK/actions" | json 'd["items"][0]["state"] if d["items"] else ""')
  [[ "$STATE" == WAITING_APPROVAL || "$STATE" == REJECTED ]] && break
  sleep 1
done
[[ $STATE == WAITING_APPROVAL ]] || { echo "expected a pending approval, got $STATE" >&2; exit 1; }
ACT=$(curl -sf "${H[@]}" "$BASE_URL/api/works/$WORK/actions" | json 'd["items"][0]')
echo "$ACT" | python3 -c "import sys,ast; a=ast.literal_eval(sys.stdin.read()); print('plan: %s %s args=%s risk=%s pinned_generation=%s\nintent_hash=%s\nstate=%s %s' % (a['action_name'], a['target_ref'], a['args'], a['risk'], a.get('target_version'), a['intent_hash'], a['state'], a.get('reason','')))"
AID=$(echo "$ACT" | python3 -c "import sys,ast; print(ast.literal_eval(sys.stdin.read())['id'])")
IH=$(echo "$ACT" | python3 -c "import sys,ast; print(ast.literal_eval(sys.stdin.read())['intent_hash'])")

check_approval() {
  local status
  status=$(curl -sS -o /dev/null -w '%{http_code}' "${H[@]}" -d "$1" "$BASE_URL/api/actions/$AID/approve")
  echo "  → HTTP $status"
  [[ $status == "$2" ]] || { echo "expected HTTP $2" >&2; exit 1; }
}
echo "approving with a wrong intent hash (must be refused):"
check_approval '{"decision":"approve","intent_hash":"sha256:0000"}' 422
echo "approving with the intent hash shown above:"
check_approval "$(python3 -c 'import json,sys; print(json.dumps(dict(decision="approve",intent_hash=sys.argv[1])))' "$IH")" 200

echo "verifying the error rate (stable for 30s)…"
for _ in $(seq 1 180); do
  ST=$(curl -sf "${H[@]}" "$BASE_URL/api/works/$WORK" | json 'd["status"]+" "+d.get("reason","")')
  printf '\r  %-80s' "$ST"
  [[ "$ST" == SUCCEEDED* || "$ST" == FAILED* || "$ST" == BLOCKED* || "$ST" == CANCELLED* ]] && break
  sleep 2
done
echo
echo "timeline:"
curl -sf "${H[@]}" "$BASE_URL/api/works/$WORK/events" | python3 -c '
import sys,json
events=json.load(sys.stdin)["items"]
for e in events:
    print("  %3d %-24s %s" % (e["work_seq"], e["type"], e["actor_type"]))
if sum(e["type"]=="work.action_executed" for e in events)!=1:
    sys.exit("expected exactly one recorded execution")'
curl -sf "${H[@]}" "$BASE_URL/api/works/$WORK/actions" | python3 -c '
import sys,json
actions=json.load(sys.stdin)["items"]
if len(actions)!=1 or actions[0]["id"]!=sys.argv[1] or actions[0]["state"]!="VERIFIED" or actions[0]["action_name"]!="deployment.rollback":
    sys.exit("expected one verified rollback")' "$AID"
echo "latest outcome:"
curl -sf "${H[@]}" "$BASE_URL/api/works/$WORK/outcomes" | python3 -c '
import sys,json
outcome=(json.load(sys.stdin)["items"] or [{}])[0]
objectives={o["id"]:o["verdict"] for o in outcome.get("objectives",[])}
if outcome.get("verdict")!="SATISFIED" or objectives.get("error_rate_below_1pct")!="SATISFIED":
    sys.exit("error-rate recovery not verified")
print("  SATISFIED (error_rate_below_1pct=SATISFIED)")'
echo "world (deployment image now):"
curl -sf "${H[@]}" "$BASE_URL/api/world/facts?subject=deployment://prod/checkout&predicate=image" | python3 -c '
import sys,json
facts=json.load(sys.stdin)["items"]
if not facts or any(f["value"]!="checkout:v1" for f in facts):
    sys.exit("unexpected deployment image")
print("  checkout:v1")'
[[ "$ST" == SUCCEEDED* ]]
