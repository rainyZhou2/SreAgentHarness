#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
chart=deploy/helm/sre-agent-harness
helm lint --strict "$chart"
python3 - "$chart" <<'PY'
import json
import subprocess
import sys

def render(values, reject=False):
    result = subprocess.run(["helm", "template", "check", sys.argv[1], "-f", "-"],
                            input=json.dumps(values), capture_output=True, text=True, timeout=30)
    if reject:
        if result.returncode == 0:
            sys.exit(f"unexpectedly accepted {values}")
    elif result.returncode:
        sys.exit(result.stderr)
    return result.stdout

def expect(data, counts):
    for item, count in counts.items():
        if data.count(item) != count:
            sys.exit(f"expected {count} occurrences of {item!r}, got {data.count(item)}")

defaults = render({})
ha = subprocess.run(["helm", "template", "check", sys.argv[1], "-f", sys.argv[1] + "/values-ha.yaml"],
                    check=True, capture_output=True, text=True, timeout=30).stdout
expect(ha, {"topologyKey: topology.kubernetes.io/zone": 3, "minDomains: 3": 3,
            "whenUnsatisfiable: DoNotSchedule": 6, "nodeTaintsPolicy: Honor": 6,
            'name: HARNESS_DB_POOL_MAX, value: "8"': 1, 'name: HARNESS_DB_POOL_MAX, value: "12"': 1,
            'name: HARNESS_DB_POOL_MAX, value: "6"': 1, 'name: HARNESS_ACTIONS_ENABLED, value: "false"': 3,
            'name: HARNESS_DB_CRITICAL_RESERVED, value: "1"': 1,
            'name: HARNESS_JETSTREAM_REPLICAS, value: "3"': 3, "persistentVolumeClaim:": 0})
render({"zoneSpread": True}, reject=True)
render({"databaseBudget": {"maxConnections": 119}}, reject=True)
render({"databaseBudget": {"worker": 0}}, reject=True)
render({"databaseBudget": {"criticalReserved": 1}}, reject=True)
render({"databaseBudget": {"maxConnections": 160, "criticalReserved": 6}}, reject=True)
render({"databaseBudget": {"maxConnections": 160, "criticalReserved": -1}}, reject=True)
expect(defaults, {"HARNESS_DB_CRITICAL_RESERVED": 0})
expect(defaults, {"HARNESS_DB_POOL_MAX": 0, "topologyKey: topology.kubernetes.io/zone": 0})
expect(render({"strictSpread": True}), {"whenUnsatisfiable: DoNotSchedule": 3, "nodeTaintsPolicy: Honor": 3})
expect(defaults, {"whenUnsatisfiable: ScheduleAnyway": 3})
expect(defaults, {
    "kind: Deployment": 3, "kind: PodDisruptionBudget": 3, "kind: Job": 1, "kind: Service": 1,
    "automountServiceAccountToken: false": 4, "readOnlyRootFilesystem: true": 4,
    'name: HARNESS_ACTIONS_ENABLED, value: "false"': 3, 'claimName: "harness-artifacts"': 3,
    "envFrom:": 0, "HARNESS_CONFIG": 0, "tolerations:": 0, "prometheus.io/scrape": 0, "mountPath: /migration": 0,
})
external = render({"migrate": False, "migrationCAKey": "pg-ca.crt", "replicas": {"api": 1}})
expect(external, {"kind: Job": 0, "pg-ca.crt": 0, "harness-migration": 0, "kind: PodDisruptionBudget": 2})
config = {"runtimeConfigKey": "harness.yaml"}
actions = {"enabled": True, "allowlist": ["config.transition"], "scope": ["configmap://ns/sample"]}
dry = render({**config, "actions": actions, "nodeEvictionSeconds": 0})
expect(dry, {'name: HARNESS_ACTION_DRY_RUN, value: "true"': 3, "tolerationSeconds: 0": 6})
live = render({
    **config, "deploymentTier": "production", "jetstreamReplicas": 3,
    "runtimeFileKeys": ["ca.crt", "client.key"], "runtimeEnvSecret": "runtime-env", "migrationCAKey": "pg-ca.crt",
    "serviceAccountName": "runtime-role", "serviceAccountToken": True,
    "actions": {**actions, "dryRun": False},
    "metrics": {"enabled": True}, "nodeEvictionSeconds": 60,
    "artifactBackend": "s3", "artifactClaim": "",
})
expect(live, {"kind: Deployment": 3, "persistentVolumeClaim:": 0, "mountPath: /data": 0, "HARNESS_ARTIFACT_DIR": 0,
                "kind: PodDisruptionBudget": 3, "maxUnavailable: 1": 3, "kind: Job": 1})
for doc in live.split("\n---\n"):
    if "kind: Job" in doc:
        expect(doc, {"harness-migration": 2, "automountServiceAccountToken: false": 1,
                       "runtime-role": 0, "envFrom:": 0, "harness-runtime": 0, "HARNESS_CONFIG": 0,
                       "mountPath: /migration, readOnly: true": 1, 'key: "pg-ca.crt", path: ca.crt': 1})
    if "kind: Deployment" not in doc:
        continue
    port = 8080 if "name: check-api" in doc else 9090
    expect(doc, {
        "harness-migration": 0, "pg-ca.crt": 0, 'name: "runtime-env"': 1, "envFrom:": 1,
        'serviceAccountName: "runtime-role"': 1, "automountServiceAccountToken: true": 1,
        "mountPath: /auth, readOnly: true": 1, 'path: "harness.yaml"': 1,
        'path: "ca.crt"': 1, 'path: "client.key"': 1,
        'prometheus.io/scrape: "true"': 1, f'prometheus.io/port: "{port}"': 1,
        "node.kubernetes.io/not-ready": 1, "node.kubernetes.io/unreachable": 1,
        "effect: NoExecute": 2, "tolerationSeconds: 60": 2,
    })
    for key, value in {
        "CONFIG": "/auth/harness.yaml", "ARTIFACT_BACKEND": "s3", "JETSTREAM_REPLICAS": "3",
        "DEPLOYMENT_TIER": "production", "SECURITY_MODE": "enforce", "AUTO_MIGRATE": "false",
        "ACTIONS_ENABLED": "true", "ACTION_DRY_RUN": "false", "ACTION_REQUIRE_KNOWN_TARGET": "true",
        "ACTION_ALLOWLIST": "config.transition", "ACTION_SCOPE": "configmap://ns/sample",
        "ACTION_REVIEWED": "", "ACTION_PREAUTHORIZED": "",
        "REQUIRE_DISTINCT_APPROVER": "true",
    }.items():
        expect(doc, {f'name: HARNESS_{key}, value: "{value}"': 1})

for invalid in [
    {"jetstreamReplicas": 0}, {"jetstreamReplicas": 6}, {"replicas": {"api": 0}},
    {"image": {"digest": "invalid"}}, {"runtimeSecret": "harness-migration"},
    {"migrate": False, "runtimeSecret": "harness-migration"},
    {"migrationCAKey": "database-url"}, {"migrationCAKey": "../ca.crt"},
    {"runtimeEnvSecret": "harness-migration"}, {"runtimeEnvSecret": "harness-runtime"},
    {"runtimeConfigKey": "../config.yaml"}, {"runtimeConfigKey": "tools.json"},
    {"runtimeFileKeys": ["database-url"]}, {"runtimeFileKeys": ["..data"]},
    {**config, "runtimeFileKeys": ["harness.yaml"]}, {"runtimeFileKeys": ["x", "x"]},
    {"serviceAccountToken": True}, {"serviceAccountName": "default", "serviceAccountToken": True},
    {"deploymentTier": "prod"}, {"nodeEvictionSeconds": -1}, {"nodeEvictionSeconds": 0.5},
    {"artifactClaim": ""}, {"artifactBackend": "s3", "artifactClaim": ""},
    {**config, "artifactBackend": "s3"}, {"actions": actions},
    {**config, "actions": {**actions, "allowlist": []}},
    {**config, "actions": {**actions, "scope": []}},
    {**config, "actions": {**actions, "scope": ["configmap://ns/*"]}},
    {**config, "actions": {**actions, "allowlist": ["config.transition,other"]}},
    {**config, "actions": {**actions, "reviewed": ["other"]}},
]:
    render(invalid, reject=True)
PY
if [[ ${1:-} != --kind-local ]]; then exit 0; fi

unset DOCKER_HOST DOCKER_TLS_VERIFY DOCKER_CERT_PATH KUBERNETES_MASTER HELM_KUBECONTEXT HELM_KUBEAPISERVER HELM_KUBETOKEN
export DOCKER_CONTEXT="$(docker context show)" KIND_EXPERIMENTAL_PROVIDER=docker
[[ $(docker context inspect "$DOCKER_CONTEXT" --format '{{.Endpoints.docker.Host}}') == unix:///* ]] || exit 2
node=${HARNESS_KIND_IMAGE:-kindest/node:v1.34.0}
scratch=$(mktemp -d /tmp/harness-chart.XXXXXXXX)
cluster=$(basename "$scratch" | tr '[:upper:]' '[:lower:]' | tr . -)
export KUBECONFIG="$scratch/config"
cleanup() {
  kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG"
  rm -rf -- "$scratch"
}
existing=$(kind get clusters)
if grep -qxF "$cluster" <<<"$existing"; then exit 2; fi
trap cleanup EXIT
for img in postgres:17-alpine nats:2.11-alpine; do
  docker image inspect "$img" >/dev/null 2>&1 || docker pull "$img"
done
image=${HARNESS_CHART_IMAGE:-sre-harness-acceptance:local}
[[ $image =~ ^[a-z0-9][a-z0-9./_-]*:[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$ ]] || exit 2
docker image inspect "$image" >/dev/null
kind create cluster --name "$cluster" --image "$node" --kubeconfig "$KUBECONFIG" --wait 150s
k=(kubectl --kubeconfig "$KUBECONFIG" --context "kind-$cluster")
[[ $("${k[@]}" config view --minify -o jsonpath='{.clusters[0].cluster.server}') == https://127.0.0.1:* ]] || exit 2
platform=$(docker image inspect "$node" --format '{{.Os}}/{{.Architecture}}')
docker image save --platform "$platform" -o "$scratch/images.tar" postgres:17-alpine nats:2.11-alpine "$image"
kind load image-archive --name "$cluster" "$scratch/images.tar"
password=$(python3 -c 'import secrets;print(secrets.token_hex(18))')
"${k[@]}" run postgres --image=postgres:17-alpine --env="POSTGRES_PASSWORD=$password" --port=5432
"${k[@]}" expose pod postgres
"${k[@]}" run nats --image=nats:2.11-alpine --port=4222 -- -js
"${k[@]}" expose pod nats
"${k[@]}" wait pod/postgres pod/nats --for=condition=Ready --timeout=90s
for _ in $(seq 1 30); do
  if "${k[@]}" exec postgres -- pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
  sleep 1
done
"${k[@]}" exec -i postgres -- psql -U postgres -v ON_ERROR_STOP=1 <<SQL
CREATE ROLE runtime LOGIN PASSWORD '$password';
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO runtime;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO runtime;
SQL
"${k[@]}" create secret generic harness-migration --from-literal=database-url="postgres://postgres:$password@postgres/postgres?sslmode=disable"
token_hash=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
"${k[@]}" create secret generic harness-runtime \
  --from-literal=database-url="postgres://runtime:$password@postgres/postgres?sslmode=disable" \
  --from-literal=nats-url=nats://nats:4222 --from-literal=tools.json='{}' \
  --from-literal=tokens.json="[{\"sha256\":\"$token_hash\",\"tenant\":\"local\",\"subject\":\"probe\",\"roles\":[\"viewer\"]}]"
"${k[@]}" apply -f - <<'YAML'
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: harness-artifacts}
spec:
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
YAML
opts=(--kubeconfig "$KUBECONFIG" --kube-context "kind-$cluster" --set-string "image.repository=${image%:*}" --set-string "image.tag=${image##*:}" --set image.pullPolicy=Never --wait --timeout 150s)
if ! helm install check "$chart" "${opts[@]}"; then
  "${k[@]}" get pods
  "${k[@]}" get events --sort-by=.lastTimestamp | tail -12
  exit 1
fi
helm upgrade check "$chart" "${opts[@]}" --set replicas.worker=2
for role in api worker scheduler; do
  "${k[@]}" rollout status "deployment/check-$role" --timeout=60s
done
"${k[@]}" get --raw /api/v1/namespaces/default/services/check-api:http/proxy/healthz
helm uninstall check --kubeconfig "$KUBECONFIG" --kube-context "kind-$cluster"
