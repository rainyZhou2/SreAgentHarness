#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
chart=deploy/helm/sre-agent-harness
helm lint --strict "$chart"
helm template check "$chart" | python3 -c '
import sys
data=sys.stdin.read()
for name, count in {"kind: Deployment":3, "kind: PodDisruptionBudget":3, "kind: Job":1, "kind: Service":1,
                    "automountServiceAccountToken: false":4, "readOnlyRootFilesystem: true":4,
                    "name: HARNESS_ACTIONS_ENABLED, value: \"false\"":3}.items():
    if data.count(name) != count:
        sys.exit("unexpected chart contract: " + name)'
helm template check "$chart" --set jetstreamReplicas=3 | python3 -c '
import sys
if sys.stdin.read().count("name: HARNESS_JETSTREAM_REPLICAS, value: \"3\"") != 3:
    sys.exit("expected JetStream replication on every runtime role")'
for setting in jetstreamReplicas=0 jetstreamReplicas=6 replicas.api=0 image.digest=invalid runtimeSecret=harness-migration; do
  if helm template check "$chart" --set "$setting" >/dev/null 2>&1; then
    echo "Unexpectedly accepted $setting" >&2
    exit 1
  fi
done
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
docker image inspect sre-harness-acceptance:local >/dev/null
kind create cluster --name "$cluster" --image "$node" --kubeconfig "$KUBECONFIG" --wait 150s
k=(kubectl --kubeconfig "$KUBECONFIG" --context "kind-$cluster")
[[ $("${k[@]}" config view --minify -o jsonpath='{.clusters[0].cluster.server}') == https://127.0.0.1:* ]] || exit 2
platform=$(docker image inspect "$node" --format '{{.Os}}/{{.Architecture}}')
docker image save --platform "$platform" -o "$scratch/images.tar" postgres:17-alpine nats:2.11-alpine sre-harness-acceptance:local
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
opts=(--kubeconfig "$KUBECONFIG" --kube-context "kind-$cluster" --set image.repository=sre-harness-acceptance --set image.tag=local --set image.pullPolicy=Never --wait --timeout 150s)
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
