#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $# -gt 1 || ( $# -eq 1 && $1 != --inventory ) ]]; then
  echo "Usage: $0 [--inventory]" >&2
  exit 2
fi
if [[ ${1:-} == --inventory ]]; then
  for tool in initdb pg_ctl openssl; do command -v "$tool" >/dev/null; done
fi
for tool in docker kubectl go; do command -v "$tool" >/dev/null; done
unset DOCKER_HOST DOCKER_TLS_VERIFY DOCKER_CERT_PATH KUBERNETES_MASTER HARNESS_KUBE_TEST_URL HARNESS_KUBE_TEST_SOCKET
export DOCKER_CONTEXT="$(docker context show)" KIND_EXPERIMENTAL_PROVIDER=docker
endpoint=$(docker context inspect "$DOCKER_CONTEXT" --format '{{.Endpoints.docker.Host}}')
[[ $endpoint == unix:///* ]] || { echo "Local Docker socket required" >&2; exit 2; }
node=${HARNESS_KIND_IMAGE:-kindest/node:v1.34.0@sha256:7416a61b42b1662ca6ca89f02028ac133a309a2a30ba309614e8ec94d976dc5a}
export HARNESS_SANDBOX_TEST_IMAGE=${HARNESS_SANDBOX_TEST_IMAGE:-alpine:3.20}
for image in "$node" "$HARNESS_SANDBOX_TEST_IMAGE"; do
  docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
done
scratch=$(mktemp -d /tmp/harness-local.XXXXXXXX)
export KUBECONFIG="$scratch/config"
cluster="$(basename "$scratch" | tr '[:upper:]' '[:lower:]' | tr . -)"
started=0
cleanup() {
  if [[ $started == 1 ]]; then
    kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG"
  fi
  rm -f -- "$scratch/kind" "$KUBECONFIG" "$scratch/docker.log" "$scratch/kubernetes.log"
  rmdir "$scratch"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
go test -count=1 -v ./internal/sandbox -run '^TestDockerIntegration$' | tee "$scratch/docker.log"
grep -q '^--- PASS: TestDockerIntegration ' "$scratch/docker.log"
if ! command -v kind >/dev/null; then
  GOBIN="$scratch" go install sigs.k8s.io/kind@v0.30.0
  export PATH="$scratch:$PATH"
fi
existing=$(kind get clusters)
if grep -qxF "$cluster" <<<"$existing"; then exit 2; fi
started=1
kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --image "$node" --wait 150s
admin=(kubectl --context="kind-$cluster")
server=$("${admin[@]}" config view --minify -o jsonpath='{.clusters[0].cluster.server}')
[[ $server == https://127.0.0.1:* ]] || exit 2
ns=harness-acceptance
"${admin[@]}" create namespace "$ns"
"${admin[@]}" label namespace "$ns" pod-security.kubernetes.io/enforce=restricted
scoped=("${admin[@]}" --namespace="$ns")
"${scoped[@]}" create serviceaccount acceptance
"${scoped[@]}" create role acceptance --verb=get,create,patch,delete --resource=deployments.apps
"${scoped[@]}" create rolebinding acceptance --role=acceptance --serviceaccount="$ns:acceptance"
token=$("${scoped[@]}" create token acceptance --duration=20m)
kubectl config set-credentials acceptance --token="$token"
unset token
kubectl config set-context acceptance --cluster="kind-$cluster" --user=acceptance
scripts/kubernetes-acceptance.sh --context acceptance --namespace "$ns" | tee "$scratch/kubernetes.log"
for suite in AcceptanceScope Deployment ScaleCompensation; do
  grep -q "^--- PASS: TestKubernetes${suite}AgainstAPIServer " "$scratch/kubernetes.log"
done
if [[ -n ${HARNESS_INCIDENT_GATEWAY:-} ]]; then
  grep -q 'incident gateway and deployment readback completed' "$scratch/kubernetes.log"
fi
if [[ ${1:-} == --inventory ]]; then
  (
    umask 077
    unset HARNESS_INVENTORY_CHILD HARNESS_INVENTORY_CHILD_SCHEMA
    lab=$(mktemp -d /tmp/harness-inventory.XXXXXXXX)
    cleanup_inventory() {
      if [[ -e $lab/db/postmaster.pid ]]; then
        pg_ctl -D "$lab/db" -m fast -w stop || return
      fi
      rm -rf -- "$lab"
    }
    trap cleanup_inventory EXIT
    initdb -U postgres -D "$lab/db" -A trust --locale=C -E UTF8 >"$lab/init.log"
    pg_ctl -D "$lab/db" -l "$lab/db.log" -o "-c listen_addresses='' -k $lab -p 55493" -w start
    "${admin[@]}" create clusterrole inventory-watch --verb=list,watch --resource=nodes,pods
    "${admin[@]}" create clusterrole inventory-identity --verb=get --resource=namespaces --resource-name=kube-system
    for replica in a b; do
      name="inventory-$replica"
      "${scoped[@]}" create serviceaccount "$name"
      for role in inventory-watch inventory-identity; do
        "${admin[@]}" create clusterrolebinding "$role-$replica" --clusterrole="$role" --serviceaccount="$ns:$name"
      done
      "${scoped[@]}" create token "$name" --duration=10m >"$lab/$replica"
    done
    "${admin[@]}" config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' |
      openssl base64 -d -A >"$lab/ca.crt"
    uid=$("${admin[@]}" get namespace kube-system -o jsonpath='{.metadata.uid}')
    [[ -s $lab/ca.crt && -n $uid ]]
    HARNESS_INVENTORY_TEST_UID="$uid" HARNESS_KUBE_TEST_URL="$server" HARNESS_KUBE_TEST_CA_FILE="$lab/ca.crt" \
      HARNESS_KUBE_TEST_TOKEN_FILE="$lab/a" HARNESS_KUBE_TEST_TOKEN_FILE_B="$lab/b" KUBECONFIG=/dev/null \
      HARNESS_PG_TEST_URL="postgres://postgres@localhost:55493/postgres?host=$lab&sslmode=disable" \
      go test -timeout 150s -count=1 -race -tags=integration -v -run '^TestInventoryLiveTakeover$' ./plugins/sre |
      tee "$lab/handoff.log"
    grep -q '^--- PASS: TestInventoryLiveTakeover ' "$lab/handoff.log"
  )
fi
