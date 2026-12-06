#!/usr/bin/env bash
set -euo pipefail

usage() {
  printf 'Usage: %s --context CONTEXT --namespace NAMESPACE [--api-only]\n' "$0"
}

context=
namespace=
convergence=1
while (($#)); do
  case "$1" in
    --context|--namespace)
      if (($# < 2)); then
        usage >&2
        exit 2
      fi
      if [[ $1 == --context ]]; then
        context=$2
      else
        namespace=$2
      fi
      shift 2
      ;;
    --api-only)
      convergence=0
      shift
      ;;
    --help)
      usage
      exit
      ;;
    *)
      usage >&2
      exit 2
      ;;
  esac
done
if [[ -z $context || ! $namespace =~ ^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$ ]]; then
  usage >&2
  exit 2
fi

kubectl_context=(kubectl --context="$context" --namespace="$namespace")
for verb in get create patch delete; do
  if ! "${kubectl_context[@]}" --request-timeout=15s auth can-i "$verb" deployments.apps --quiet; then
    printf 'Kubernetes acceptance requires %s on apps/v1 deployments in %s\n' "$verb" "$namespace" >&2
    exit 1
  fi
done

cd "$(dirname "$0")/.."
proxy_dir=$(mktemp -d /tmp/harness-kube-acceptance.XXXXXX)
socket=$proxy_dir/api.sock
proxy_log=$proxy_dir/proxy.log
proxy_pid=
cleanup() {
  if [[ -n $proxy_pid ]]; then
    kill "$proxy_pid" 2>/dev/null || true
    wait "$proxy_pid" 2>/dev/null || true
  fi
  rm -f "$socket" "$proxy_log"
  rmdir "$proxy_dir"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${kubectl_context[@]}" proxy --unix-socket="$socket" --append-server-path \
  --accept-paths="^/apis/apps/v1/namespaces/$namespace/deployments(/harness-p0-[a-z0-9-]+)?$" \
  >"$proxy_log" 2>&1 &
proxy_pid=$!
for attempt in {1..50}; do
  [[ -S $socket ]] && break
  kill -0 "$proxy_pid" 2>/dev/null || break
  sleep 0.2
done
if [[ ! -S $socket ]]; then
  cat "$proxy_log" >&2
  exit 1
fi

unset HARNESS_KUBE_TEST_URL
export HARNESS_KUBE_TEST_SOCKET="$socket" HARNESS_KUBE_TEST_NAMESPACE="$namespace"
export HARNESS_KUBE_TEST_REQUIRED=1 HARNESS_KUBE_TEST_CONVERGENCE="$convergence"
go test -tags=integration -count=1 -v -run '^TestKubernetes.*AgainstAPIServer$' ./plugins/sre
