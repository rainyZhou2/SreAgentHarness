#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

if [[ $# -lt 1 || $# -gt 2 || $1 == -* || ! $1 =~ :[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$ ]]; then
  printf 'Usage: %s repository:tag [linux/amd64|linux/arm64]\n' "$0" >&2
  exit 2
fi
image=$1
export GOPROXY=off
platform=${2:-linux/$(go env GOARCH)}
case "$platform" in
  linux/arm64|linux/amd64) ;;
  *) echo "Unsupported observer platform $platform" >&2; exit 2 ;;
esac
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
CGO_ENABLED=0 GOOS=linux GOARCH=${platform#*/} \
  go build -mod=readonly -trimpath -ldflags='-s -w' -o "$scratch/harness-observer" ./cmd/harness-observer
cp LICENSE "$scratch/"
docker build --platform "$platform" --network=none --tag "$image" --file - "$scratch" <<'DOCKERFILE'
FROM scratch
COPY harness-observer /harness-observer
COPY LICENSE /LICENSE
USER 65532:65532
EXPOSE 8443
ENTRYPOINT ["/harness-observer"]
DOCKERFILE
