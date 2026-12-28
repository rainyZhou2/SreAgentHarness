#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

if [[ $# -lt 1 || $# -gt 3 || $1 == -* || ! $1 =~ :[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$ ]]; then
  echo "Usage: $0 repository:tag [linux/amd64|linux/arm64] [version]" >&2
  exit 2
fi
export GOPROXY=off GOWORK=off
platform=${2:-linux/$(go env GOARCH)}
version=${3:-dev}
case "$platform" in
  linux/arm64|linux/amd64) ;;
  *) echo "Unsupported platform $platform" >&2; exit 2 ;;
esac
[[ $version =~ ^[[:alnum:]][[:alnum:]_.+-]{0,127}$ ]] || exit 2
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
go mod verify
go mod vendor -o "$scratch/vendor"
docker build --platform "$platform" --network=none --tag "$1" \
  --build-arg DEPS=vendored --build-context "gomodvendor=$scratch/vendor" \
  --build-arg "VERSION=$version" .
