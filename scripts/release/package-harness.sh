#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

if [[ $# -lt 1 || $# -gt 3 || $1 == -* || ! $1 =~ :[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$ ]]; then
  echo "Usage: $0 repository:tag [linux/amd64|linux/arm64] [dev|vMAJOR.MINOR.PATCH[-prerelease]]" >&2
  exit 2
fi
export GOPROXY=off GOWORK=off
platform=${2:-linux/$(go env GOARCH)}
version=${3:-dev}
case "$platform" in
  linux/arm64|linux/amd64) ;;
  *) echo "Unsupported platform $platform" >&2; exit 2 ;;
esac
number='(0|[1-9][0-9]*)'
identifier="($number|[0-9A-Za-z-]*[A-Za-z-][0-9A-Za-z-]*)"
core="^v?$number\\.$number\\.$number(-$identifier(\\.$identifier)*)?$"
if [[ $version != dev && ( ${#version} -gt 128 || ! $version =~ $core ) ]]; then
  echo "Invalid plugin core version. Use dev or vMAJOR.MINOR.PATCH with an optional prerelease." >&2
  exit 2
fi
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
go mod verify
go mod vendor -o "$scratch/vendor"
docker build --platform "$platform" --network=none --tag "$1" \
  --build-arg DEPS=vendored --build-context "gomodvendor=$scratch/vendor" \
  --build-arg "VERSION=$version" .
