#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

for args in "untagged" "local:test linux/386" "local:test linux/amd64 -bad" \
  "local:test linux/arm64 b77d7dc" "local:test linux/arm64 v1.2.3+build" \
  "local:test linux/amd64 v1.2.3-rc..1" "local:test linux/amd64 v1.2.3-rc.01"; do
  read -ra invalid <<< "$args"
  result=0
  scripts/release/package-harness.sh "${invalid[@]}" >/dev/null 2>&1 || result=$?
  [[ $result == 2 ]] || { echo "invalid argument check failed ($result)" >&2; exit 1; }
done
image="sre-harness-test:$(openssl rand -hex 8)"
scripts/release/package-harness.sh "$image" "linux/$(go env GOARCH)" v0.0.0
trap 'docker image rm "$image" >/dev/null' EXIT
[[ $(docker image inspect --format '{{.Config.User}}' "$image") == 65532:65532 ]]
docker run --rm --read-only --network none "$image" version | grep -F 'harness v0.0.0 '
docker run --rm --read-only --network none \
  -v "$PWD/deploy/harness.example.yaml:/tmp/check.yaml:ro" "$image" \
  validate-config -config /tmp/check.yaml -tier local -format json >/dev/null
