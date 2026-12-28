#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

for args in "untagged" "local:test linux/386" "local:test linux/amd64 -bad"; do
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
