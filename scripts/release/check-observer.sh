#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

scratch=$(mktemp -d)
name="sre-observer-check-$(basename "$scratch" | tr '[:upper:]' '[:lower:]')"
image="$name:local"
container=
cleanup() {
  if [[ -n "$container" ]]; then docker rm -f "$container" >/dev/null; fi
  if docker image inspect "$image" >/dev/null 2>&1; then docker image rm "$image" >/dev/null; fi
  rm -rf -- "$scratch"
}
trap cleanup EXIT

for args in "untagged" "local:test linux/386"; do
  read -ra invalid <<< "$args"
  result=0
  scripts/release/package-observer.sh "${invalid[@]}" >"$scratch/invalid" 2>&1 || result=$?
  [[ $result == 2 ]]
done
scripts/release/package-observer.sh "$image"
[[ $(docker image inspect --format '{{.Config.User}}' "$image") == 65532:65532 ]]
opts=(--read-only --cap-drop=ALL --security-opt=no-new-privileges)
if docker run --rm --network none "${opts[@]}" "$image" 2>"$scratch/rejection"; then
  echo "Observer accepted a missing contract" >&2
  exit 1
fi
grep -q '/config/config.json' "$scratch/rejection"

helm template trial deploy/helm/experiment-observer --namespace lab \
  -f deploy/helm/experiment-observer/tests/values.yaml >"$scratch/chart.yaml"
ruby -ryaml -e 'puts YAML.load_stream(File.read(ARGV.first)).find { |d| d["kind"] == "ConfigMap" }.fetch("data").fetch("config.json")' \
  "$scratch/chart.yaml" >"$scratch/config.json"
openssl req -x509 -nodes -newkey rsa:2048 -days 1 -subj /CN=localhost -addext 'subjectAltName=IP:127.0.0.1' \
  -keyout "$scratch/tls.key" -out "$scratch/tls.crt" 2>"$scratch/openssl.log"
openssl rand -hex 32 >"$scratch/token"
# The unprivileged container must read these files. The parent stays mode 0700.
chmod 0444 "$scratch"/{tls.key,tls.crt,token,config.json}
container=$(docker run -d "${opts[@]}" --tmpfs /data:rw,noexec,nosuid,uid=65532,gid=65532,mode=0700 \
  -p 127.0.0.1::8443 \
  -v "$scratch/tls.key:/tls/tls.key:ro" -v "$scratch/tls.crt:/tls/tls.crt:ro" \
  -v "$scratch/tls.crt:/trust/ca.crt:ro" -v "$scratch/token:/auth/token:ro" \
  -v "$scratch/config.json:/config/config.json:ro" "$image")
endpoint="https://$(docker port "$container" 8443/tcp)"
probe=(curl --silent --show-error --noproxy '*' --cacert "$scratch/tls.crt" --connect-timeout 2 --max-time 3)
for path in readyz healthz; do
  "${probe[@]}" --fail --retry 4 --retry-all-errors --retry-max-time 15 "$endpoint/$path"
done
[[ $("${probe[@]}" -X POST -o /dev/null -w '%{http_code}' "$endpoint/v1/measure") == 401 ]]
printf 'Observer image, HTTPS readiness, liveness and authorization checks passed\n'
