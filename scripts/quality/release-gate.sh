#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
out=.tmp/release-proof
mkdir -p "$out"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
if [[ $(git rev-parse --is-shallow-repository) != false ]]; then
  echo "Fetch full history and version tags before running the gate" >&2
  exit 2
fi
head=$(git rev-parse HEAD)
tags=$(git tag --merged HEAD --sort=-version:refname --list 'v*')
baseline=d23a0de21988a6c3d5e4a12513fbd559f55a6e77
while IFS= read -r tag; do
  [[ $tag =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || continue
  [[ $(git rev-parse "$tag^{commit}") != "$head" ]] || continue
  baseline=$tag
  break
done <<<"$tags"
base=$(git rev-parse "$baseline^{commit}")
git merge-base --is-ancestor "$base" HEAD
if [[ $base == "$head" && ( -n ${CI:-} || -z $(git status --porcelain) ) ]]; then
  echo "A distinct baseline revision is required" >&2
  exit 2
fi
printf 'baseline=%s\ncommit=%s\ncandidate=%s\n' "$baseline" "$base" "$(git describe --always --dirty --long --abbrev=40)" | tee "$out/revisions.txt"
git archive "$base" | tar -x -C "$scratch"
(cd "$scratch" && go build -buildvcs=false -o "$scratch/baseline" ./cmd/harness)
go build -o "$scratch/candidate" ./cmd/harness
"$scratch/baseline" validate-config -config "$scratch/deploy/harness.example.yaml" -tier local -format json > "$out/baseline.json"
"$scratch/candidate" validate-config -config deploy/harness.example.yaml -tier local -format json > "$out/candidate.json"
status=0
"$scratch/candidate" release-gate -baseline "$out/baseline.json" -candidate "$out/candidate.json" -format json > "$out/gate.json" || status=1
cat "$out/gate.json"
"$scratch/baseline" work-bench run "$scratch/bench/cases" -out "$out/previous.json" -write-baseline "$out/summary.json"
"$scratch/candidate" work-bench run "$scratch/bench/cases" -baseline "$out/summary.json" -out "$out/compatibility.json" || status=1
"$scratch/candidate" work-bench run bench/cases -out "$out/suite.json" || status=1
pressure="$scratch/pressure.json"
code=0
"$scratch/candidate" work-bench compare bench/cases/008_inference_ttft_queue_saturation.json \
  -variants bench/variants/inference-pressure.json -out "$pressure" || code=$?
[[ $code == 1 && -s $pressure ]] || { echo "Expected a negative-control report with exit 1" >&2; exit 1; }
cp "$pressure" "$out/pressure.json"
python3 scripts/quality/replay.py "$out" "$@" || status=1
exit "$status"
