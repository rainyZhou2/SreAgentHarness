#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
version=${1:?Supply version}
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
export HARNESS_BIN_DIR="$scratch/bin" HARNESS_RELEASE_DIR="$scratch"
cp dist/harness-"$version"-*.tar.gz "$scratch/"
(cd "$scratch" && shasum -a 256 ./*.tar.gz | sed 's|  \./|  |' > SHA256SUMS.txt)
scripts/install.sh "$version"
for file in "$scratch"/*.tar.gz; do printf 'corrupt' >> "$file"; done
if scripts/install.sh "$version" 2>"$scratch/error"; then exit 1; fi
grep -q 'SHA-256 mismatch' "$scratch/error"
"$scratch/bin/harness" version
