#!/usr/bin/env bash
set -euo pipefail
version=${1:?Supply vMAJOR.MINOR.PATCH}
[[ $version =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || exit 2
case $(uname -s) in
  Darwin) os=darwin ;;
  Linux) os=linux ;;
  *) echo "Download the Windows zip from Releases" >&2; exit 2 ;;
esac
case $(uname -m) in
  arm64|aarch64) arch=arm64 ;;
  x86_64|amd64) arch=amd64 ;;
  *) echo "Unsupported architecture" >&2; exit 2 ;;
esac
name="harness-$version-$os-$arch"
dir=${HARNESS_BIN_DIR:-"$HOME/.local/bin"}
scratch=$(mktemp -d)
staged=
cleanup() {
  rm -rf -- "$scratch"
  if [[ -n $staged ]]; then rm -f -- "$staged"; fi
}
trap cleanup EXIT
for file in "$name.tar.gz" SHA256SUMS.txt; do
  if [[ -n ${HARNESS_RELEASE_DIR:-} ]]; then
    cp "$HARNESS_RELEASE_DIR/$file" "$scratch/$file"
  else
    curl --proto '=https' --proto-redir '=https' -fsSL --retry 2 --max-time 180 \
      "https://github.com/rainyZhou2/SreAgentHarness/releases/download/$version/$file" -o "$scratch/$file"
  fi
done
expected=$(awk -v file="$name.tar.gz" '$2==file {print $1}' "$scratch/SHA256SUMS.txt")
[[ $expected =~ ^[a-f0-9]{64}$ ]] || { echo 'Missing or ambiguous checksum' >&2; exit 1; }
if command -v sha256sum >/dev/null; then
  actual=$(sha256sum "$scratch/$name.tar.gz")
else
  actual=$(shasum -a 256 "$scratch/$name.tar.gz")
fi
[[ ${actual%% *} == "$expected" ]] || { echo 'SHA-256 mismatch' >&2; exit 1; }
mkdir -p "$dir"
[[ ! -d $dir/harness ]] || exit 1
staged=$(mktemp "$dir/.harness.XXXXXXXX")
tar -xzOf "$scratch/$name.tar.gz" "$name/harness" > "$staged"
chmod 755 "$staged"
reported=$("$staged" version)
[[ $reported == "harness $version "* ]] || { echo "Version mismatch" >&2; exit 1; }
mv -f "$staged" "$dir/harness"
staged=
echo "Installed $reported in $dir"
