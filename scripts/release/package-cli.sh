#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
version=${1:?Supply vMAJOR.MINOR.PATCH}
[[ $version =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || exit 2
shift
if [[ $# == 0 ]]; then set -- linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64; fi
mkdir -p dist
out=$PWD/dist
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
for target in "$@"; do
  ext=
  case $target in
    linux/amd64|linux/arm64|darwin/amd64|darwin/arm64) ;;
    windows/amd64) ext=.exe ;;
    *) echo "Unsupported platform $target" >&2; exit 2 ;;
  esac
  name="harness-$version-${target%/*}-${target#*/}"
  mkdir "$scratch/$name"
  CGO_ENABLED=0 GOOS="${target%/*}" GOARCH="${target#*/}" go build -trimpath \
    -ldflags "-s -w -X go-sre-harness/internal/app.Version=$version" \
    -o "$scratch/$name/harness$ext" ./cmd/harness
  cp LICENSE README.md README.zh-CN.md "$scratch/$name/"
  if [[ $ext == .exe ]]; then
    (cd "$scratch" && zip -qr "$name.zip" "$name" && mv "$name.zip" "$out/")
  else
    tar -C "$scratch" -czf "$out/$name.tar.gz" "$name"
  fi
done
