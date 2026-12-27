#!/usr/bin/env bash
# Package a prebuilt llm-router binary into a per-OS zip distribution.
#
 #   scripts/package-zip.sh <os> <arch> [version]
 #     <os>      linux | darwin | windows
 #     <arch>    amd64 | arm64
 #     <version> optional; defaults to `git describe` (keeps the name in sync
 #               with the .deb when make passes $(VERSION))
 #
 # The matching cross-build (make build-<os>-<arch>) must have placed
 # bin/node-<os>-<arch>{,.exe} first. Output: dist/llm-router-<ver>_<os>_<arch>.zip
 #
 # Contents: binary + INSTALL.md + LICENSE + THIRD_PARTY_LICENSES. No certs are
 # shipped: each cluster generates its own with `-gen-certs` (the dev CA must
 # not be redistributed).
 set -euo pipefail

 usage() {
 	echo "usage: $0 <os> <arch> [version]" >&2
 	exit 2
 }

 if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
 	usage
 fi
 os="$1"; arch="$2"; ver="${3:-}"

 case "$os" in
 	linux | darwin | windows) ;;
 	*) echo "error: os must be linux|darwin|windows, got '$os'" >&2; exit 1 ;;
 esac

 case "$arch" in
 	amd64 | arm64) ;;
 	*) echo "error: arch must be amd64|arm64, got '$arch'" >&2; exit 1 ;;
 esac

 command -v zip >/dev/null || {
 	echo "error: zip not found (install zip)" >&2
 	exit 1
 }

 here=$(cd "$(dirname "$0")" && pwd)
 repo=$(cd "$here/.." && pwd)
 [ -n "$ver" ] || ver=$(git -C "$repo" describe --tags --always 2>/dev/null || \
 		git -C "$repo" rev-parse --short HEAD 2>/dev/null || echo "unknown")

ext=""
[ "$os" = windows ] && ext=.exe

bin="$repo/bin/node-$os-$arch$ext"
[ -f "$bin" ] || { echo "error: missing $bin (run 'make build-$os-$arch') first" >&2; exit 1; }

out="$repo/dist"
mkdir -p "$out"

name="llm-router-${ver}_$os-$arch"
zip="$out/$name.zip"
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT

cp "$bin" "$stage/llm-router$ext"
cp "$repo/packaging/install.md" "$stage/INSTALL.md"
cp "$repo/LICENSE" "$stage/LICENSE"
cp "$repo/THIRD_PARTY_LICENSES" "$stage/THIRD_PARTY_LICENSES"

( cd "$stage" && zip -X -9 -r "$zip" llm-router$ext INSTALL.md LICENSE THIRD_PARTY_LICENSES >/dev/null )

echo "built: $zip"
unzip -l "$zip" 2>/dev/null || true
