#!/usr/bin/env bash
# Build a Debian .deb for llm-router from a prebuilt binary.
#
#   scripts/package-linux.sh <binary> <version> <dpkg-arch> [out-dir]
#
# dpkg-arch is the dpkg triplet (amd64, arm64, ...), already mapped by the caller
# from the Go GOARCH. The script is deb-only; rpm packaging is a follow-up.
#
# Layout installed:
#    /usr/bin/llm-router
#    /lib/systemd/system/llm-router.service
#    /etc/default/llm-router          (operator-edited config template)
#    /usr/share/doc/llm-router/copyright  (MIT LICENSE)
#    /usr/share/doc/llm-router/THIRD_PARTY_LICENSES
# postinst creates /etc/llm-router (certs/secrets dir).
#
# The .deb is root-owned. Non-root builds run their staging under fakeroot so
# the archive carries 0/0 ownership (lintian: wrong-file-owner) without root on
# the building host.
set -euo pipefail

usage() {
	echo "usage: $0 <binary> <version> <dpkg-arch> [out-dir]" >&2
	exit 2
}

[ $# -ge 3 ] || usage
bin="$1"; version="$2"; arch="$3"; out="${4:-}"; [ -n "$out" ] || out="."

# Build root-owned without real root: re-exec under fakeroot unless we already
# are root, or fakeroot is unavailable (dev host: the .deb then keeps the
# builder uid — acceptable out of tree).
if [ "${LLMR_FAKE:-}" != 1 ] && [ "$(id -u)" -ne 0 ]; then
	if command -v fakeroot >/dev/null; then
		exec env LLMR_FAKE=1 fakeroot "$0" "$@"
	fi
fi

command -v dpkg-deb >/dev/null || {
	echo "error: dpkg-deb not found (build the deb on a Debian-family host)" >&2
	exit 1
}
[ -f "$bin" ] || { echo "error: binary not found: $bin" >&2; exit 1; }

 here=$(cd "$(dirname "$0")" && pwd)
 repo=$(cd "$here/.." && pwd)
 pkg=llm-router

 # dpkg-deb requires the Version field (and the .deb filename) to start with a
 # digit; a bare git hash (untagged checkout) or a leading-v tag (v1.2.3)
 # doesn't. Strip one leading v/V and, if it still starts with a letter, prefix
 # a Debian-valid upstream so the field is well-formed (ac29362 -> 0.0.0-
 # ac29362, v1.2.3 -> 1.2.3). This is deb-only formatting; the zip/binary keep
 # the raw release identity.
 version=${version#v}
 version=${version#V}
 case "$version" in
 	[0-9]*) ;;
 	*) version="0.0.0-$version" ;;
 esac

 deb="$out/${pkg}_${version}_${arch}.deb"

root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT

mkdir -p \
	"$root/usr/bin" \
	"$root/lib/systemd/system" \
	"$root/etc/default" \
	"$root/usr/share/doc/$pkg" \
	"$root/DEBIAN"

# install -D creates the parent dirs; -o/-g 0 is a no-op on a real-root or
# fakeroot build (id -u == 0 there) and skipped on a dev build.
own=()
[ "$(id -u)" = 0 ] && own=(-o 0 -g 0)

install "${own[@]}" -D -m 0755 "$bin" "$root/usr/bin/llm-router"
install "${own[@]}" -D -m 0644 "$repo/packaging/llm-router.service" \
	"$root/lib/systemd/system/llm-router.service"
install "${own[@]}" -D -m 0644 "$repo/packaging/llm-router.conf" \
	"$root/etc/default/llm-router"
[ -f "$repo/LICENSE" ] &&
	install "${own[@]}" -D -m 0644 "$repo/LICENSE" \
					"$root/usr/share/doc/$pkg/copyright"
[ -f "$repo/THIRD_PARTY_LICENSES" ] &&
	install "${own[@]}" -D -m 0644 "$repo/THIRD_PARTY_LICENSES" \
					"$root/usr/share/doc/$pkg/THIRD_PARTY_LICENSES"

# A valid Debian-format changelog, max-compressed with no stored name/mtime
# (-9 -n), 0644.
cat >"$root/usr/share/doc/$pkg/changelog" <<CHGLOG
${pkg} (${version}) unstable; urgency=low

  * Initial packaged build.

 -- Maintainers <maintainers@example.com>  $(date -u '+%a, %d %b %Y %H:%M:%S +0000')
CHGLOG
gzip -9 -n "$root/usr/share/doc/$pkg/changelog"
chmod 0644 "$root/usr/share/doc/$pkg/changelog.gz"
rm -f "$root/usr/share/doc/$pkg/changelog"

cat >"$root/DEBIAN/control" <<EOF
Package: ${pkg}
Version: ${version}
Section: net
Priority: optional
Architecture: ${arch}
Depends: systemd
Maintainer: llm-router <maintainers@example.com>
Description: HTTP-to-QUIC mTLS proxy and cluster node
 Exposes a remote Ollama instance as if it were local, with mDNS peer
 discovery, per-node SQLite state, and an LWW-replicated routing table.
EOF

# Conffile (absolute path): operator edits this, never overwritten on upgrade.
echo "/etc/default/llm-router" >"$root/DEBIAN/conffiles"

# Normalise dir perms in the staging tree: a temp dir's inherited mode
# (0700/0775) confuses lintian; Debian expects 0755 for system dirs.
find "$root" -type d -exec chmod 0755 {} +

# postinst: create the cert/secret dir the service expects and enable the
# unit. Runs as root on the target; systemctl enable is best-effort.
cat >"$root/DEBIAN/postinst" <<'EOF'
#!/bin/sh
set -e
install -d -o root -g root -m 0755 /etc/llm-router
systemctl enable llm-router.service >/dev/null 2>&1 || true
exit 0
EOF
chmod 0755 "$root/DEBIAN/postinst"

dpkg-deb -Z xz -b "$root" "$deb"
echo "built: $deb"
