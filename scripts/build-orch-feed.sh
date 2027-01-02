#!/usr/bin/env bash
# Build the release feed the orchestrator's launcher scenarios stage from
# (RFC-029 S8): two releases of the next version (nix/next-version.nix),
# laid out as static files shaped like Forgejo's releases API, for a
# busybox httpd on the mesh network to serve as http://feed:8080/.
#
#   $OUT/good/    the real next static binary (hopnet-static-x86_64-next)
#   $OUT/broken/  a stub that answers --version and --suites (as one that
#                 retires X25519 for writing) and exits 101 otherwise,
#                 a release that dies at boot
#
# Each tree holds releases/index.html (the release list, what
# .../releases answers after busybox's redirect), releases/tags/v<next>
# (the release, its assets' URLs under http://feed:8080/<tree>/assets/),
# and assets/: the core manifest and the binary, each with the envelope
# the real `hopnet-release assemble` writes, verified with
# `hopnet-release verify` as a node staging them would.
#
# x86_64 hosts only (the scenarios run x86_64 containers).
#
# Usage: scripts/build-orch-feed.sh
#   OUT=dir overrides the output directory (default dist/orch-feed).
set -euo pipefail

die() {
    echo "build-orch-feed: $*" >&2
    exit 1
}

case "${1:-}" in
"") ;;
-h | --help)
    sed -n '2,22p' "$0" | sed 's/^# \{0,1\}//'
    exit 0
    ;;
*) die "unknown argument: $1 (see --help)" ;;
esac
[ "$(uname -m)" = x86_64 ] || die "x86_64 hosts only"

root="$(git rev-parse --show-toplevel)"
out="${OUT:-$root/dist/orch-feed}"
next="$(nix eval --raw --file "$root/nix/next-version.nix")"
target=x86_64-unknown-linux-musl
asset="hopnet-v$next-$target"
core="hopnet-release-v$next.json"
# Stand-ins, as in nix/upgrade-vm-test.nix: linux-artifact reads the
# binary, not the source, so nothing checks the rev or narHash.
rev=0123456789abcdef0123456789abcdef01234567
nar_hash="sha256-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="

echo "==> hopnet-static-x86_64-next ($next)"
static="$(nix build --no-link --print-out-paths "$root#hopnet-static-x86_64-next")"
answered="$("$static/bin/hopnet" --version)"
[ "$answered" = "$next" ] || die "the next binary answers $answered, not $next"

hopnet_release() {
    nix develop "$root" --command \
        cargo run --quiet --manifest-path "$root/Cargo.toml" \
        -p hopnet-common --bin hopnet-release -- "$@"
}

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

rm -rf "$out"
for tree in good broken; do
    echo "==> $tree"
    mkdir -p "$tmp/$tree"
    case "$tree" in
    good) install -m 0755 "$static/bin/hopnet" "$tmp/$tree/$asset" ;;
    broken)
        cat >"$tmp/$tree/$asset" <<EOF
#!/bin/sh
# A release that dies at boot (build-orch-feed.sh): it passes staging's
# --version and --suites checks, then exits as a panic would.
if [ "\${1:-}" = "--version" ]; then
    echo "$next"
    exit 0
fi
if [ "\${1:-}" = "--suites" ]; then
    echo '{"kem_write_floor":2,"kem_read_floor":0}'
    exit 0
fi
echo "broken release $next: dying at boot" >&2
exit 101
EOF
        chmod 0755 "$tmp/$tree/$asset"
        ;;
    esac

    assets="$out/$tree/assets"
    hopnet_release assemble --version "$next" --rev "$rev" \
        --nar-hash "$nar_hash" --out "$assets" "$tmp/$tree/$asset"
    hopnet_release verify --version "$next" "$assets"

    # The list carries each release's assets as Forgejo's does: the
    # provider offers only releases whose list entry has them.
    release="{\"tag_name\":\"v$next\",\"assets\":["
    sep=""
    for name in "$core" "$core.sig" "$asset" "$asset.sig"; do
        release+="$sep{\"name\":\"$name\",\"browser_download_url\":\"http://feed:8080/$tree/assets/$name\"}"
        sep=","
    done
    release+="]}"
    mkdir -p "$out/$tree/releases/tags"
    printf '[%s]\n' "$release" >"$out/$tree/releases/index.html"
    printf '%s\n' "$release" >"$out/$tree/releases/tags/v$next"
done
echo "==> feed in $out (serve it as http://feed:8080/)"
