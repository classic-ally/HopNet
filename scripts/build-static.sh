#!/usr/bin/env bash
# Build the static musl `hopnet` release assets (RFC-029 S2) on this
# machine: any Linux host with Nix, either architecture (both targets are
# cross built, so an x86_64 laptop produces the aarch64 asset too).
#
# Each binary is checked to answer exactly the workspace version (the
# foreign architecture under qemu user emulation), then copied out as
#   $OUT/hopnet-v<version>-<target>        (default OUT: dist/static)
#   $OUT/hopnet-v<version>-<target>.sha256 (sha256sum format)
# The .sha256 files are informational until the release manifest and
# its envelopes land (RFC-029 S3).
#
# Usage: scripts/build-static.sh [--target x86_64|aarch64]
set -euo pipefail

archs=(x86_64 aarch64)
while [ $# -gt 0 ]; do
    case "$1" in
    --target)
        case "${2:-}" in
        x86_64 | aarch64) archs=("$2") ;;
        *)
            echo "--target takes x86_64 or aarch64" >&2
            exit 2
            ;;
        esac
        shift 2
        ;;
    -h | --help)
        sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'
        exit 0
        ;;
    *)
        echo "unknown argument: $1 (see --help)" >&2
        exit 2
        ;;
    esac
done

root="$(git rev-parse --show-toplevel)"
out="${OUT:-$root/dist/static}"

case "$(uname -m)" in
x86_64) system="x86_64-linux" ;;
aarch64 | arm64) system="aarch64-linux" ;;
*)
    echo "unsupported build arch $(uname -m)" >&2
    exit 1
    ;;
esac
if [ "$(uname -s)" != "Linux" ]; then
    echo "static builds need a Linux host (or a Linux remote builder)" >&2
    exit 1
fi

installables=()
for arch in "${archs[@]}"; do
    installables+=(
        "$root#packages.$system.hopnet-static-$arch"
        "$root#checks.$system.hopnet-static-$arch-version"
    )
done

echo "==> building ${archs[*]} ($system host)"
# One invocation so the targets build in parallel; the lookups below
# are then cache hits.
nix build --no-link "${installables[@]}"

mkdir -p "$out"
for arch in "${archs[@]}"; do
    pkg="$(nix build --no-link --print-out-paths "$root#packages.$system.hopnet-static-$arch")"
    version="$(cat "$(nix build --no-link --print-out-paths "$root#checks.$system.hopnet-static-$arch-version")")"
    asset="hopnet-v$version-$arch-unknown-linux-musl"
    install -m 0755 "$pkg/bin/hopnet" "$out/$asset"
    (cd "$out" && sha256sum "$asset" >"$asset.sha256")
    printf '==> %s  %s  %s\n' "$out/$asset" "$(numfmt --to=iec "$(stat -c %s "$out/$asset")")" "v$version"
done
