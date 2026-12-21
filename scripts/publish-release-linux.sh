#!/usr/bin/env bash
# Assemble a release's Linux assets (RFC-029 S3) on this machine and,
# with --upload, attach them to its Forgejo release: the core manifest
# and its envelope, then both static binaries (scripts/build-static.sh),
# each followed by its envelope. Run after pushing the tag; the macOS job
# (release-macos.yml) attaches its own assets independently.
#
# Everything is built from a throwaway worktree at the tag, including
# the manifest tool, so the assets describe exactly the tagged tree.
# Without --upload it stops after verifying the output (a dry run).
#
# Needs: Nix, and for --upload `fj` signed in to the forge.
#
# Usage: scripts/publish-release-linux.sh v<version> [--upload]
#   OUT=dir overrides the output directory (default dist/release/<tag>).
set -euo pipefail

die() {
    echo "publish-release-linux: $*" >&2
    exit 1
}

tag=""
upload=0
for arg in "$@"; do
    case "$arg" in
    --upload) upload=1 ;;
    -h | --help)
        sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'
        exit 0
        ;;
    v*) tag="$arg" ;;
    *) die "unknown argument: $arg (see --help)" ;;
    esac
done
[ -n "$tag" ] || die "usage: publish-release-linux.sh v<version> [--upload]"
version="${tag#v}"

root="$(git rev-parse --show-toplevel)"
repository="$(grep -m1 '^repository = "' "$root/Cargo.toml" | sed 's/^repository = "\(.*\)"$/\1/')"

# The manifest's rev must be the commit the forge's tag names.
rev="$(git -C "$root" rev-parse --verify --quiet "$tag^{commit}")" ||
    die "no local tag $tag"
remote_rev="$(git -C "$root" ls-remote origin "refs/tags/$tag^{}" | cut -f1)"
[ -n "$remote_rev" ] ||
    remote_rev="$(git -C "$root" ls-remote origin "refs/tags/$tag" | cut -f1)"
[ -n "$remote_rev" ] || die "$tag is not on origin; push the tag first"
[ "$remote_rev" = "$rev" ] || die "$tag is $rev here but $remote_rev on origin"

tag_version="$(git -C "$root" show "$rev:Cargo.toml" | grep -m1 '^version = "' | sed 's/^version = "\(.*\)"$/\1/')"
[ "$tag_version" = "$version" ] ||
    die "$tag's workspace version is $tag_version (RFC-026 S1: they must match)"

out="${OUT:-$root/dist/release/$tag}"
tmp="$(mktemp -d)"
cleanup() {
    git -C "$root" worktree remove --force "$tmp/src" 2>/dev/null || true
    rm -rf "$tmp"
}
trap cleanup EXIT

echo "==> $tag is $rev; worktree at the tag"
git -C "$root" worktree add --quiet --detach "$tmp/src" "$rev"
[ -x "$tmp/src/scripts/build-static.sh" ] ||
    die "$tag predates RFC-029's static builds (no scripts/build-static.sh)"
[ -f "$tmp/src/common/src/bin/hopnet-release.rs" ] ||
    die "$tag predates RFC-029's release manifest (no hopnet-release)"

echo "==> static binaries"
(cd "$tmp/src" && OUT="$out" scripts/build-static.sh)

echo "==> narHash of the tagged tree"
nar_hash="$(nix eval --raw --impure --expr \
    "(builtins.fetchTree \"git+file://$root?rev=$rev\").narHash")"
echo "$nar_hash"

# The tag's own hopnet-release, sharing this checkout's target dir.
hopnet_release() {
    CARGO_TARGET_DIR="$root/target" nix develop "$tmp/src" --command \
        cargo run --quiet --manifest-path "$tmp/src/Cargo.toml" \
        -p hopnet-common --bin hopnet-release -- "$@"
}

core="hopnet-release-v$version.json"
binaries=()
for target in x86_64-unknown-linux-musl aarch64-unknown-linux-musl; do
    binaries+=("hopnet-v$version-$target")
done

echo "==> manifest and envelopes"
hopnet_release assemble --version "$version" --rev "$rev" \
    --nar-hash "$nar_hash" --out "$out" "${binaries[@]/#/$out/}"
echo "==> verify, as a node staging $version would"
hopnet_release verify --version "$version" "$out"

if [ "$upload" -eq 0 ]; then
    echo "==> dry run: assets in $out (rerun with --upload to publish)"
    exit 0
fi

echo "==> uploading to $repository/releases/tag/$tag"
if ! fj release -C "$root" view "$tag" >/dev/null 2>&1; then
    fj release -C "$root" create --tag "$tag" "$tag"
fi

# An asset already attached (a rerun) is kept only if it is byte-identical.
attach() {
    local name="$1"
    local existing="$tmp/existing"
    if curl -fsSL -o "$existing" "$repository/releases/download/$tag/$name" 2>/dev/null; then
        cmp -s "$existing" "$out/$name" ||
            die "$name is already attached with different bytes; delete it first"
        echo "    $name (already attached)"
    else
        fj release -C "$root" asset create "$tag" "$out/$name" "$name" >/dev/null
        echo "    $name"
    fi
}

# Each envelope after its asset: an envelope's presence means its asset
# is complete.
attach "$core"
attach "$core.sig"
for binary in "${binaries[@]}"; do
    attach "$binary"
    attach "$binary.sig"
done
echo "==> done: $repository/releases/tag/$tag"
