#!/usr/bin/env bash
# RFC-029 S1 tripwire: no OpenSSL anywhere in the workspace.
#
# Every binary runs one TLS stack, rustls on the ring provider. native-tls
# (reqwest's `default-tls`) links OpenSSL beside it and wins as reqwest's
# default backend, and it blocks the static musl build the linux-artifact
# provider ships. This refuses a Cargo.lock that names either crate; the
# lockfile covers every target and feature combination, so one grep sees
# what a per-platform `cargo tree` would miss.
#
# On failure it prints who pulled the crate in. The usual fix is
# `default-features = false` on the offending reqwest, keeping the other
# defaults explicitly (see the root Cargo.toml).
set -euo pipefail

cd "$(dirname "$0")/.."

found=$(grep -E '^name = "(openssl-sys|native-tls)"$' Cargo.lock || true)
if [ -z "$found" ]; then
    echo "no-openssl tripwire: ok"
    exit 0
fi

echo "no-openssl tripwire: Cargo.lock names a forbidden crate (RFC-029 S1):" >&2
echo "$found" >&2
for crate in openssl-sys native-tls; do
    if grep -q "^name = \"$crate\"$" Cargo.lock; then
        echo "--- dependents of $crate:" >&2
        cargo tree --workspace --target all -e normal,build,dev -i "$crate" >&2 || true
    fi
done
exit 1
