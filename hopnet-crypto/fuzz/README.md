# hopnet-crypto fuzz targets

One target per decoder: `grant`, `public_key`, `sig`,
`key_commitment`. Each asserts the
decoder never panics and that whatever decodes re-encodes to the same bytes.
CI covers the same properties with proptest (`src/proptests.rs`); these run
without a time budget and need a nightly toolchain:

    nix shell nixpkgs#cargo-fuzz nixpkgs#rustup --command sh -c \
      'rustup toolchain install nightly --profile minimal &&
       cargo +nightly fuzz run grant -- -max_total_time=300'

This directory is its own workspace (its `Cargo.lock` is not committed), so
the root build never compiles libfuzzer.
