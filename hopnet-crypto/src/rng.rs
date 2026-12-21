//! The crate's one source of randomness: the OS generator.

use rand_core::{OsRng, RngCore};

pub(crate) fn random_bytes<const N: usize>() -> [u8; N] {
    let mut out = [0u8; N];
    OsRng.fill_bytes(&mut out);
    out
}
