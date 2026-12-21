//! Fingerprint keys: keyed BLAKE3 over a stable identifier, so replicated
//! state carries no unkeyed function of it (RFC-014). FORMAT-FROZEN: every
//! committed `cloud_fingerprint` is under these derivations.

use zeroize::Zeroizing;

use crate::SymKey;

const LIBRARY_CONTEXT: &str = "hopnet photos cloud fingerprint library v1";

/// A fingerprint key. Hashes identifiers; never yields its key.
#[derive(Clone)]
pub struct FingerprintKey(Zeroizing<[u8; 32]>);

impl FingerprintKey {
    pub(crate) fn new(key: [u8; 32]) -> Self {
        FingerprintKey(Zeroizing::new(key))
    }

    /// A shared library's fingerprint key, derived from the library key so
    /// every member computes the same fingerprint for one asset.
    pub fn for_library(library_key: &SymKey) -> Self {
        let mut hasher = blake3::Hasher::new_derive_key(LIBRARY_CONTEXT);
        hasher.update(library_key.expose_bytes());
        FingerprintKey::new(*hasher.finalize().as_bytes())
    }

    /// The fingerprint of `id`.
    pub fn hash(&self, id: &[u8]) -> [u8; 32] {
        *blake3::keyed_hash(&self.0, id).as_bytes()
    }
}

impl std::fmt::Debug for FingerprintKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FingerprintKey(..)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Impact: the frozen vector from hopnet-photos-core's
    // derive_library_fingerprint_key; a drift silently stops shared-library
    // dedupe from matching committed rows.
    // Should: derive the library fingerprint key exactly as photos-core did.
    #[test]
    fn library_key_golden() {
        // photos-core's pinned derivation of library key [0x5A; 32].
        let pinned: [u8; 32] = [
            212, 198, 80, 142, 123, 45, 135, 91, 134, 83, 45, 244, 44, 92, 26, 71, 203, 237, 80,
            148, 73, 251, 218, 235, 19, 141, 200, 102, 154, 108, 102, 166,
        ];
        let key = FingerprintKey::for_library(&SymKey::from_bytes([0x5A; 32]));
        assert_eq!(
            key.hash(b"cloud-id"),
            *blake3::keyed_hash(&pinned, b"cloud-id").as_bytes()
        );
    }
}
