//! Symmetric keys and the wrap domains they are sealed under.

use chacha20poly1305::ChaCha20Poly1305;
use chacha20poly1305::aead::{Aead, KeyInit};
use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::CryptoError;

/// A 32-byte symmetric key: a per-blob key, a photo metadata key, a library
/// key. Zeroized on drop; never printed.
#[derive(Clone, PartialEq, Eq, Zeroize, ZeroizeOnDrop)]
pub struct SymKey([u8; 32]);

impl SymKey {
    /// A fresh random key.
    pub fn generate() -> Self {
        SymKey(crate::rng::random_bytes())
    }

    /// A key from its bytes (read off the `x-hopnet-blob-key` header, or a
    /// test fixture).
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        SymKey(bytes)
    }

    /// The key's bytes. The one exit, for the thin-client header that
    /// carries a per-blob key to the node (RFC-014); callers must not
    /// persist them.
    pub fn expose_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Encrypt a small value under this key: ChaCha20-Poly1305, a fresh
    /// random 12-byte nonce, no associated data. Returns `(nonce,
    /// ciphertext)`; the caller stores the nonce beside it. FORMAT-FROZEN:
    /// every photo's metadata and every shared library's name is sealed
    /// this way.
    pub fn encrypt(&self, plaintext: &[u8]) -> Result<([u8; 12], Vec<u8>), CryptoError> {
        let nonce = crate::rng::random_bytes();
        let ct = self
            .cipher()
            .encrypt(&nonce.into(), plaintext)
            .map_err(|_| CryptoError::Encrypt)?;
        Ok((nonce, ct))
    }

    /// Decrypt a value sealed by [`SymKey::encrypt`].
    pub fn decrypt(&self, nonce: &[u8; 12], ciphertext: &[u8]) -> Result<Vec<u8>, CryptoError> {
        self.cipher()
            .decrypt(&(*nonce).into(), ciphertext)
            .map_err(|_| CryptoError::Decrypt)
    }

    fn cipher(&self) -> ChaCha20Poly1305 {
        ChaCha20Poly1305::new(&self.0.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Impact: photo metadata and library names already on disk were sealed
    // with these exact bytes; a change orphans them.
    // Should: decrypt a known value sealed under a fixed key and nonce.
    #[test]
    fn decrypts_a_frozen_value() {
        let key = SymKey::from_bytes([0x5A; 32]);
        let ct = hex::decode("356929fa499b4a25f6f7363627f6846d1d39969b537f504294ec5f63").unwrap();
        assert_eq!(key.decrypt(&[0x07; 12], &ct).unwrap(), b"Holiday 2026");
    }

    // Should: round-trip a value under a fresh nonce each time.
    // Should not: decrypt under another key.
    #[test]
    fn round_trips_with_fresh_nonces() {
        let key = SymKey::generate();
        let (n1, c1) = key.encrypt(b"metadata").unwrap();
        let (n2, _) = key.encrypt(b"metadata").unwrap();
        assert_ne!(n1, n2);
        assert_eq!(key.decrypt(&n1, &c1).unwrap(), b"metadata");
        assert!(SymKey::generate().decrypt(&n1, &c1).is_err());
    }
}

impl std::fmt::Debug for SymKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SymKey(..)")
    }
}

/// A wrap domain: the BLAKE3 contexts a wrap's key and nonce are derived
/// under. Frozen: a domain's strings never change; a new use mints a new
/// domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WrapDomain {
    key_context: &'static str,
    nonce_context: &'static str,
}

impl WrapDomain {
    /// The storage substrate's domain: every `blob_access` row, and the grants
    /// of the mesh key.
    pub const BLOB: WrapDomain = WrapDomain {
        key_context: "hopnet-storage key_wrap v1",
        nonce_context: "hopnet-storage wrap_nonce v1",
    };

    /// Per-photo metadata keys (`photo_metadata_access`).
    pub const PHOTO_METADATA: WrapDomain = WrapDomain {
        key_context: "hopnet-photos metadata_key v1",
        nonce_context: "hopnet-photos metadata_nonce v1",
    };

    /// Shared-library keys; the wrap id is the library id.
    pub const PHOTO_LIBRARY: WrapDomain = WrapDomain {
        key_context: "hopnet-photos library_key v1",
        nonce_context: "hopnet-photos library_nonce v1",
    };

    /// Drive share display-name keys; the wrap id is the share's file id.
    /// The v0 ECIES display names (`open_display_name_v0`) predate it.
    pub const DRIVE_DISPLAY_NAME: WrapDomain = WrapDomain {
        key_context: "hopnet-drive display_name_key v1",
        nonce_context: "hopnet-drive display_name_nonce v1",
    };

    /// Private keys of groups ([`crate::GroupCustody`]); the wrap id is
    /// derived from the group's public key. The mesh key predates it.
    pub const GROUP_KEY: WrapDomain = WrapDomain {
        key_context: "hopnet-crypto group_key wrap v1",
        nonce_context: "hopnet-crypto group_key nonce v1",
    };

    pub(crate) fn key_context(&self) -> &'static str {
        self.key_context
    }

    pub(crate) fn nonce_context(&self) -> &'static str {
        self.nonce_context
    }
}
