//! Symmetric keys and the wrap domains they are sealed under.

use zeroize::{Zeroize, ZeroizeOnDrop};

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
    /// The storage substrate's domain: every `blob_access` and
    /// `mesh_key_access` row.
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

    pub(crate) fn key_context(&self) -> &'static str {
        self.key_context
    }

    pub(crate) fn nonce_context(&self) -> &'static str {
        self.nonce_context
    }
}
