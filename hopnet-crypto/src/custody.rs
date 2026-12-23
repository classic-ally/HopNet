//! Custody (RFC-028 I3): the only way to reach a secret. Host and
//! projection code hold an `Arc<dyn Custody>` and call operations on it;
//! under RFC-027 the same operations run on the client.

use crate::{
    CryptoError, FingerprintKey, Grant, KeyId, PathCipher, PublicKeyBundle, Sig, SymKey, WrapDomain,
};

/// Which fingerprint key a custody hands out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FingerprintScope {
    /// A user's personal photo library.
    PhotosPersonal,
}

/// Operations on held secrets. Every method that a custody cannot serve
/// (a mesh key has no path cipher) returns [`CryptoError::NotAvailable`].
pub trait Custody: Send + Sync {
    /// The key grants to this custody are sealed to (a user's
    /// `users.x25519_pubkey`, the mesh key).
    fn kem_key(&self) -> PublicKeyBundle;

    /// The keys this custody can open grants for.
    fn key_ids(&self) -> Vec<KeyId> {
        vec![self.kem_key().key_id()]
    }

    /// Open a grant addressed to one of [`Custody::key_ids`].
    fn open(
        &self,
        grant: &Grant,
        domain: &WrapDomain,
        id: &[u8; 16],
    ) -> Result<SymKey, CryptoError>;

    /// Open a grant and seal its key to someone else, without the key
    /// leaving custody's hands in between.
    fn rewrap(
        &self,
        grant: &Grant,
        domain: &WrapDomain,
        id: &[u8; 16],
        to: &PublicKeyBundle,
    ) -> Result<Grant, CryptoError> {
        crate::seal(domain, id, &self.open(grant, domain, id)?, to)
    }

    /// Sign `msg`.
    fn sign(&self, msg: &[u8]) -> Result<Sig, CryptoError>;

    /// The key [`Custody::sign`] signs with (a user's `users.pubkey`).
    fn sig_key(&self) -> Result<PublicKeyBundle, CryptoError>;

    /// The holder's drive path cipher.
    fn path_cipher(&self) -> Result<PathCipher, CryptoError>;

    /// A fingerprint key.
    fn fingerprint(&self, scope: FingerprintScope) -> Result<FingerprintKey, CryptoError>;

    /// Decrypt a drive share's display name sealed by
    /// [`crate::seal_display_name_v0`]. Frozen; it stays until Phase 7 for
    /// names sealed before Phase 2.
    fn open_display_name_v0(&self, ephemeral: &[u8], ct: &[u8]) -> Result<String, CryptoError>;
}
