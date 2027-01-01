//! Public keys and their identifiers (RFC-028 I6).

use crate::{CryptoError, Suite, suite::split_suite};

const KEY_ID_CONTEXT: &str = "hopnet-crypto key_id v1";

/// A public key of one suite. Recipients and signers are named by it, or by
/// its [`KeyId`]; never by raw bytes outside this crate.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct PublicKeyBundle {
    suite: Suite,
    bytes: Vec<u8>,
}

impl PublicKeyBundle {
    /// An X25519 key (suite 0 recipients: users, the mesh key).
    pub fn x25519_v1(bytes: [u8; 32]) -> Self {
        PublicKeyBundle {
            suite: Suite::X25519V1,
            bytes: bytes.to_vec(),
        }
    }

    /// An Ed25519 verifying key. Not validated here: [`crate::verify`]
    /// refuses keys that are not points.
    pub fn ed25519_v1(bytes: [u8; 32]) -> Self {
        PublicKeyBundle {
            suite: Suite::Ed25519V1,
            bytes: bytes.to_vec(),
        }
    }

    /// An X-Wing key made from its own seed, so known to be well formed.
    pub(crate) fn xwing768_v1(bytes: &[u8; crate::xwing::PUBLIC_KEY_LEN]) -> Self {
        PublicKeyBundle {
            suite: Suite::XWing768V1,
            bytes: bytes.to_vec(),
        }
    }

    /// An Ed25519 key followed by an ML-DSA-65 one.
    pub(crate) fn ed25519_mldsa65_v1(bytes: &[u8; crate::commitment::HYBRID_SIG_KEY_LEN]) -> Self {
        PublicKeyBundle {
            suite: Suite::Ed25519MlDsa65V1,
            bytes: bytes.to_vec(),
        }
    }

    /// The suite this key belongs to.
    pub fn suite(&self) -> Suite {
        self.suite
    }

    /// The identifier grants are addressed to.
    pub fn key_id(&self) -> KeyId {
        KeyId::of(self.suite, &self.bytes)
    }

    /// The raw 32 bytes of a suite-0 key, for today's tables and envelopes
    /// (`users.x25519_pubkey`, `blob_access.recipient_pubkey`). Gone once
    /// Phase 2 stores bundles.
    pub fn as_legacy_bytes(&self) -> Option<&[u8; 32]> {
        match self.suite {
            Suite::X25519V1 | Suite::Ed25519V1 => self.bytes.as_slice().try_into().ok(),
            _ => None,
        }
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Canonical encoding: `suite (u16 BE) ‖ key`.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(2 + self.bytes.len());
        out.extend_from_slice(&self.suite.code().to_be_bytes());
        out.extend_from_slice(&self.bytes);
        out
    }

    /// Decode the canonical encoding. The key length must match its suite, and
    /// a hybrid key must be one that can be sealed to: a member who published
    /// a broken one could otherwise stop every key change of their groups.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, CryptoError> {
        let (suite, key) = split_suite(bytes, "public key")?;
        if key.len() != suite.public_key_len()
            || (suite == Suite::XWing768V1 && !crate::xwing::is_public_key(key))
        {
            return Err(CryptoError::Malformed("public key"));
        }
        Ok(PublicKeyBundle {
            suite,
            bytes: key.to_vec(),
        })
    }
}

impl std::fmt::Debug for PublicKeyBundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PublicKeyBundle({:?}, {})", self.suite, self.key_id())
    }
}

/// A key's identifier: BLAKE3 `derive_key("hopnet-crypto key_id v1")` over
/// `suite (u16 BE) ‖ public key`. Wrap tables are keyed by it from Phase 2.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct KeyId([u8; 32]);

impl KeyId {
    fn of(suite: Suite, public_key: &[u8]) -> Self {
        let mut hasher = blake3::Hasher::new_derive_key(KEY_ID_CONTEXT);
        hasher.update(&suite.code().to_be_bytes());
        hasher.update(public_key);
        KeyId(*hasher.finalize().as_bytes())
    }

    /// The identifier's bytes.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// An identifier read back from storage.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        KeyId(bytes)
    }
}

impl std::fmt::Display for KeyId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&hex::encode(self.0))
    }
}

impl std::fmt::Debug for KeyId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "KeyId({})", &hex::encode(self.0)[..16])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Impact: KeyIds become wrap-table keys at Phase 2, and a snapshot
    // import derives them for legacy rows; one changed byte orphans every
    // grant.
    // Should: derive a key's identifier from its suite and bytes exactly as
    // frozen here.
    #[test]
    fn key_id_golden() {
        let id = PublicKeyBundle::x25519_v1([7u8; 32]).key_id();
        assert_eq!(
            id.to_string(),
            "96976a39bd9f48da03705cee464d98cf620e95f8d23a4e0a514bfa7216e98cfd"
        );
    }

    // Should: give the same bytes different identifiers under different suites.
    #[test]
    fn key_id_binds_the_suite() {
        assert_ne!(
            PublicKeyBundle::x25519_v1([7u8; 32]).key_id(),
            PublicKeyBundle::ed25519_v1([7u8; 32]).key_id()
        );
    }

    // Should: round-trip the canonical encoding.
    // Should not: accept a key whose length does not match its suite.
    #[test]
    fn bundle_encoding() {
        let pk = PublicKeyBundle::x25519_v1([9u8; 32]);
        let bytes = pk.to_bytes();
        assert_eq!(&bytes[..2], &[0, 0]);
        assert_eq!(PublicKeyBundle::from_bytes(&bytes), Ok(pk));
        assert_eq!(
            PublicKeyBundle::from_bytes(&bytes[..33]),
            Err(CryptoError::Malformed("public key"))
        );
        assert_eq!(
            PublicKeyBundle::from_bytes(&[0]),
            Err(CryptoError::Malformed("public key"))
        );
    }
}
