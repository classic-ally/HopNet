//! Blob key grants: `blob_access` rows over hopnet-crypto (RFC-028).
//!
//! The fragment cipher, the keyed integrity hash and every wrap live in
//! hopnet-crypto; this module only converts between the replicated row
//! format and its in-memory [`Grant`]. Rows keep today's bytes
//! (`recipient_pubkey`, `ephemeral_pubkey`, 48-byte `wrapped_key`): the
//! suite-tagged encoding is Phase 2's format boundary.
//!
//! FORMAT-FROZEN: the golden vectors at the bottom pin the fragment
//! ciphertext every stored fragment was written in. Do not update them to
//! make a test pass.

use crate::error::StorageError;
use crate::types::{BlobAccess, BlobId};
use hopnet_crypto::{CryptoError, Custody, Grant, PublicKeyBundle, SymKey, WrapDomain};

impl BlobAccess {
    /// The row as a grant.
    pub fn grant(&self) -> Result<Grant, CryptoError> {
        Grant::from_x25519_v1(
            &self.recipient_pubkey,
            &self.ephemeral_pubkey,
            &self.wrapped_key,
        )
    }

    /// A row for `grant`, sealed to `recipient`. Suite 0 only until the
    /// Phase 2 row format carries a suite.
    pub fn from_grant(
        blob_id: BlobId,
        recipient: &PublicKeyBundle,
        grant: &Grant,
    ) -> Result<Self, CryptoError> {
        let unsupported = || CryptoError::UnsupportedSuite(recipient.suite().code());
        let recipient_pubkey = *recipient.as_legacy_bytes().ok_or_else(unsupported)?;
        let (ephemeral_pubkey, wrapped) = grant.to_x25519_v1().ok_or_else(unsupported)?;
        Ok(BlobAccess {
            blob_id,
            recipient_pubkey,
            ephemeral_pubkey,
            wrapped_key: wrapped.to_vec(),
        })
    }
}

impl crate::MeshKeyGrant {
    /// The row as a grant.
    pub fn grant(&self) -> Result<Grant, CryptoError> {
        Grant::from_x25519_v1(
            &self.recipient_pubkey,
            &self.ephemeral_pubkey,
            &self.wrapped_privkey,
        )
    }

    /// A row for `grant`, sealed to `recipient`. Suite 0 only until the
    /// Phase 2 row format carries a suite.
    pub fn from_grant(recipient: &PublicKeyBundle, grant: &Grant) -> Result<Self, CryptoError> {
        let unsupported = || CryptoError::UnsupportedSuite(recipient.suite().code());
        let recipient_pubkey = *recipient.as_legacy_bytes().ok_or_else(unsupported)?;
        let (ephemeral_pubkey, wrapped) = grant.to_x25519_v1().ok_or_else(unsupported)?;
        Ok(crate::MeshKeyGrant {
            recipient_pubkey,
            ephemeral_pubkey,
            wrapped_privkey: wrapped.to_vec(),
        })
    }
}

/// Seal a per-blob key to a recipient: the replicable `blob_access` row.
pub fn wrap_blob_key(
    blob_id: &BlobId,
    recipient: &PublicKeyBundle,
    per_blob_key: &SymKey,
) -> Result<BlobAccess, StorageError> {
    let grant = hopnet_crypto::seal(
        &WrapDomain::BLOB,
        blob_id.as_bytes(),
        per_blob_key,
        recipient,
    )?;
    Ok(BlobAccess::from_grant(blob_id.clone(), recipient, &grant)?)
}

/// Open a `blob_access` row through the reader's custody.
pub fn unwrap_blob_key(access: &BlobAccess, reader: &dyn Custody) -> Result<SymKey, StorageError> {
    Ok(reader.open(
        &access.grant()?,
        &WrapDomain::BLOB,
        access.blob_id.as_bytes(),
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hopnet_common::CustomUUID;
    use hopnet_crypto::UserCustody;
    use std::str::FromStr;

    fn fixed_key() -> SymKey {
        SymKey::from_bytes([0x42; 32])
    }

    fn fixed_fid() -> CustomUUID {
        CustomUUID::from_str("01890a5d-ac96-774b-b9aa-9f8b24f0c9a1").unwrap()
    }

    fn hex_of(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    // FORMAT-SURVIVAL GOLDEN VECTORS: captured from the pre-extraction main
    // crate (src/files/functions.rs) on 2026-07-06. If any fails, the
    // fragment cipher changed and every stored fragment in every mesh
    // becomes undecryptable.

    // Impact: every stored fragment is in this format.
    // Should: encrypt a short chunk to the frozen ciphertext.
    #[test]
    fn golden_ciphertext_short_single_segment() {
        let pt = b"hopnet-storage format survival golden vector v1".to_vec();
        let ct = hopnet_crypto::encrypt_chunk(pt, &fixed_key(), fixed_fid().as_bytes()).unwrap();
        assert_eq!(
            hex_of(&ct),
            "7cac54cedb64fbf60831f4480f883e36a17880a808aacea2e8257be666df4ddb\
             12555c6d7458a6ee9224ca1aeef73fe96fa8cd1c741792f29c1b119a05d788"
        );
    }

    // Should: encrypt a chunk of exactly one segment to the frozen bytes.
    #[test]
    fn golden_ciphertext_exact_buffer_boundary() {
        let pt: Vec<u8> = (0..4096u32).map(|i| (i % 256) as u8).collect();
        let ct = hopnet_crypto::encrypt_chunk(pt, &fixed_key(), fixed_fid().as_bytes()).unwrap();
        assert_eq!(ct.len(), 4112);
        assert_eq!(
            blake3::hash(&ct).to_hex().to_string(),
            "c83bea197db8fb9d59adca6cd61b161e3cb9dd09195ac1c259a6f4fb3851a5fe"
        );
    }

    // Should: encrypt a chunk spanning two segments to the frozen bytes.
    #[test]
    fn golden_ciphertext_multi_segment() {
        let pt: Vec<u8> = (0..5000u32)
            .map(|i| (i.wrapping_mul(31) % 256) as u8)
            .collect();
        let ct = hopnet_crypto::encrypt_chunk(pt, &fixed_key(), fixed_fid().as_bytes()).unwrap();
        assert_eq!(ct.len(), 5032);
        assert_eq!(
            blake3::hash(&ct).to_hex().to_string(),
            "e251300c5f1bb46e01a93eac165b7d6138590b57c05edfedbbec2d391101d010"
        );
    }

    // Impact: blob_access rows are the whole of access control.
    // Should: let the recipient open its own row.
    // Should not: open for another reader, or once the row is moved to
    // another blob id.
    #[test]
    fn blob_access_round_trip_and_bindings() {
        let reader = UserCustody::from_keychain(&[1; 32]);
        let other = UserCustody::from_keychain(&[2; 32]);
        let access = wrap_blob_key(&fixed_fid(), &reader.kem_key(), &fixed_key()).unwrap();
        assert_eq!(access.wrapped_key.len(), 48);
        assert_eq!(
            Some(&access.recipient_pubkey),
            reader.kem_key().as_legacy_bytes()
        );

        assert_eq!(unwrap_blob_key(&access, &reader).unwrap(), fixed_key());
        assert!(unwrap_blob_key(&access, &other).is_err());

        let mut moved = access.clone();
        moved.blob_id = CustomUUID::from_str("01890a5d-ac96-774b-b9aa-9f8b24f0c9a2").unwrap();
        assert!(unwrap_blob_key(&moved, &reader).is_err());
    }

    // Should: convert a row to a grant and back without changing a byte.
    #[test]
    fn blob_access_survives_the_grant_round_trip() {
        let reader = UserCustody::from_keychain(&[1; 32]);
        let access = wrap_blob_key(&fixed_fid(), &reader.kem_key(), &fixed_key()).unwrap();
        let back = BlobAccess::from_grant(fixed_fid(), &reader.kem_key(), &access.grant().unwrap())
            .unwrap();
        assert_eq!(back.recipient_pubkey, access.recipient_pubkey);
        assert_eq!(back.ephemeral_pubkey, access.ephemeral_pubkey);
        assert_eq!(back.wrapped_key, access.wrapped_key);
    }

    // Should: derive the placement seed deterministically per blob id, and
    // differently across ids.
    #[test]
    fn placement_seed_from_blob_id() {
        let a = crate::placement::placement_seed(&fixed_fid());
        let b = crate::placement::placement_seed(&fixed_fid());
        assert_eq!(a, b);
        let other = CustomUUID::from_str("01890a5d-ac96-774b-b9aa-9f8b24f0c9a2").unwrap();
        assert_ne!(a, crate::placement::placement_seed(&other));
    }
}
