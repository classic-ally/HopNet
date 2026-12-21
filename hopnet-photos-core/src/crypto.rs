//! Photo key grants over hopnet-crypto (RFC-028).
//!
//! Per-photo metadata keys and shared-library keys are sealed under their
//! own [`WrapDomain`]s, blob keys under the substrate's. Rows and envelopes
//! keep today's `(ephemeral_pubkey, wrapped_key)` pair (a [`Wrap`]); the
//! suite-tagged `Grant` encoding is Phase 2's format boundary. Metadata
//! itself is sealed with [`SymKey::encrypt`].

use crate::error::PhotosCoreError;
use hopnet_common::CustomUUID;
use hopnet_crypto::{Custody, Grant, PublicKeyBundle, SymKey, WrapDomain};
use hopnet_storage::types::BlobAccess;

/// A row's `(ephemeral_pubkey, wrapped_key)`.
pub type Wrap = ([u8; 32], Vec<u8>);

fn seal_to(
    domain: &WrapDomain,
    id: &CustomUUID,
    key: &SymKey,
    to: &PublicKeyBundle,
) -> Result<Wrap, PhotosCoreError> {
    let grant = hopnet_crypto::seal(domain, id.as_bytes(), key, to)?;
    let (ephemeral, wrapped) = grant.to_x25519_v1().ok_or(PhotosCoreError::Encryption)?;
    Ok((ephemeral, wrapped.to_vec()))
}

/// A wrap addressed to the custody itself: metadata and library rows don't
/// store their recipient's key, the reader's own.
fn own_grant(
    custody: &dyn Custody,
    ephemeral: &[u8; 32],
    wrapped: &[u8],
) -> Result<Grant, PhotosCoreError> {
    let own = custody.kem_key();
    let own = own.as_legacy_bytes().ok_or(PhotosCoreError::Encryption)?;
    Ok(Grant::from_x25519_v1(own, ephemeral, wrapped)?)
}

/// Seal a photo's metadata key to a recipient.
pub fn wrap_metadata_key(
    photo_id: &CustomUUID,
    to: &PublicKeyBundle,
    key: &SymKey,
) -> Result<Wrap, PhotosCoreError> {
    seal_to(&WrapDomain::PHOTO_METADATA, photo_id, key, to)
}

/// Open the reader's own wrap of a photo's metadata key.
pub fn unwrap_metadata_key(
    photo_id: &CustomUUID,
    ephemeral_pubkey: &[u8; 32],
    wrapped: &[u8],
    reader: &dyn Custody,
) -> Result<SymKey, PhotosCoreError> {
    let grant = own_grant(reader, ephemeral_pubkey, wrapped)?;
    Ok(reader.open(&grant, &WrapDomain::PHOTO_METADATA, photo_id.as_bytes())?)
}

/// Convergence: open the reader's own metadata-key wrap and seal it to a
/// grant target, without the key leaving custody.
pub fn rewrap_metadata_key(
    photo_id: &CustomUUID,
    own_ephemeral: &[u8; 32],
    own_wrapped: &[u8],
    reader: &dyn Custody,
    to: &PublicKeyBundle,
) -> Result<Wrap, PhotosCoreError> {
    let grant = own_grant(reader, own_ephemeral, own_wrapped)?;
    let sealed = reader.rewrap(&grant, &WrapDomain::PHOTO_METADATA, photo_id.as_bytes(), to)?;
    let (ephemeral, wrapped) = sealed.to_x25519_v1().ok_or(PhotosCoreError::Encryption)?;
    Ok((ephemeral, wrapped.to_vec()))
}

/// Seal a per-blob key to every recipient: one `blob_access` row each.
pub fn wrap_blob_key_for_recipients(
    blob_id: &hopnet_storage::BlobId,
    recipients: &[PublicKeyBundle],
    per_blob_key: &SymKey,
) -> Result<Vec<BlobAccess>, PhotosCoreError> {
    recipients
        .iter()
        .map(|r| hopnet_storage::wrap_blob_key(blob_id, r, per_blob_key).map_err(Into::into))
        .collect()
}

/// Convergence: open the reader's own blob-key row and seal it to a grant
/// target.
pub fn rewrap_blob_key(
    own_access: &BlobAccess,
    reader: &dyn Custody,
    to: &PublicKeyBundle,
) -> Result<BlobAccess, PhotosCoreError> {
    let sealed = reader.rewrap(
        &own_access.grant()?,
        &WrapDomain::BLOB,
        own_access.blob_id.as_bytes(),
        to,
    )?;
    Ok(BlobAccess::from_grant(
        own_access.blob_id.clone(),
        to,
        &sealed,
    )?)
}

/// Seal a shared library's key to a member.
pub fn wrap_library_key(
    library_id: &CustomUUID,
    to: &PublicKeyBundle,
    key: &SymKey,
) -> Result<Wrap, PhotosCoreError> {
    seal_to(&WrapDomain::PHOTO_LIBRARY, library_id, key, to)
}

/// Open the reader's own wrap of a shared library's key.
pub fn unwrap_library_key(
    library_id: &CustomUUID,
    ephemeral_pubkey: &[u8; 32],
    wrapped: &[u8],
    reader: &dyn Custody,
) -> Result<SymKey, PhotosCoreError> {
    let grant = own_grant(reader, ephemeral_pubkey, wrapped)?;
    Ok(reader.open(&grant, &WrapDomain::PHOTO_LIBRARY, library_id.as_bytes())?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hopnet_crypto::UserCustody;

    fn reader(seed: u8) -> UserCustody {
        UserCustody::from_keychain(&[seed; 32])
    }

    // Should: let the recipient open its own metadata-key wrap.
    // Should not: open it as another reader, or under another photo id.
    #[test]
    fn metadata_key_wrap_binds_reader_and_photo() {
        let (r1, r2) = (reader(1), reader(2));
        let key = SymKey::generate();
        let photo_id = CustomUUID::retention_cutoff(0);
        let (eph, wrapped) = wrap_metadata_key(&photo_id, &r1.kem_key(), &key).unwrap();
        assert_eq!(
            unwrap_metadata_key(&photo_id, &eph, &wrapped, &r1).unwrap(),
            key
        );
        assert!(unwrap_metadata_key(&photo_id, &eph, &wrapped, &r2).is_err());
        let other = CustomUUID::retention_cutoff(1);
        assert!(unwrap_metadata_key(&other, &eph, &wrapped, &r1).is_err());
    }

    // Impact: a metadata-key wrap opened under the library domain (or the
    // reverse) would let one envelope's key stand in for another's.
    // Should not: open a metadata-key wrap as a library key.
    #[test]
    fn metadata_and_library_domains_are_separate() {
        let r = reader(1);
        let id = CustomUUID::retention_cutoff(3);
        let (eph, wrapped) = wrap_metadata_key(&id, &r.kem_key(), &SymKey::generate()).unwrap();
        assert!(unwrap_library_key(&id, &eph, &wrapped, &r).is_err());
    }

    // Should: hand the grant target the same metadata key the reader holds.
    #[test]
    fn rewrap_metadata_key_reaches_the_target() {
        let (owner, member) = (reader(1), reader(2));
        let key = SymKey::generate();
        let photo_id = CustomUUID::retention_cutoff(4);
        let (eph, wrapped) = wrap_metadata_key(&photo_id, &owner.kem_key(), &key).unwrap();
        let (eph, wrapped) =
            rewrap_metadata_key(&photo_id, &eph, &wrapped, &owner, &member.kem_key()).unwrap();
        assert_eq!(
            unwrap_metadata_key(&photo_id, &eph, &wrapped, &member).unwrap(),
            key
        );
    }

    // Should: build one 48-byte blob_access row per recipient, addressed to
    // that recipient's key.
    // Should: let a member's rewrap of its own row reach the target.
    #[test]
    fn blob_key_rows_per_recipient_and_rewrap() {
        let (owner, member) = (reader(1), reader(2));
        let key = SymKey::generate();
        let blob_id = CustomUUID::retention_cutoff(2);
        let rows =
            wrap_blob_key_for_recipients(&blob_id, &[owner.kem_key(), member.kem_key()], &key)
                .unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.wrapped_key.len() == 48));
        assert_eq!(
            Some(&rows[1].recipient_pubkey),
            member.kem_key().as_legacy_bytes()
        );

        let third = reader(3);
        let moved = rewrap_blob_key(&rows[0], &owner, &third.kem_key()).unwrap();
        assert_eq!(
            hopnet_storage::unwrap_blob_key(&moved, &third).unwrap(),
            key
        );
    }
}
