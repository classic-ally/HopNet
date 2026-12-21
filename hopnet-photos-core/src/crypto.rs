//! Photo key grants over hopnet-crypto (RFC-028).
//!
//! Per-photo metadata keys and shared-library keys are sealed under their
//! own [`WrapDomain`]s, blob keys under the substrate's; rows, envelopes and
//! sync state carry the suite-tagged [`Grant`] itself. Metadata is sealed
//! with [`SymKey::encrypt`].

use crate::error::PhotosCoreError;
use hopnet_common::CustomUUID;
use hopnet_crypto::{Custody, Grant, PublicKeyBundle, SymKey, WrapDomain};
use hopnet_storage::types::BlobAccess;

/// Seal a photo's metadata key to a recipient.
pub fn wrap_metadata_key(
    photo_id: &CustomUUID,
    to: &PublicKeyBundle,
    key: &SymKey,
) -> Result<Grant, PhotosCoreError> {
    Ok(hopnet_crypto::seal(
        &WrapDomain::PHOTO_METADATA,
        photo_id.as_bytes(),
        key,
        to,
    )?)
}

/// Open the reader's own grant of a photo's metadata key.
pub fn unwrap_metadata_key(
    photo_id: &CustomUUID,
    grant: &Grant,
    reader: &dyn Custody,
) -> Result<SymKey, PhotosCoreError> {
    Ok(reader.open(grant, &WrapDomain::PHOTO_METADATA, photo_id.as_bytes())?)
}

/// Convergence: open the reader's own metadata-key grant and seal it to a
/// grant target, without the key leaving custody.
pub fn rewrap_metadata_key(
    photo_id: &CustomUUID,
    own: &Grant,
    reader: &dyn Custody,
    to: &PublicKeyBundle,
) -> Result<Grant, PhotosCoreError> {
    Ok(reader.rewrap(own, &WrapDomain::PHOTO_METADATA, photo_id.as_bytes(), to)?)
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
    let grant = reader.rewrap(
        &own_access.grant,
        &WrapDomain::BLOB,
        own_access.blob_id.as_bytes(),
        to,
    )?;
    Ok(BlobAccess {
        blob_id: own_access.blob_id.clone(),
        grant,
    })
}

/// Seal a shared library's key to a member.
pub fn wrap_library_key(
    library_id: &CustomUUID,
    to: &PublicKeyBundle,
    key: &SymKey,
) -> Result<Grant, PhotosCoreError> {
    Ok(hopnet_crypto::seal(
        &WrapDomain::PHOTO_LIBRARY,
        library_id.as_bytes(),
        key,
        to,
    )?)
}

/// Open the reader's own grant of a shared library's key.
pub fn unwrap_library_key(
    library_id: &CustomUUID,
    grant: &Grant,
    reader: &dyn Custody,
) -> Result<SymKey, PhotosCoreError> {
    Ok(reader.open(grant, &WrapDomain::PHOTO_LIBRARY, library_id.as_bytes())?)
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
        let grant = wrap_metadata_key(&photo_id, &r1.kem_key(), &key).unwrap();
        assert_eq!(unwrap_metadata_key(&photo_id, &grant, &r1).unwrap(), key);
        assert!(unwrap_metadata_key(&photo_id, &grant, &r2).is_err());
        let other = CustomUUID::retention_cutoff(1);
        assert!(unwrap_metadata_key(&other, &grant, &r1).is_err());
    }

    // Impact: a metadata-key wrap opened under the library domain (or the
    // reverse) would let one envelope's key stand in for another's.
    // Should not: open a metadata-key wrap as a library key.
    #[test]
    fn metadata_and_library_domains_are_separate() {
        let r = reader(1);
        let id = CustomUUID::retention_cutoff(3);
        let grant = wrap_metadata_key(&id, &r.kem_key(), &SymKey::generate()).unwrap();
        assert!(unwrap_library_key(&id, &grant, &r).is_err());
    }

    // Should: hand the grant target the same metadata key the reader holds.
    #[test]
    fn rewrap_metadata_key_reaches_the_target() {
        let (owner, member) = (reader(1), reader(2));
        let key = SymKey::generate();
        let photo_id = CustomUUID::retention_cutoff(4);
        let grant = wrap_metadata_key(&photo_id, &owner.kem_key(), &key).unwrap();
        let grant = rewrap_metadata_key(&photo_id, &grant, &owner, &member.kem_key()).unwrap();
        assert_eq!(
            unwrap_metadata_key(&photo_id, &grant, &member).unwrap(),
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
        assert_eq!(rows[0].recipient(), owner.kem_key().key_id());
        assert_eq!(rows[1].recipient(), member.kem_key().key_id());

        let third = reader(3);
        let moved = rewrap_blob_key(&rows[0], &owner, &third.kem_key()).unwrap();
        assert_eq!(
            hopnet_storage::unwrap_blob_key(&moved, &third).unwrap(),
            key
        );
    }
}
