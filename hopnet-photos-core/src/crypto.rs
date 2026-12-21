use crate::error::PhotosCoreError;
use chacha20poly1305::aead::rand_core::RngCore;
use chacha20poly1305::aead::{Aead, KeyInit, OsRng};
use chacha20poly1305::{ChaCha20Poly1305, Key};
use hopnet_common::CustomUUID;
use hopnet_storage::RecipientKey;
use hopnet_storage::types::BlobAccess;

pub fn generate_metadata_key() -> Key {
    ChaCha20Poly1305::generate_key(OsRng)
}

pub fn generate_blob_key() -> Key {
    ChaCha20Poly1305::generate_key(OsRng)
}

pub fn encrypt_metadata(
    key: &Key,
    plaintext: &[u8],
) -> Result<(Vec<u8>, [u8; 12]), PhotosCoreError> {
    let mut nonce_bytes = [0u8; 12];
    OsRng.fill_bytes(&mut nonce_bytes);
    let cipher = ChaCha20Poly1305::new(key);
    let ct = cipher
        .encrypt(&nonce_bytes.into(), plaintext)
        .map_err(|_| PhotosCoreError::Encryption)?;
    Ok((ct, nonce_bytes))
}

pub fn decrypt_metadata(
    key: &Key,
    nonce: &[u8; 12],
    ciphertext: &[u8],
) -> Result<Vec<u8>, PhotosCoreError> {
    let cipher = ChaCha20Poly1305::new(key);
    cipher
        .decrypt(&(*nonce).into(), ciphertext)
        .map_err(|_| PhotosCoreError::Encryption)
}

pub fn wrap_metadata_key(
    photo_id: &CustomUUID,
    recipient: &hopnet_storage::x25519_dalek::PublicKey,
    key: &Key,
) -> Result<([u8; 32], Vec<u8>), PhotosCoreError> {
    hopnet_storage::wrap_key_v1_in_domain(
        &crate::METADATA_KEY_WRAP_DOMAIN,
        photo_id.as_bytes(),
        recipient,
        key,
    )
    .map_err(Into::into)
}

pub fn unwrap_metadata_key(
    photo_id: &CustomUUID,
    ephemeral_pubkey: &[u8; 32],
    wrapped: &[u8],
    reader: &dyn RecipientKey,
) -> Result<Key, PhotosCoreError> {
    hopnet_storage::unwrap_key_v1_in_domain(
        &crate::METADATA_KEY_WRAP_DOMAIN,
        photo_id.as_bytes(),
        reader.pubkey().as_bytes(),
        ephemeral_pubkey,
        wrapped,
        reader,
    )
    .map_err(Into::into)
}

pub fn wrap_blob_key_for_recipient(
    blob_id: &hopnet_storage::BlobId,
    recipient: &hopnet_storage::x25519_dalek::PublicKey,
    per_blob_key: &Key,
) -> Result<BlobAccess, PhotosCoreError> {
    hopnet_storage::crypto::wrap_blob_key(blob_id, recipient, per_blob_key).map_err(Into::into)
}

pub fn wrap_blob_key_for_recipients(
    blob_id: &hopnet_storage::BlobId,
    recipients: &[hopnet_storage::x25519_dalek::PublicKey],
    per_blob_key: &Key,
) -> Result<Vec<BlobAccess>, PhotosCoreError> {
    recipients
        .iter()
        .map(|r| {
            hopnet_storage::crypto::wrap_blob_key(blob_id, r, per_blob_key).map_err(Into::into)
        })
        .collect()
}

pub fn generate_library_key() -> Key {
    ChaCha20Poly1305::generate_key(OsRng)
}

pub fn wrap_library_key(
    library_id: &CustomUUID,
    recipient: &hopnet_storage::x25519_dalek::PublicKey,
    key: &Key,
) -> Result<([u8; 32], Vec<u8>), PhotosCoreError> {
    hopnet_storage::wrap_key_v1_in_domain(
        &crate::LIBRARY_KEY_WRAP_DOMAIN,
        library_id.as_bytes(),
        recipient,
        key,
    )
    .map_err(Into::into)
}

pub fn unwrap_library_key(
    library_id: &CustomUUID,
    ephemeral_pubkey: &[u8; 32],
    wrapped: &[u8],
    reader: &dyn RecipientKey,
) -> Result<Key, PhotosCoreError> {
    hopnet_storage::unwrap_key_v1_in_domain(
        &crate::LIBRARY_KEY_WRAP_DOMAIN,
        library_id.as_bytes(),
        reader.pubkey().as_bytes(),
        ephemeral_pubkey,
        wrapped,
        reader,
    )
    .map_err(Into::into)
}

/// Derive the cloud-fingerprint HMAC key for a shared library from its
/// library key. Every member derives the same key, so the same
/// PHCloudIdentifier yields the same fingerprint no matter which member's
/// daemon publishes — that is what lets `idx_photos_fp_shared` dedupe
/// across members (the per-user key used for the personal partition
/// cannot: two members would compute different HMACs for one asset).
///
/// The context string is FROZEN: changing it changes every derived key,
/// silently orphaning all committed shared fingerprints (dedupe would
/// stop matching, and re-publishes would violate nothing until they
/// collide). Mirrors `derive_photo_fingerprint_key`'s freeze on the
/// personal context.
pub fn derive_library_fingerprint_key(library_key: &Key) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new_derive_key("hopnet photos cloud fingerprint library v1");
    hasher.update(library_key.as_slice());
    *hasher.finalize().as_bytes()
}

/// Convergence composite: unwrap the caller's own metadata-key wrap and
/// re-wrap for a grant target. Returns the target's (ephemeral, wrapped)
/// pair.
pub fn rewrap_metadata_key(
    photo_id: &CustomUUID,
    own_ephemeral: &[u8; 32],
    own_wrapped: &[u8],
    reader: &dyn RecipientKey,
    recipient: &hopnet_storage::x25519_dalek::PublicKey,
) -> Result<([u8; 32], Vec<u8>), PhotosCoreError> {
    let key = unwrap_metadata_key(photo_id, own_ephemeral, own_wrapped, reader)?;
    wrap_metadata_key(photo_id, recipient, &key)
}

/// Convergence composite: unwrap the caller's own blob-key wrap and
/// re-wrap for a grant target.
pub fn rewrap_blob_key(
    own_access: &BlobAccess,
    reader: &dyn RecipientKey,
    recipient: &hopnet_storage::x25519_dalek::PublicKey,
) -> Result<BlobAccess, PhotosCoreError> {
    let key = hopnet_storage::crypto::unwrap_blob_key(own_access, reader)
        .map_err(PhotosCoreError::from)?;
    hopnet_storage::crypto::wrap_blob_key(&own_access.blob_id, recipient, &key).map_err(Into::into)
}

pub fn compute_integrity_hash(per_blob_key: &Key, plaintext: &[u8]) -> hopnet_common::Blake3Hash {
    hopnet_storage::crypto::integrity_hash(per_blob_key, plaintext)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hopnet_storage::StaticRecipient;

    #[test]
    fn metadata_encrypt_decrypt_round_trip() {
        let key = generate_metadata_key();
        let pt = b"hello world";
        let (ct, nonce) = encrypt_metadata(&key, pt).unwrap();
        let dec = decrypt_metadata(&key, &nonce, &ct).unwrap();
        assert_eq!(dec, pt);
    }

    #[test]
    fn metadata_decrypt_wrong_key_fails() {
        let k1 = generate_metadata_key();
        let k2 = generate_metadata_key();
        let (ct, nonce) = encrypt_metadata(&k1, b"data").unwrap();
        assert!(decrypt_metadata(&k2, &nonce, &ct).is_err());
    }

    #[test]
    fn metadata_key_wrap_unwrap_round_trip() {
        let reader = StaticRecipient(hopnet_storage::x25519_dalek::StaticSecret::random_from_rng(
            OsRng,
        ));
        let key = generate_metadata_key();
        let photo_id = CustomUUID::retention_cutoff(0);
        let (eph, wrapped) = wrap_metadata_key(&photo_id, &reader.pubkey(), &key).unwrap();
        let unwrapped = unwrap_metadata_key(&photo_id, &eph, &wrapped, &reader).unwrap();
        assert_eq!(unwrapped.as_slice(), key.as_slice());
    }

    #[test]
    fn metadata_key_wrap_wrong_reader_fails() {
        let r1 = StaticRecipient(hopnet_storage::x25519_dalek::StaticSecret::random_from_rng(
            OsRng,
        ));
        let r2 = StaticRecipient(hopnet_storage::x25519_dalek::StaticSecret::random_from_rng(
            OsRng,
        ));
        let key = generate_metadata_key();
        let photo_id = CustomUUID::retention_cutoff(1);
        let (eph, wrapped) = wrap_metadata_key(&photo_id, &r1.pubkey(), &key).unwrap();
        assert!(unwrap_metadata_key(&photo_id, &eph, &wrapped, &r2).is_err());
    }

    #[test]
    fn generate_metadata_key_is_random() {
        let k1 = generate_metadata_key();
        let k2 = generate_metadata_key();
        assert_ne!(k1.as_slice(), k2.as_slice());
    }

    // Should: derive the library fingerprint key deterministically from
    // the library key, matching a pinned vector, and differ across keys.
    // Impact: the derive context is FROZEN — an accidental change would
    // silently orphan every committed shared fingerprint (dedupe stops
    // matching); this vector is the tripwire.
    #[test]
    fn library_fingerprint_key_vector_frozen() {
        let key = Key::from([0x5A; 32]);
        let derived = derive_library_fingerprint_key(&key);
        assert_eq!(derived, derive_library_fingerprint_key(&key));
        let pinned: [u8; 32] = [
            212, 198, 80, 142, 123, 45, 135, 91, 134, 83, 45, 244, 44, 92, 26, 71, 203, 237, 80,
            148, 73, 251, 218, 235, 19, 141, 200, 102, 154, 108, 102, 166,
        ];
        assert_eq!(
            derived, pinned,
            "library fingerprint derive context changed — this orphans all shared fingerprints"
        );
        let other = derive_library_fingerprint_key(&Key::from([0x5B; 32]));
        assert_ne!(derived, other);
    }

    #[test]
    fn wrap_blob_key_for_recipient_builds_valid_blob_access() {
        let key = generate_blob_key();
        let blob_id = CustomUUID::retention_cutoff(2);
        let reader = StaticRecipient(hopnet_storage::x25519_dalek::StaticSecret::random_from_rng(
            OsRng,
        ));
        let access = wrap_blob_key_for_recipient(&blob_id, &reader.pubkey(), &key).unwrap();
        assert_eq!(access.wrapped_key.len(), 48);
        assert_eq!(access.recipient_pubkey, *reader.pubkey().as_bytes());
    }
}

/// RFC-028 Phase 1a: the photo key wraps and library fingerprint key against
/// hopnet-crypto's, which replace them in Phase 1b.
#[cfg(test)]
mod hopnet_crypto_crossover {
    use super::*;
    use hopnet_crypto::{Custody, FingerprintKey, Grant, SymKey, UserCustody, WrapDomain};
    use hopnet_storage::StaticRecipient;
    use hopnet_storage::x25519_dalek::StaticSecret;
    use std::str::FromStr;

    /// A generation-0 user custody and the X25519 secret src/auth.rs
    /// derives for the same identity key.
    fn user(seed: u8) -> (UserCustody, StaticRecipient) {
        let mut secret = [0u8; 32];
        let mut hasher = blake3::Hasher::new_derive_key("hopnet x25519_secret");
        hasher.update(&[seed; 32]);
        hasher.finalize_xof().fill(&mut secret);
        let custody = UserCustody::from_keychain(&[seed; 32]);
        let reader = StaticRecipient(StaticSecret::from(secret));
        assert_eq!(
            custody.kem_key().as_legacy_bytes(),
            Some(reader.pubkey().as_bytes())
        );
        (custody, reader)
    }

    type OldWrap = fn(
        &CustomUUID,
        &hopnet_storage::x25519_dalek::PublicKey,
        &Key,
    ) -> Result<([u8; 32], Vec<u8>), PhotosCoreError>;
    type OldUnwrap =
        fn(&CustomUUID, &[u8; 32], &[u8], &dyn RecipientKey) -> Result<Key, PhotosCoreError>;

    fn interoperate(domain: &WrapDomain, wrap: OldWrap, unwrap: OldUnwrap) {
        let (custody, reader) = user(3);
        let id = CustomUUID::from_str("01890a5d-ac96-774b-b9aa-9f8b24f0c9a1").unwrap();
        let key = Key::from([0x5A; 32]);

        let (ephemeral, wrapped) = wrap(&id, &reader.pubkey(), &key).unwrap();
        let grant =
            Grant::from_x25519_v1(reader.pubkey().as_bytes(), &ephemeral, &wrapped).unwrap();
        let opened = custody.open(&grant, domain, id.as_bytes()).unwrap();
        assert_eq!(opened.expose_bytes(), &[0x5A; 32]);

        let sealed = hopnet_crypto::seal(
            domain,
            id.as_bytes(),
            &SymKey::from_bytes([0x5A; 32]),
            &custody.kem_key(),
        )
        .unwrap();
        let (ephemeral, wrapped) = sealed.to_x25519_v1().unwrap();
        assert_eq!(unwrap(&id, &ephemeral, &wrapped, &reader).unwrap(), key);
    }

    // Impact: every photo row's metadata key is wrapped this way.
    // Should: open an old metadata-key wrap through custody under the
    // photo-metadata domain.
    // Should: let the old unwrap open a metadata key sealed by hopnet-crypto.
    #[test]
    fn metadata_key_wraps_interoperate() {
        interoperate(
            &WrapDomain::PHOTO_METADATA,
            wrap_metadata_key,
            unwrap_metadata_key,
        );
    }

    // Should: open an old library-key wrap through custody under the
    // photo-library domain.
    // Should: let the old unwrap open a library key sealed by hopnet-crypto.
    #[test]
    fn library_key_wraps_interoperate() {
        interoperate(
            &WrapDomain::PHOTO_LIBRARY,
            wrap_library_key,
            unwrap_library_key,
        );
    }

    // Impact: shared-library dedupe matches committed fingerprints only if
    // the key derivation is unchanged.
    // Should: fingerprint a cloud id exactly as the routes do with the old
    // derived library key.
    #[test]
    fn library_fingerprint_is_identical() {
        let old = derive_library_fingerprint_key(&Key::from([0x5A; 32]));
        let new = FingerprintKey::for_library(&SymKey::from_bytes([0x5A; 32]));
        let cloud_id = b"8B1F7A2C-0000-4000-8000-000000000001/L0/001";
        assert_eq!(
            blake3::keyed_hash(&old, cloud_id).as_bytes(),
            &new.hash(cloud_id)
        );
    }

    // Impact: every photo's metadata and every library name is sealed this
    // way; Phase 1b moves both onto SymKey.
    // Should: decrypt old metadata ciphertexts with SymKey.
    // Should: let the old decrypt open SymKey's ciphertexts.
    #[test]
    fn metadata_cipher_interoperates() {
        let key = Key::from([0x5A; 32]);
        let sym = SymKey::from_bytes([0x5A; 32]);

        let (ct, nonce) = encrypt_metadata(&key, b"Holiday 2026").unwrap();
        assert_eq!(sym.decrypt(&nonce, &ct).unwrap(), b"Holiday 2026");

        let (nonce, ct) = sym.encrypt(b"Holiday 2026").unwrap();
        assert_eq!(
            decrypt_metadata(&key, &nonce, &ct).unwrap(),
            b"Holiday 2026"
        );
    }
}
