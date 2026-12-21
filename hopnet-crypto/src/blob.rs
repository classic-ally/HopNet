//! Blob data: the fragment chunk cipher and the keyed integrity hash, moved
//! here byte for byte from hopnet-storage (FORMAT-FROZEN: every stored
//! fragment in every mesh is under this construction).

use chacha20poly1305::ChaCha20Poly1305;
use chacha20poly1305::aead::KeyInit;
use chacha20poly1305::aead::stream::{DecryptorBE32, EncryptorBE32};

use crate::{CryptoError, SymKey};

/// Plaintext segment size of the chunk stream cipher.
pub const CHUNK_SEGMENT: usize = 4096;

const TAG_LEN: usize = 16;
const INTEGRITY_CONTEXT: &str = "hopnet-storage integrity v1";

/// Ciphertext length of a chunk of `plaintext_len` bytes: one tag per
/// started segment.
pub fn encrypted_chunk_len(plaintext_len: usize) -> usize {
    plaintext_len + plaintext_len.div_ceil(CHUNK_SEGMENT) * TAG_LEN
}

fn chunk_cipher(key: &SymKey, fragment_id: &[u8; 16]) -> (ChaCha20Poly1305, [u8; 7]) {
    let mut chunk_key = [0u8; 32];
    let mut hasher = blake3::Hasher::new_derive_key("hopnet chunk_key");
    hasher.update(key.expose_bytes());
    hasher.update(fragment_id);
    hasher.finalize_xof().fill(&mut chunk_key);

    let mut nonce = [0u8; 7];
    let mut hasher = blake3::Hasher::new_derive_key("hopnet chunk_nonce");
    hasher.update(fragment_id);
    hasher.finalize_xof().fill(&mut nonce);

    (ChaCha20Poly1305::new(&chunk_key.into()), nonce)
}

/// Encrypt one chunk of a blob under its per-blob key, bound to the
/// fragment id: STREAM (BE32) ChaCha20-Poly1305 over 4096-byte segments.
pub fn encrypt_chunk(
    mut chunk: Vec<u8>,
    key: &SymKey,
    fragment_id: &[u8; 16],
) -> Result<Vec<u8>, CryptoError> {
    let (cipher, nonce) = chunk_cipher(key, fragment_id);
    let mut stream = EncryptorBE32::from_aead(cipher, nonce.as_ref().into());
    let mut out = Vec::with_capacity(encrypted_chunk_len(chunk.len()));

    // Every segment but the last, consuming the input as it goes.
    while chunk.len() > CHUNK_SEGMENT {
        let segment: Vec<u8> = chunk.drain(..CHUNK_SEGMENT).collect();
        out.extend_from_slice(
            &stream
                .encrypt_next(segment.as_slice())
                .map_err(|_| CryptoError::Encrypt)?,
        );
    }
    if !chunk.is_empty() {
        out.extend_from_slice(
            &stream
                .encrypt_last(chunk.as_slice())
                .map_err(|_| CryptoError::Encrypt)?,
        );
    }
    Ok(out)
}

/// Decrypt one chunk (see [`encrypt_chunk`]).
pub fn decrypt_chunk(
    encrypted: &[u8],
    key: &SymKey,
    fragment_id: &[u8; 16],
) -> Result<Vec<u8>, CryptoError> {
    const SEGMENT: usize = CHUNK_SEGMENT + TAG_LEN;
    let (cipher, nonce) = chunk_cipher(key, fragment_id);
    let mut stream = DecryptorBE32::from_aead(cipher, nonce.as_ref().into());
    let mut out = Vec::with_capacity(encrypted.len());

    let mut offset = 0;
    while offset + SEGMENT < encrypted.len() {
        out.extend_from_slice(
            &stream
                .decrypt_next(&encrypted[offset..offset + SEGMENT])
                .map_err(|_| CryptoError::Decrypt)?,
        );
        offset += SEGMENT;
    }
    if offset < encrypted.len() {
        out.extend_from_slice(
            &stream
                .decrypt_last(&encrypted[offset..])
                .map_err(|_| CryptoError::Decrypt)?,
        );
    }
    Ok(out)
}

/// Streaming keyed hash over a blob's plaintext. Verifiable only by key
/// holders: replicated state carries no unkeyed function of plaintext
/// (RFC-014).
pub struct IntegrityHasher(blake3::Hasher);

impl IntegrityHasher {
    /// Feed more plaintext.
    pub fn update(&mut self, data: &[u8]) {
        self.0.update(data);
    }

    /// The 32-byte integrity hash.
    pub fn finalize(&self) -> [u8; 32] {
        *self.0.finalize().as_bytes()
    }
}

/// A fresh integrity hasher for the blob under `key`.
pub fn integrity_hasher(key: &SymKey) -> IntegrityHasher {
    let mut subkey = [0u8; 32];
    let mut hasher = blake3::Hasher::new_derive_key(INTEGRITY_CONTEXT);
    hasher.update(key.expose_bytes());
    hasher.finalize_xof().fill(&mut subkey);
    IntegrityHasher(blake3::Hasher::new_keyed(&subkey))
}

/// One-shot integrity hash.
pub fn integrity_hash(key: &SymKey, plaintext: &[u8]) -> [u8; 32] {
    let mut hasher = integrity_hasher(key);
    hasher.update(plaintext);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> SymKey {
        SymKey::from_bytes([0x42; 32])
    }

    // 01890a5d-ac96-774b-b9aa-9f8b24f0c9a1, the storage golden fragment id.
    const FID: [u8; 16] = [
        0x01, 0x89, 0x0a, 0x5d, 0xac, 0x96, 0x77, 0x4b, 0xb9, 0xaa, 0x9f, 0x8b, 0x24, 0xf0, 0xc9,
        0xa1,
    ];

    // Impact: the FORMAT-SURVIVAL vectors from hopnet-storage/src/crypto.rs,
    // captured before the extraction; every stored fragment decrypts only
    // if these hold. Never update the constants to make a test pass.
    // Should: produce storage's frozen ciphertext for one short segment.
    #[test]
    fn golden_short_single_segment() {
        let pt = b"hopnet-storage format survival golden vector v1".to_vec();
        assert_eq!(
            hex::encode(encrypt_chunk(pt, &key(), &FID).unwrap()),
            "7cac54cedb64fbf60831f4480f883e36a17880a808aacea2e8257be666df4ddb\
             12555c6d7458a6ee9224ca1aeef73fe96fa8cd1c741792f29c1b119a05d788"
        );
    }

    // Should: produce storage's frozen ciphertext at the segment boundary.
    #[test]
    fn golden_exact_segment_boundary() {
        let pt: Vec<u8> = (0..4096u32).map(|i| (i % 256) as u8).collect();
        let ct = encrypt_chunk(pt, &key(), &FID).unwrap();
        assert_eq!(ct.len(), 4112);
        assert_eq!(
            blake3::hash(&ct).to_hex().as_str(),
            "c83bea197db8fb9d59adca6cd61b161e3cb9dd09195ac1c259a6f4fb3851a5fe"
        );
    }

    // Should: produce storage's frozen ciphertext across segments.
    #[test]
    fn golden_multi_segment() {
        let pt: Vec<u8> = (0..5000u32)
            .map(|i| (i.wrapping_mul(31) % 256) as u8)
            .collect();
        let ct = encrypt_chunk(pt, &key(), &FID).unwrap();
        assert_eq!(ct.len(), 5032);
        assert_eq!(
            blake3::hash(&ct).to_hex().as_str(),
            "e251300c5f1bb46e01a93eac165b7d6138590b57c05edfedbbec2d391101d010"
        );
    }

    // Should: decrypt what it encrypted, across segment boundaries.
    // Should not: decrypt under another fragment id, or after a flipped bit.
    #[test]
    fn round_trip_and_binding() {
        for len in [0usize, 1, 4095, 4096, 4097, 9000] {
            let pt: Vec<u8> = (0..len).map(|i| i as u8).collect();
            let ct = encrypt_chunk(pt.clone(), &key(), &FID).unwrap();
            assert_eq!(ct.len(), encrypted_chunk_len(len));
            assert_eq!(decrypt_chunk(&ct, &key(), &FID).unwrap(), pt);
            if len > 0 {
                assert!(decrypt_chunk(&ct, &key(), &[0; 16]).is_err());
                let mut bad = ct.clone();
                bad[0] ^= 1;
                assert!(decrypt_chunk(&bad, &key(), &FID).is_err());
            }
        }
    }

    // Should: hash the same in one shot and streamed, and separately from
    // the chunk keys.
    #[test]
    fn integrity_hash_streams() {
        let mut hasher = integrity_hasher(&key());
        hasher.update(b"hello ");
        hasher.update(b"world");
        assert_eq!(hasher.finalize(), integrity_hash(&key(), b"hello world"));
        assert_ne!(
            integrity_hash(&key(), b"hello world"),
            integrity_hash(&SymKey::from_bytes([0x43; 32]), b"hello world")
        );
    }
}
