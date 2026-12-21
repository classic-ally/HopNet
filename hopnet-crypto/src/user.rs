//! A user's custody, generation 0 (RFC-028 §Root Generations): today's
//! Ed25519 identity key and everything derived from it, byte for byte as
//! `src/auth.rs` derives them. Generation ≥ 1 arrives in Phase 3.

use argon2::{Algorithm, Argon2, Params, Version};
use chacha20poly1305::ChaCha20Poly1305;
use chacha20poly1305::aead::{Aead, KeyInit};
use ed25519_dalek::SigningKey;
use x25519_dalek::{PublicKey as X25519Public, StaticSecret};
use zeroize::Zeroizing;

use crate::custody::{Custody, FingerprintScope};
use crate::grant::{open_display_name, open_x25519};
use crate::{
    CryptoError, FingerprintKey, Grant, KeyId, PathCipher, PublicKeyBundle, Sig, SymKey, WrapDomain,
};

const X25519_CONTEXT: &str = "hopnet x25519_secret";
const SIV_KEY_CONTEXT: &str = "hopnet file_path siv_key";
const SIV_NONCE_CONTEXT: &str = "hopnet file_path siv_nonce";
const PHOTO_FINGERPRINT_CONTEXT: &str = "hopnet photos cloud fingerprint v1";
const DEVICE_WRAP_CONTEXT: &str = "hopnet-device-key-wrap-v1";

/// Argon2id for passphrase wraps: 1 GiB, 2 passes, 1 lane (FORMAT-FROZEN:
/// the parameters are not stored beside today's wraps).
const PASSPHRASE_KIB: u32 = 1_048_576;
const PASSPHRASE_PASSES: u32 = 2;
const NONCE_LEN: usize = 12;

/// A passphrase wrap of the identity key, as stored in
/// `users.encrypted_privkey` (`nonce ‖ ciphertext`) and `users.key_salt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PassphraseWrap {
    /// `nonce (12) ‖ ciphertext (48)`.
    pub encrypted: Vec<u8>,
    /// The 16-byte Argon2 salt.
    pub salt: Vec<u8>,
}

/// A user's keys, generation 0.
pub struct UserCustody {
    signing: SigningKey,
    x25519: StaticSecret,
    path: PathCipher,
    photos_fingerprint: FingerprintKey,
}

impl UserCustody {
    /// A new user: a fresh identity key.
    pub fn generate() -> Self {
        Self::from_secret(Zeroizing::new(crate::rng::random_bytes()))
    }

    fn from_secret(secret: Zeroizing<[u8; 32]>) -> Self {
        let derive = |context: &str, out: &mut [u8]| {
            let mut hasher = blake3::Hasher::new_derive_key(context);
            hasher.update(secret.as_slice());
            hasher.finalize_xof().fill(out);
        };
        let mut x25519 = Zeroizing::new([0u8; 32]);
        derive(X25519_CONTEXT, x25519.as_mut_slice());
        let mut siv_key = [0u8; 64];
        derive(SIV_KEY_CONTEXT, &mut siv_key);
        let mut siv_nonce = [0u8; 16];
        derive(SIV_NONCE_CONTEXT, &mut siv_nonce);
        let mut fingerprint = [0u8; 32];
        derive(PHOTO_FINGERPRINT_CONTEXT, &mut fingerprint);

        UserCustody {
            signing: SigningKey::from_bytes(&secret),
            x25519: StaticSecret::from(*x25519),
            path: PathCipher::new(siv_key, siv_nonce),
            photos_fingerprint: FingerprintKey::new(fingerprint),
        }
    }

    /// Unlock with the user's passphrase (`users.encrypted_privkey`,
    /// `users.key_salt`).
    pub fn from_passphrase(
        encrypted: &[u8],
        salt: &[u8],
        passphrase: &str,
    ) -> Result<Self, CryptoError> {
        Self::from_passphrase_with(encrypted, salt, passphrase, PASSPHRASE_KIB)
    }

    fn from_passphrase_with(
        encrypted: &[u8],
        salt: &[u8],
        passphrase: &str,
        kib: u32,
    ) -> Result<Self, CryptoError> {
        let kek = passphrase_kek(passphrase, salt, kib)?;
        Ok(Self::from_secret(open_secret(&kek, encrypted)?))
    }

    /// Wrap the identity key under a passphrase, with a fresh salt.
    pub fn wrap_for_passphrase(&self, passphrase: &str) -> Result<PassphraseWrap, CryptoError> {
        self.wrap_for_passphrase_with(passphrase, PASSPHRASE_KIB)
    }

    fn wrap_for_passphrase_with(
        &self,
        passphrase: &str,
        kib: u32,
    ) -> Result<PassphraseWrap, CryptoError> {
        let salt: [u8; 16] = crate::rng::random_bytes();
        let kek = passphrase_kek(passphrase, &salt, kib)?;
        Ok(PassphraseWrap {
            encrypted: seal_secret(&kek, &self.signing.to_bytes())?,
            salt: salt.to_vec(),
        })
    }

    /// Unlock with a device secret (`device_tokens.wrapped_user_key`).
    pub fn from_device_wrap(device_secret: &[u8], wrapped: &[u8]) -> Result<Self, CryptoError> {
        Ok(Self::from_secret(open_secret(
            &device_kek(device_secret),
            wrapped,
        )?))
    }

    /// Wrap the identity key for a device: `nonce (12) ‖ ciphertext (48)`.
    pub fn wrap_for_device(&self, device_secret: &[u8]) -> Result<Vec<u8>, CryptoError> {
        seal_secret(&device_kek(device_secret), &self.signing.to_bytes())
    }

    /// Restore from the macOS keychain's copy (GUI auto-login).
    pub fn from_keychain(secret: &[u8; 32]) -> Self {
        Self::from_secret(Zeroizing::new(*secret))
    }

    /// The identity key, for the macOS keychain: the one sanctioned exit
    /// (RFC-028 I3), until generation ≥ 1 moves the keychain onto a wrap.
    pub fn keychain_secret(&self) -> Zeroizing<[u8; 32]> {
        Zeroizing::new(self.signing.to_bytes())
    }

    /// The key grants are sealed to (`users.x25519_pubkey`).
    pub fn kem_key(&self) -> PublicKeyBundle {
        PublicKeyBundle::x25519_v1(*X25519Public::from(&self.x25519).as_bytes())
    }

    /// The key signatures verify under (`users.pubkey`).
    pub fn sig_key(&self) -> PublicKeyBundle {
        PublicKeyBundle::ed25519_v1(self.signing.verifying_key().to_bytes())
    }
}

impl Custody for UserCustody {
    fn key_ids(&self) -> Vec<KeyId> {
        vec![self.kem_key().key_id()]
    }

    fn open(
        &self,
        grant: &Grant,
        domain: &WrapDomain,
        id: &[u8; 16],
    ) -> Result<SymKey, CryptoError> {
        open_x25519(&self.x25519, grant, domain, id)
    }

    fn sign(&self, msg: &[u8]) -> Result<Sig, CryptoError> {
        Ok(crate::sig::sign_ed25519(&self.signing, msg))
    }

    fn path_cipher(&self) -> Result<PathCipher, CryptoError> {
        Ok(self.path.clone())
    }

    fn fingerprint(&self, scope: FingerprintScope) -> Result<FingerprintKey, CryptoError> {
        match scope {
            FingerprintScope::PhotosPersonal => Ok(self.photos_fingerprint.clone()),
        }
    }

    fn open_display_name_v0(&self, ephemeral: &[u8], ct: &[u8]) -> Result<String, CryptoError> {
        open_display_name(&self.x25519, ephemeral, ct)
    }
}

impl std::fmt::Debug for UserCustody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "UserCustody({:?})", self.kem_key().key_id())
    }
}

fn passphrase_kek(
    passphrase: &str,
    salt: &[u8],
    kib: u32,
) -> Result<Zeroizing<[u8; 32]>, CryptoError> {
    let params =
        Params::new(kib, PASSPHRASE_PASSES, 1, Some(32)).map_err(|_| CryptoError::KeyDerivation)?;
    let mut kek = Zeroizing::new([0u8; 32]);
    Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
        .hash_password_into(passphrase.as_bytes(), salt, kek.as_mut_slice())
        .map_err(|_| CryptoError::KeyDerivation)?;
    Ok(kek)
}

fn device_kek(device_secret: &[u8]) -> Zeroizing<[u8; 32]> {
    let mut kek = Zeroizing::new([0u8; 32]);
    let mut hasher = blake3::Hasher::new_derive_key(DEVICE_WRAP_CONTEXT);
    hasher.update(device_secret);
    hasher.finalize_xof().fill(kek.as_mut_slice());
    kek
}

/// `nonce (12, random) ‖ ChaCha20-Poly1305(kek, nonce, secret)`.
fn seal_secret(kek: &[u8; 32], secret: &[u8; 32]) -> Result<Vec<u8>, CryptoError> {
    let nonce: [u8; NONCE_LEN] = crate::rng::random_bytes();
    let ct = ChaCha20Poly1305::new(kek.into())
        .encrypt(&nonce.into(), secret.as_slice())
        .map_err(|_| CryptoError::Encrypt)?;
    let mut out = Vec::with_capacity(NONCE_LEN + ct.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ct);
    Ok(out)
}

fn open_secret(kek: &[u8; 32], sealed: &[u8]) -> Result<Zeroizing<[u8; 32]>, CryptoError> {
    let (nonce, ct) = sealed
        .split_first_chunk::<NONCE_LEN>()
        .ok_or(CryptoError::Malformed("wrapped identity key"))?;
    let pt = Zeroizing::new(
        ChaCha20Poly1305::new(kek.into())
            .decrypt(nonce.into(), ct)
            .map_err(|_| CryptoError::Decrypt)?,
    );
    let secret: [u8; 32] = pt.as_slice().try_into().map_err(|_| CryptoError::Decrypt)?;
    Ok(Zeroizing::new(secret))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{WrapDomain, seal, verify};

    fn user() -> UserCustody {
        UserCustody::from_keychain(&[42; 32])
    }

    // Impact: every user's X25519 key, path cipher and photo fingerprints
    // derive from the identity key under these contexts; a drift locks a
    // user out of every grant, path and dedupe row they have.
    // Should: derive the frozen public keys from a fixed identity key.
    #[test]
    fn generation_0_derivations_golden() {
        let u = user();
        let derived = [
            hex::encode(u.kem_key().as_legacy_bytes().unwrap()),
            hex::encode(u.sig_key().as_legacy_bytes().unwrap()),
            u.path_cipher()
                .unwrap()
                .encrypt_segment("Documents")
                .unwrap(),
            hex::encode(
                u.fingerprint(FingerprintScope::PhotosPersonal)
                    .unwrap()
                    .hash(b"cloud-id"),
            ),
        ];
        assert_eq!(
            derived,
            [
                "b7dbc1351e13de45e038891c783a65358417a0de43b18703b2a81b5c2ab75f35",
                "197f6b23e16c8532c6abc838facd5ea789be0c76b2920334039bfa8b3d368d61",
                "222f958f1c917adc7f536c99d73e4926c8f3611f111c5c2fe4",
                "bd045f30d2d0b897a1b15d88683fca9ff17baa04b98ece948c230fce90da10a6",
            ]
        );
    }

    // Should: unlock with the passphrase it was wrapped under, to the same
    // keys.
    // Should not: unlock with another passphrase.
    #[test]
    fn passphrase_wrap_round_trip() {
        let u = user();
        let wrap = u.wrap_for_passphrase_with("correct horse", 64).unwrap();
        assert_eq!(wrap.encrypted.len(), 60);
        assert_eq!(wrap.salt.len(), 16);
        let back =
            UserCustody::from_passphrase_with(&wrap.encrypted, &wrap.salt, "correct horse", 64)
                .unwrap();
        assert_eq!(back.sig_key(), u.sig_key());
        assert_eq!(
            UserCustody::from_passphrase_with(&wrap.encrypted, &wrap.salt, "wrong", 64)
                .unwrap_err(),
            CryptoError::Decrypt
        );
    }

    // Should: unlock with the device secret it was wrapped for, to 60 bytes.
    // Should not: unlock with another device's secret or a truncated wrap.
    #[test]
    fn device_wrap_round_trip() {
        let u = user();
        let wrapped = u.wrap_for_device(&[7; 32]).unwrap();
        assert_eq!(wrapped.len(), 60);
        assert_eq!(
            UserCustody::from_device_wrap(&[7; 32], &wrapped)
                .unwrap()
                .sig_key(),
            u.sig_key()
        );
        assert_eq!(
            UserCustody::from_device_wrap(&[8; 32], &wrapped).unwrap_err(),
            CryptoError::Decrypt
        );
        assert_eq!(
            UserCustody::from_device_wrap(&[7; 32], &wrapped[..11]).unwrap_err(),
            CryptoError::Malformed("wrapped identity key")
        );
    }

    // Should: open grants sealed to its KEM key, and rewrap them to another
    // user.
    #[test]
    fn open_and_rewrap() {
        let (alice, bob) = (user(), UserCustody::generate());
        let key = SymKey::generate();
        let grant = seal(
            &WrapDomain::PHOTO_METADATA,
            &[1; 16],
            &key,
            &alice.kem_key(),
        )
        .unwrap();
        assert_eq!(alice.key_ids(), vec![alice.kem_key().key_id()]);
        assert_eq!(
            alice
                .open(&grant, &WrapDomain::PHOTO_METADATA, &[1; 16])
                .unwrap(),
            key
        );
        let to_bob = alice
            .rewrap(
                &grant,
                &WrapDomain::PHOTO_METADATA,
                &[1; 16],
                &bob.kem_key(),
            )
            .unwrap();
        assert_eq!(
            bob.open(&to_bob, &WrapDomain::PHOTO_METADATA, &[1; 16])
                .unwrap(),
            key
        );
        assert_eq!(
            alice.open(&to_bob, &WrapDomain::PHOTO_METADATA, &[1; 16]),
            Err(CryptoError::WrongRecipient)
        );
    }

    // Should: sign so that its own signing key verifies, strictly.
    #[test]
    fn signs_verifiably() {
        let u = user();
        let sig = u.sign(b"tx").unwrap();
        assert_eq!(verify(&u.sig_key(), b"tx", &sig), Ok(()));
    }

    // Should: open a display name sealed to its KEM key.
    #[test]
    fn opens_display_names() {
        let u = user();
        let (ephemeral, ct) = crate::seal_display_name_v0("notes.txt", &u.kem_key()).unwrap();
        assert_eq!(
            u.open_display_name_v0(&ephemeral, &ct).unwrap(),
            "notes.txt"
        );
    }
}
