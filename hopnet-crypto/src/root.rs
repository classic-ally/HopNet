//! Root generations (RFC-028 §Root Generations): the 32-byte secret a user's
//! keys derive from, and what a rotation stores beside each new one.
//!
//! - Generation 0 is the identity key: it IS the Ed25519 seed, and the
//!   X25519, path and fingerprint keys derive from it (FORMAT-FROZEN).
//! - Generation N ≥ 1 is fresh randomness, never derived from an earlier
//!   one (I5). Only its key pairs derive from it. The path and fingerprint
//!   keys index stored data, so they are carried forward, sealed under it.
//! - The root before it is sealed under it too, until nothing is addressed
//!   to that root's keys any more. The other direction never exists: an old
//!   passphrase or device secret opens nothing newer.

use argon2::{Algorithm, Argon2, Params, Version};
use chacha20poly1305::ChaCha20Poly1305;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use ed25519_dalek::SigningKey;
use zeroize::Zeroizing;

use crate::kem::KemSecret;
use crate::{
    CryptoError, FingerprintKey, KemSuite, KeyCommitment, PathCipher, PublicKeyBundle, Suite,
};

const X25519_CONTEXT: &str = "hopnet x25519_secret";
const SIV_KEY_CONTEXT: &str = "hopnet file_path siv_key";
const SIV_NONCE_CONTEXT: &str = "hopnet file_path siv_nonce";
const PHOTO_FINGERPRINT_CONTEXT: &str = "hopnet photos cloud fingerprint v1";
const DEVICE_WRAP_CONTEXT: &str = "hopnet-device-key-wrap-v1";

const ROOT_ED25519_CONTEXT: &str = "hopnet-crypto root ed25519 v1";
const ROOT_X25519_CONTEXT: &str = "hopnet-crypto root x25519 v1";
const ROOT_XWING_CONTEXT: &str = "hopnet-crypto root xwing768 v1";
const ROOT_MLDSA_CONTEXT: &str = "hopnet-crypto root mldsa65 v1";
const ROOT_CARRY_CONTEXT: &str = "hopnet-crypto root carry v1";
const PASSPHRASE_WRAP_AAD: &[u8] = b"hopnet-crypto passphrase wrap v1";

/// Argon2id for passphrase wraps: 1 GiB, 2 passes, 1 lane. Generation 0
/// wraps do not record these (FORMAT-FROZEN); later ones do.
const PASSPHRASE_KIB: u32 = 1_048_576;
const PASSPHRASE_PASSES: u32 = 2;
const PASSPHRASE_LANES: u32 = 1;
const SALT_LEN: usize = 16;
const NONCE_LEN: usize = 12;
/// `nonce (12) ‖ ciphertext (32 + 16)`.
const WRAPPED_ROOT_LEN: usize = NONCE_LEN + 48;

/// Format 1 of a passphrase wrap from generation 1 on:
/// `format (1) ‖ KiB ‖ passes ‖ lanes (u32 BE each) ‖ salt (16) ‖ nonce (12) ‖
/// ciphertext (48)`.
const PASSPHRASE_WRAP_FORMAT: u8 = 1;
const PASSPHRASE_HEADER_LEN: usize = 1 + 3 * 4 + SALT_LEN;
/// Bounds on the parameters a stored wrap may ask for: a node derives with
/// whatever the row says, so a row must not be able to exhaust its memory.
const MAX_PASSPHRASE_KIB: u32 = 4 * PASSPHRASE_KIB;
const MAX_PASSPHRASE_PASSES: u32 = 16;
const MAX_PASSPHRASE_LANES: u32 = 16;

/// A passphrase wrap of the identity key, as stored in
/// `users.encrypted_privkey` (`nonce ‖ ciphertext`) and `users.key_salt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PassphraseWrap {
    /// `nonce (12) ‖ ciphertext (48)`.
    pub encrypted: Vec<u8>,
    /// The 16-byte Argon2 salt.
    pub salt: Vec<u8>,
}

/// What a generation ≥ 1 stores beside its passphrase wrap (`user_roots`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootRecord {
    /// The generation this record belongs to.
    pub generation: u32,
    /// What its KEM key was made under (`user_keys` holds the public half).
    pub kem: KemSuite,
    /// The path and fingerprint keys, sealed under its root.
    pub carried: Vec<u8>,
    /// The root of the generation before it, sealed under its root; `None`
    /// once that generation retired.
    pub previous_root: Option<Vec<u8>>,
}

/// One unlocked root, before its records turn it into a custody
/// ([`crate::UserCustody::unlock`]).
pub struct Root {
    pub(crate) generation: u32,
    pub(crate) secret: Zeroizing<[u8; 32]>,
}

/// The key pairs of one generation.
#[derive(Clone)]
pub(crate) struct RootKeys {
    pub(crate) signing: SigningKey,
    pub(crate) kem: KemSecret,
}

impl RootKeys {
    pub(crate) fn kem_key(&self) -> PublicKeyBundle {
        self.kem.public_key()
    }

    pub(crate) fn sig_key(&self) -> PublicKeyBundle {
        PublicKeyBundle::ed25519_v1(self.signing.verifying_key().to_bytes())
    }
}

/// The keys that index stored data, and so outlive a rotation.
#[derive(Clone)]
pub(crate) struct Carried {
    path_key: Zeroizing<[u8; 64]>,
    path_nonce: [u8; 16],
    photos_fingerprint: Zeroizing<[u8; 32]>,
}

const CARRIED_LEN: usize = 64 + 16 + 32;

impl Carried {
    pub(crate) fn path_cipher(&self) -> PathCipher {
        PathCipher::new(*self.path_key, self.path_nonce)
    }

    pub(crate) fn photos_fingerprint(&self) -> FingerprintKey {
        FingerprintKey::new(*self.photos_fingerprint)
    }

    fn to_bytes(&self) -> Zeroizing<Vec<u8>> {
        let mut out = Zeroizing::new(Vec::with_capacity(CARRIED_LEN));
        out.extend_from_slice(self.path_key.as_slice());
        out.extend_from_slice(&self.path_nonce);
        out.extend_from_slice(self.photos_fingerprint.as_slice());
        out
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self, CryptoError> {
        if bytes.len() != CARRIED_LEN {
            return Err(CryptoError::Malformed("carried keys"));
        }
        let mut out = Carried {
            path_key: Zeroizing::new([0; 64]),
            path_nonce: [0; 16],
            photos_fingerprint: Zeroizing::new([0; 32]),
        };
        out.path_key.copy_from_slice(&bytes[..64]);
        out.path_nonce.copy_from_slice(&bytes[64..80]);
        out.photos_fingerprint.copy_from_slice(&bytes[80..]);
        Ok(out)
    }
}

/// Which sealed value a carry ciphertext is; bound into it with the
/// generation, so one cannot be passed off as the other.
#[derive(Clone, Copy)]
enum CarryKind {
    PreviousRoot = 0,
    Carried = 1,
}

impl Root {
    /// A new user's root: the identity key.
    pub(crate) fn identity() -> Self {
        Root {
            generation: 0,
            secret: Zeroizing::new(crate::rng::random_bytes()),
        }
    }

    /// A later generation's root: fresh randomness (I5).
    pub(crate) fn fresh(generation: u32) -> Self {
        Root {
            generation,
            secret: Zeroizing::new(crate::rng::random_bytes()),
        }
    }

    /// The generation this root belongs to.
    pub fn generation(&self) -> u32 {
        self.generation
    }

    /// A root out of the macOS keychain, with the generation stored there.
    pub fn from_keychain(generation: u32, secret: &[u8; 32]) -> Self {
        Root {
            generation,
            secret: Zeroizing::new(*secret),
        }
    }

    /// Generation 0, from its passphrase (`users.encrypted_privkey`,
    /// `users.key_salt`).
    pub fn from_identity_passphrase(
        encrypted: &[u8],
        salt: &[u8],
        passphrase: &str,
    ) -> Result<Self, CryptoError> {
        Self::from_identity_passphrase_with(encrypted, salt, passphrase, PASSPHRASE_KIB)
    }

    pub(crate) fn from_identity_passphrase_with(
        encrypted: &[u8],
        salt: &[u8],
        passphrase: &str,
        kib: u32,
    ) -> Result<Self, CryptoError> {
        let kek = passphrase_kek(passphrase, salt, kib, PASSPHRASE_PASSES, PASSPHRASE_LANES)?;
        Ok(Root {
            generation: 0,
            secret: open_secret(&kek, encrypted)?,
        })
    }

    /// Generation ≥ 1, from its passphrase (`user_roots.passphrase_wrap`).
    pub fn from_passphrase(
        generation: u32,
        wrap: &[u8],
        passphrase: &str,
    ) -> Result<Self, CryptoError> {
        const WHAT: CryptoError = CryptoError::Malformed("passphrase wrap");
        if wrap.len() != PASSPHRASE_HEADER_LEN + WRAPPED_ROOT_LEN
            || wrap[0] != PASSPHRASE_WRAP_FORMAT
        {
            return Err(WHAT);
        }
        let (header, sealed) = wrap.split_at(PASSPHRASE_HEADER_LEN);
        let word = |at: usize| u32::from_be_bytes(header[at..at + 4].try_into().expect("4 bytes"));
        let (kib, passes, lanes) = (word(1), word(5), word(9));
        if kib > MAX_PASSPHRASE_KIB
            || passes > MAX_PASSPHRASE_PASSES
            || lanes > MAX_PASSPHRASE_LANES
        {
            return Err(WHAT);
        }
        let kek = passphrase_kek(passphrase, &header[13..], kib, passes, lanes)?;
        Ok(Root {
            generation,
            secret: open_bound(&kek, sealed, &passphrase_aad(generation, header))?,
        })
    }

    pub(crate) fn wrap_identity_for_passphrase(
        &self,
        passphrase: &str,
        kib: u32,
    ) -> Result<PassphraseWrap, CryptoError> {
        let salt: [u8; SALT_LEN] = crate::rng::random_bytes();
        let kek = passphrase_kek(passphrase, &salt, kib, PASSPHRASE_PASSES, PASSPHRASE_LANES)?;
        Ok(PassphraseWrap {
            encrypted: seal_secret(&kek, &self.secret)?,
            salt: salt.to_vec(),
        })
    }

    pub(crate) fn wrap_for_passphrase(
        &self,
        passphrase: &str,
        kib: u32,
    ) -> Result<Vec<u8>, CryptoError> {
        let salt: [u8; SALT_LEN] = crate::rng::random_bytes();
        let mut out = Vec::with_capacity(PASSPHRASE_HEADER_LEN + WRAPPED_ROOT_LEN);
        out.push(PASSPHRASE_WRAP_FORMAT);
        for word in [kib, PASSPHRASE_PASSES, PASSPHRASE_LANES] {
            out.extend_from_slice(&word.to_be_bytes());
        }
        out.extend_from_slice(&salt);
        let kek = passphrase_kek(passphrase, &salt, kib, PASSPHRASE_PASSES, PASSPHRASE_LANES)?;
        let aad = passphrase_aad(self.generation, &out);
        out.extend_from_slice(&seal_bound(&kek, self.secret.as_slice(), &aad)?);
        Ok(out)
    }

    /// The root a device secret unwraps (`device_tokens.wrapped_user_key`,
    /// `device_tokens.root_generation`).
    pub fn from_device_wrap(
        generation: u32,
        device_secret: &[u8],
        wrapped: &[u8],
    ) -> Result<Self, CryptoError> {
        Ok(Root {
            generation,
            secret: open_secret(&device_kek(device_secret), wrapped)?,
        })
    }

    pub(crate) fn wrap_for_device(&self, device_secret: &[u8]) -> Result<Vec<u8>, CryptoError> {
        seal_secret(&device_kek(device_secret), &self.secret)
    }

    /// Generation 0's key pairs.
    pub(crate) fn identity_keys(&self) -> RootKeys {
        debug_assert_eq!(self.generation, 0);
        RootKeys {
            signing: SigningKey::from_bytes(&self.secret),
            kem: KemSecret::from_seed(KemSuite::X25519V1, &self.derive::<32>(X25519_CONTEXT)),
        }
    }

    /// The key pairs of a generation ≥ 1 whose KEM key is of suite `kem`.
    pub(crate) fn keys(&self, kem: KemSuite) -> RootKeys {
        debug_assert_ne!(self.generation, 0);
        let context = match kem {
            KemSuite::X25519V1 => ROOT_X25519_CONTEXT,
            KemSuite::XWing768V1 => ROOT_XWING_CONTEXT,
        };
        RootKeys {
            signing: SigningKey::from_bytes(&self.derive::<32>(ROOT_ED25519_CONTEXT)),
            kem: KemSecret::from_seed(kem, &self.derive::<32>(context)),
        }
    }

    pub(crate) fn ml_dsa_seed(&self) -> Zeroizing<[u8; 32]> {
        self.derive::<32>(ROOT_MLDSA_CONTEXT)
    }

    /// The commitment to what this generation will sign with, `keys` being its
    /// key pairs. None = generation 0, whose root may be open to whoever copied
    /// its passphrase wrap, or one whose KEM key is not hybrid.
    pub(crate) fn key_commitment(&self, keys: &RootKeys) -> Option<KeyCommitment> {
        let ed25519 = keys.signing.verifying_key().to_bytes();
        let kem = keys.kem_key();
        if self.generation == 0 || kem.suite() != Suite::XWing768V1 {
            return None;
        }
        crate::commitment::commit(&ed25519, &self.ml_dsa_seed(), &kem)
    }

    /// Generation 0's path and fingerprint keys, which every later
    /// generation carries.
    pub(crate) fn identity_carried(&self) -> Carried {
        debug_assert_eq!(self.generation, 0);
        Carried {
            path_key: self.derive::<64>(SIV_KEY_CONTEXT),
            path_nonce: *self.derive::<16>(SIV_NONCE_CONTEXT),
            photos_fingerprint: self.derive::<32>(PHOTO_FINGERPRINT_CONTEXT),
        }
    }

    pub(crate) fn seal_carried(&self, carried: &Carried) -> Result<Vec<u8>, CryptoError> {
        self.seal_carry(CarryKind::Carried, &carried.to_bytes())
    }

    pub(crate) fn open_carried(&self, sealed: &[u8]) -> Result<Carried, CryptoError> {
        Carried::from_bytes(&self.open_carry(CarryKind::Carried, sealed)?)
    }

    pub(crate) fn seal_previous(&self, previous: &Root) -> Result<Vec<u8>, CryptoError> {
        self.seal_carry(CarryKind::PreviousRoot, previous.secret.as_slice())
    }

    pub(crate) fn open_previous(&self, sealed: &[u8]) -> Result<Root, CryptoError> {
        let generation = self
            .generation
            .checked_sub(1)
            .ok_or(CryptoError::Malformed("root generation"))?;
        let bytes = self.open_carry(CarryKind::PreviousRoot, sealed)?;
        let mut secret = Zeroizing::new([0u8; 32]);
        if bytes.len() != secret.len() {
            return Err(CryptoError::Malformed("previous root"));
        }
        secret.copy_from_slice(&bytes);
        Ok(Root { generation, secret })
    }

    fn seal_carry(&self, kind: CarryKind, plaintext: &[u8]) -> Result<Vec<u8>, CryptoError> {
        seal_bound(
            &self.derive::<32>(ROOT_CARRY_CONTEXT),
            plaintext,
            &self.carry_aad(kind),
        )
    }

    fn open_carry(
        &self,
        kind: CarryKind,
        sealed: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>, CryptoError> {
        open_bound_bytes(
            &self.derive::<32>(ROOT_CARRY_CONTEXT),
            sealed,
            &self.carry_aad(kind),
        )
    }

    fn carry_aad(&self, kind: CarryKind) -> [u8; 5] {
        let mut aad = [kind as u8; 5];
        aad[1..].copy_from_slice(&self.generation.to_be_bytes());
        aad
    }

    fn derive<const N: usize>(&self, context: &str) -> Zeroizing<[u8; N]> {
        let mut out = Zeroizing::new([0u8; N]);
        let mut hasher = blake3::Hasher::new_derive_key(context);
        hasher.update(self.secret.as_slice());
        hasher.finalize_xof().fill(out.as_mut_slice());
        out
    }
}

impl std::fmt::Debug for Root {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Root(generation {})", self.generation)
    }
}

/// The cost every new passphrase wrap is made with.
pub(crate) const fn passphrase_kib() -> u32 {
    PASSPHRASE_KIB
}

fn passphrase_kek(
    passphrase: &str,
    salt: &[u8],
    kib: u32,
    passes: u32,
    lanes: u32,
) -> Result<Zeroizing<[u8; 32]>, CryptoError> {
    let params =
        Params::new(kib, passes, lanes, Some(32)).map_err(|_| CryptoError::KeyDerivation)?;
    let mut kek = Zeroizing::new([0u8; 32]);
    Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
        .hash_password_into(passphrase.as_bytes(), salt, kek.as_mut_slice())
        .map_err(|_| CryptoError::KeyDerivation)?;
    Ok(kek)
}

fn passphrase_aad(generation: u32, header: &[u8]) -> Vec<u8> {
    let mut aad = PASSPHRASE_WRAP_AAD.to_vec();
    aad.extend_from_slice(&generation.to_be_bytes());
    aad.extend_from_slice(header);
    aad
}

fn device_kek(device_secret: &[u8]) -> Zeroizing<[u8; 32]> {
    let mut kek = Zeroizing::new([0u8; 32]);
    let mut hasher = blake3::Hasher::new_derive_key(DEVICE_WRAP_CONTEXT);
    hasher.update(device_secret);
    hasher.finalize_xof().fill(kek.as_mut_slice());
    kek
}

/// `nonce (12, random) ‖ ChaCha20-Poly1305(kek, nonce, secret)`: generation 0
/// passphrase wraps and every device wrap (FORMAT-FROZEN).
fn seal_secret(kek: &[u8; 32], secret: &[u8; 32]) -> Result<Vec<u8>, CryptoError> {
    seal_bound(kek, secret, &[])
}

fn open_secret(kek: &[u8; 32], sealed: &[u8]) -> Result<Zeroizing<[u8; 32]>, CryptoError> {
    open_bound(kek, sealed, &[])
}

fn seal_bound(kek: &[u8; 32], msg: &[u8], aad: &[u8]) -> Result<Vec<u8>, CryptoError> {
    let nonce: [u8; NONCE_LEN] = crate::rng::random_bytes();
    let ct = ChaCha20Poly1305::new(kek.into())
        .encrypt(&nonce.into(), Payload { msg, aad })
        .map_err(|_| CryptoError::Encrypt)?;
    let mut out = Vec::with_capacity(NONCE_LEN + ct.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ct);
    Ok(out)
}

fn open_bound(
    kek: &[u8; 32],
    sealed: &[u8],
    aad: &[u8],
) -> Result<Zeroizing<[u8; 32]>, CryptoError> {
    let pt = open_bound_bytes(kek, sealed, aad)?;
    let mut secret = Zeroizing::new([0u8; 32]);
    if pt.len() != secret.len() {
        return Err(CryptoError::Decrypt);
    }
    secret.copy_from_slice(&pt);
    Ok(secret)
}

fn open_bound_bytes(
    kek: &[u8; 32],
    sealed: &[u8],
    aad: &[u8],
) -> Result<Zeroizing<Vec<u8>>, CryptoError> {
    let (nonce, msg) = sealed
        .split_first_chunk::<NONCE_LEN>()
        .ok_or(CryptoError::Malformed("wrapped identity key"))?;
    ChaCha20Poly1305::new(kek.into())
        .decrypt(nonce.into(), Payload { msg, aad })
        .map(Zeroizing::new)
        .map_err(|_| CryptoError::Decrypt)
}
