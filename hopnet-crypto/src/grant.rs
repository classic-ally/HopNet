//! Grants: a 32-byte key wrapped to one recipient (RFC-028 §Wraps and
//! Recipients).
//!
//! `X25519V1` is the pre-RFC-028 ECIES wrap, unchanged:
//! - a fresh ephemeral X25519 key; DH with the recipient;
//! - wrap key = BLAKE3 `derive_key(domain key context)` over the shared
//!   secret;
//! - nonce = BLAKE3 `derive_key(domain nonce context)` over
//!   `id (16) ‖ recipient public key (32) ‖ ephemeral public key (32)`,
//!   12 bytes;
//! - ChaCha20-Poly1305 over the 32-byte key, no AAD: 48 bytes.

use chacha20poly1305::ChaCha20Poly1305;
use chacha20poly1305::aead::{Aead, KeyInit};
use x25519_dalek::{PublicKey as X25519Public, StaticSecret};

use crate::suite::split_suite;
use crate::{CryptoError, KemSuite, KeyId, PublicKeyBundle, Suite, SymKey, WrapDomain};

/// Length of a wrapped 32-byte key: the key plus a 16-byte tag.
const CT_LEN: usize = 48;

/// A 32-byte key wrapped to one [`KeyId`] under a [`WrapDomain`] and a
/// 16-byte id binding.
#[derive(Clone, PartialEq, Eq)]
pub struct Grant {
    suite: KemSuite,
    recipient: KeyId,
    encap: Vec<u8>,
    ct: [u8; CT_LEN],
}

impl Grant {
    /// The suite the grant was sealed under.
    pub fn suite(&self) -> KemSuite {
        self.suite
    }

    /// Who can open it.
    pub fn recipient(&self) -> KeyId {
        self.recipient
    }

    /// A grant from today's row and envelope fields: the recipient's X25519
    /// key, the ephemeral key, and the 48-byte wrapped key.
    pub fn from_x25519_v1(
        recipient_pubkey: &[u8; 32],
        ephemeral_pubkey: &[u8; 32],
        wrapped: &[u8],
    ) -> Result<Self, CryptoError> {
        let ct: [u8; CT_LEN] = wrapped
            .try_into()
            .map_err(|_| CryptoError::Malformed("wrapped key"))?;
        Ok(Grant {
            suite: KemSuite::X25519V1,
            recipient: PublicKeyBundle::x25519_v1(*recipient_pubkey).key_id(),
            encap: ephemeral_pubkey.to_vec(),
            ct,
        })
    }

    /// Today's fields back out of a suite-0 grant: the ephemeral key and the
    /// wrapped key. The recipient's key is whatever it was sealed to.
    pub fn to_x25519_v1(&self) -> Option<([u8; 32], [u8; CT_LEN])> {
        match self.suite {
            KemSuite::X25519V1 => Some((self.encap.as_slice().try_into().ok()?, self.ct)),
            KemSuite::XWing768V1 => None,
        }
    }

    /// Canonical encoding: `suite (u16 BE) ‖ recipient KeyId (32) ‖
    /// encapsulation ‖ ciphertext (48)`.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(2 + 32 + self.encap.len() + CT_LEN);
        out.extend_from_slice(&Suite::from(self.suite).code().to_be_bytes());
        out.extend_from_slice(self.recipient.as_bytes());
        out.extend_from_slice(&self.encap);
        out.extend_from_slice(&self.ct);
        out
    }

    /// BLAKE3 of the encoding: names the exact grant a replacement was made
    /// from, so that it does not land on a newer one.
    pub fn digest(&self) -> [u8; 32] {
        *blake3::hash(&self.to_bytes()).as_bytes()
    }

    /// Decode the canonical encoding. Only supported KEM suites decode.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, CryptoError> {
        let (suite, rest) = split_suite(bytes, "grant")?;
        let kem = suite
            .kem()
            .ok_or(CryptoError::WrongSuiteKind(suite.code()))?;
        if !suite.supported() {
            return Err(CryptoError::UnsupportedSuite(suite.code()));
        }
        let encap_len = match kem {
            KemSuite::X25519V1 => 32,
            KemSuite::XWing768V1 => unreachable!("unsupported suites returned above"),
        };
        if rest.len() != 32 + encap_len + CT_LEN {
            return Err(CryptoError::Malformed("grant"));
        }
        let (recipient, rest) = rest.split_at(32);
        let (encap, ct) = rest.split_at(encap_len);
        Ok(Grant {
            suite: kem,
            recipient: KeyId::from_bytes(recipient.try_into().expect("split at 32")),
            encap: encap.to_vec(),
            ct: ct.try_into().expect("length checked"),
        })
    }
}

impl std::fmt::Debug for Grant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Grant({:?} to {:?})", self.suite, self.recipient)
    }
}

/// Seal `key` to `to` under `domain`, bound to `id` (a blob, photo or
/// library id).
pub fn seal(
    domain: &WrapDomain,
    id: &[u8; 16],
    key: &SymKey,
    to: &PublicKeyBundle,
) -> Result<Grant, CryptoError> {
    seal_with_ephemeral(domain, id, key, to, crate::rng::random_bytes())
}

/// [`seal`] with the ephemeral secret supplied: known-answer tests only, and
/// the public entry point above.
pub(crate) fn seal_with_ephemeral(
    domain: &WrapDomain,
    id: &[u8; 16],
    key: &SymKey,
    to: &PublicKeyBundle,
    ephemeral: [u8; 32],
) -> Result<Grant, CryptoError> {
    let recipient = x25519_recipient(to)?;
    let ephemeral = StaticSecret::from(ephemeral);
    let ephemeral_public = X25519Public::from(&ephemeral);
    let shared = ephemeral.diffie_hellman(&X25519Public::from(recipient));

    let cipher = ChaCha20Poly1305::new(&wrap_key(domain, shared.as_bytes()).into());
    let nonce = wrap_nonce(domain, id, &recipient, ephemeral_public.as_bytes());
    let ct = cipher
        .encrypt(&nonce.into(), key.expose_bytes().as_slice())
        .map_err(|_| CryptoError::Encrypt)?;
    Ok(Grant {
        suite: KemSuite::X25519V1,
        recipient: to.key_id(),
        encap: ephemeral_public.as_bytes().to_vec(),
        ct: ct.try_into().map_err(|_| CryptoError::Encrypt)?,
    })
}

/// Open a suite-0 grant with the recipient's X25519 secret. Custody
/// implementations call this after matching the grant's [`KeyId`].
pub(crate) fn open_x25519(
    secret: &StaticSecret,
    grant: &Grant,
    domain: &WrapDomain,
    id: &[u8; 16],
) -> Result<SymKey, CryptoError> {
    let own = X25519Public::from(secret);
    if grant.recipient != PublicKeyBundle::x25519_v1(*own.as_bytes()).key_id() {
        return Err(CryptoError::WrongRecipient);
    }
    let (ephemeral, ct) = grant.to_x25519_v1().ok_or(CryptoError::UnsupportedSuite(
        Suite::from(grant.suite).code(),
    ))?;
    let shared = secret.diffie_hellman(&X25519Public::from(ephemeral));

    let cipher = ChaCha20Poly1305::new(&wrap_key(domain, shared.as_bytes()).into());
    let nonce = wrap_nonce(domain, id, own.as_bytes(), &ephemeral);
    let key = cipher
        .decrypt(&nonce.into(), ct.as_slice())
        .map_err(|_| CryptoError::Decrypt)?;
    let key: [u8; 32] = key.try_into().map_err(|_| CryptoError::Decrypt)?;
    Ok(SymKey::from_bytes(key))
}

fn x25519_recipient(to: &PublicKeyBundle) -> Result<[u8; 32], CryptoError> {
    match to.suite().kem() {
        Some(KemSuite::X25519V1) => Ok(*to
            .as_legacy_bytes()
            .ok_or(CryptoError::Malformed("public key"))?),
        Some(KemSuite::XWing768V1) => Err(CryptoError::UnsupportedSuite(to.suite().code())),
        None => Err(CryptoError::WrongSuiteKind(to.suite().code())),
    }
}

fn wrap_key(domain: &WrapDomain, shared_secret: &[u8; 32]) -> [u8; 32] {
    let mut key = [0u8; 32];
    let mut hasher = blake3::Hasher::new_derive_key(domain.key_context());
    hasher.update(shared_secret);
    hasher.finalize_xof().fill(&mut key);
    key
}

fn wrap_nonce(
    domain: &WrapDomain,
    id: &[u8; 16],
    recipient: &[u8; 32],
    ephemeral: &[u8; 32],
) -> [u8; 12] {
    let mut nonce = [0u8; 12];
    let mut hasher = blake3::Hasher::new_derive_key(domain.nonce_context());
    hasher.update(id);
    hasher.update(recipient);
    hasher.update(ephemeral);
    hasher.finalize_xof().fill(&mut nonce);
    nonce
}

// --- drive display names (frozen, Phase 2 replaces it) ---------------------

const DISPLAY_NAME_KEY_CONTEXT: &str = "hopnet display_name_wrap";
const DISPLAY_NAME_NONCE_CONTEXT: &str = "hopnet display_name_nonce";

/// Encrypt a shared file's display name to its recipient: drive's
/// hand-rolled ECIES, kept byte for byte until Phase 2 replaces it with a
/// [`SymKey`] sealed under a drive [`WrapDomain`]. Returns
/// `(ephemeral public key, ciphertext)`.
pub fn seal_display_name_v0(
    name: &str,
    to: &PublicKeyBundle,
) -> Result<(Vec<u8>, Vec<u8>), CryptoError> {
    seal_display_name_with_ephemeral(name, to, crate::rng::random_bytes())
}

pub(crate) fn seal_display_name_with_ephemeral(
    name: &str,
    to: &PublicKeyBundle,
    ephemeral: [u8; 32],
) -> Result<(Vec<u8>, Vec<u8>), CryptoError> {
    let recipient = x25519_recipient(to)?;
    let ephemeral = StaticSecret::from(ephemeral);
    let ephemeral_public = X25519Public::from(&ephemeral);
    let shared = ephemeral.diffie_hellman(&X25519Public::from(recipient));
    let ct = display_name_cipher(shared.as_bytes())
        .encrypt(
            &display_name_nonce(ephemeral_public.as_bytes()).into(),
            name.as_bytes(),
        )
        .map_err(|_| CryptoError::Encrypt)?;
    Ok((ephemeral_public.as_bytes().to_vec(), ct))
}

pub(crate) fn open_display_name(
    secret: &StaticSecret,
    ephemeral: &[u8],
    ct: &[u8],
) -> Result<String, CryptoError> {
    let ephemeral: [u8; 32] = ephemeral
        .try_into()
        .map_err(|_| CryptoError::Malformed("ephemeral public key"))?;
    let shared = secret.diffie_hellman(&X25519Public::from(ephemeral));
    let name = display_name_cipher(shared.as_bytes())
        .decrypt(&display_name_nonce(&ephemeral).into(), ct)
        .map_err(|_| CryptoError::Decrypt)?;
    String::from_utf8(name).map_err(|_| CryptoError::Malformed("display name"))
}

fn display_name_cipher(shared_secret: &[u8; 32]) -> ChaCha20Poly1305 {
    let mut key = [0u8; 32];
    let mut hasher = blake3::Hasher::new_derive_key(DISPLAY_NAME_KEY_CONTEXT);
    hasher.update(shared_secret);
    hasher.finalize_xof().fill(&mut key);
    ChaCha20Poly1305::new(&key.into())
}

fn display_name_nonce(ephemeral: &[u8; 32]) -> [u8; 12] {
    let mut nonce = [0u8; 12];
    let mut hasher = blake3::Hasher::new_derive_key(DISPLAY_NAME_NONCE_CONTEXT);
    hasher.update(ephemeral);
    hasher.finalize_xof().fill(&mut nonce);
    nonce
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recipient() -> (StaticSecret, PublicKeyBundle) {
        let secret = StaticSecret::from([0x11u8; 32]);
        let public = PublicKeyBundle::x25519_v1(*X25519Public::from(&secret).as_bytes());
        (secret, public)
    }

    const ID: [u8; 16] = [0x5a; 16];

    // Impact: suite-0 grants must stay byte-identical to every existing
    // blob_access, photo and library wrap; a drift makes stored keys
    // unopenable.
    // Should: produce the frozen bytes for a fixed key, recipient and
    // ephemeral.
    #[test]
    fn seal_golden() {
        let (_, to) = recipient();
        let grant = seal_with_ephemeral(
            &WrapDomain::BLOB,
            &ID,
            &SymKey::from_bytes([0x42; 32]),
            &to,
            [0x33; 32],
        )
        .unwrap();
        let (ephemeral, ct) = grant.to_x25519_v1().unwrap();
        assert_eq!(
            [hex::encode(ephemeral), hex::encode(ct)],
            [
                "7b0d47d93427f8311160781c7c733fd89f88970aef490d8aa0ee19a4cb8a1b14",
                "257e7a6cd5732ad1423ef7eee032f3026ae9b6e446cf222a1792da52499c76d4a6f959c7cb548d6fcdce4c40a033bc60",
            ]
        );
    }

    // Should: open what it sealed, in every domain.
    // Should not: open under a different domain or id.
    #[test]
    fn seal_open_round_trip_and_binding() {
        let (secret, to) = recipient();
        let key = SymKey::from_bytes([0x42; 32]);
        for domain in [
            WrapDomain::BLOB,
            WrapDomain::PHOTO_METADATA,
            WrapDomain::PHOTO_LIBRARY,
        ] {
            let grant = seal(&domain, &ID, &key, &to).unwrap();
            assert_eq!(open_x25519(&secret, &grant, &domain, &ID).unwrap(), key);
            assert_eq!(
                open_x25519(&secret, &grant, &domain, &[0; 16]),
                Err(CryptoError::Decrypt)
            );
        }
        let grant = seal(&WrapDomain::BLOB, &ID, &key, &to).unwrap();
        assert_eq!(
            open_x25519(&secret, &grant, &WrapDomain::PHOTO_METADATA, &ID),
            Err(CryptoError::Decrypt)
        );
    }

    // Should not: let another key's holder open a grant, even past the
    // KeyId check.
    #[test]
    fn wrong_recipient_is_refused() {
        let (_, to) = recipient();
        let grant = seal(&WrapDomain::BLOB, &ID, &SymKey::generate(), &to).unwrap();
        let other = StaticSecret::from([0x22u8; 32]);
        assert_eq!(
            open_x25519(&other, &grant, &WrapDomain::BLOB, &ID),
            Err(CryptoError::WrongRecipient)
        );
    }

    // Should: carry today's (recipient, ephemeral, wrapped) fields through a
    // grant and back unchanged.
    #[test]
    fn legacy_fields_round_trip() {
        let (secret, to) = recipient();
        let grant = seal(&WrapDomain::BLOB, &ID, &SymKey::from_bytes([1; 32]), &to).unwrap();
        let (ephemeral, ct) = grant.to_x25519_v1().unwrap();
        let back = Grant::from_x25519_v1(to.as_legacy_bytes().unwrap(), &ephemeral, &ct).unwrap();
        assert_eq!(back, grant);
        assert!(open_x25519(&secret, &back, &WrapDomain::BLOB, &ID).is_ok());
        assert_eq!(
            Grant::from_x25519_v1(to.as_legacy_bytes().unwrap(), &ephemeral, &ct[..47]),
            Err(CryptoError::Malformed("wrapped key"))
        );
    }

    // Should: encode a suite-0 grant as suite, KeyId, ephemeral and
    // ciphertext, 114 bytes, and decode it back.
    // Should not: decode a signature suite, an unsupported suite, or a
    // wrong length.
    #[test]
    fn canonical_encoding() {
        let (_, to) = recipient();
        let grant = seal(&WrapDomain::BLOB, &ID, &SymKey::generate(), &to).unwrap();
        let bytes = grant.to_bytes();
        assert_eq!(bytes.len(), 114);
        assert_eq!(&bytes[..2], &[0, 0]);
        assert_eq!(&bytes[2..34], to.key_id().as_bytes());
        assert_eq!(Grant::from_bytes(&bytes), Ok(grant));

        let mut sig_suite = bytes.clone();
        sig_suite[1] = 1;
        assert_eq!(
            Grant::from_bytes(&sig_suite),
            Err(CryptoError::WrongSuiteKind(1))
        );
        let mut xwing = bytes.clone();
        xwing[1] = 2;
        assert_eq!(
            Grant::from_bytes(&xwing),
            Err(CryptoError::UnsupportedSuite(2))
        );
        assert_eq!(
            Grant::from_bytes(&bytes[..113]),
            Err(CryptoError::Malformed("grant"))
        );
    }

    // Should not: seal to a signing key.
    #[test]
    fn sealing_to_a_signature_key_is_refused() {
        let to = PublicKeyBundle::ed25519_v1([3; 32]);
        assert_eq!(
            seal(&WrapDomain::BLOB, &ID, &SymKey::generate(), &to),
            Err(CryptoError::WrongSuiteKind(1))
        );
    }

    // Impact: stored incoming_shares rows hold names under this exact
    // construction; a drift hides every shared file's name.
    // Should: produce the frozen display-name ciphertext, and open it.
    #[test]
    fn display_name_golden_and_round_trip() {
        let (secret, to) = recipient();
        let (ephemeral, ct) =
            seal_display_name_with_ephemeral("report.pdf", &to, [0x33; 32]).unwrap();
        assert_eq!(
            hex::encode(&ct),
            "636b8edc342f6b11dff76bbb14e12b676c85e7971b6aef5b9b99"
        );
        assert_eq!(
            open_display_name(&secret, &ephemeral, &ct).unwrap(),
            "report.pdf"
        );
        assert_eq!(
            open_display_name(&secret, &ephemeral[..31], &ct),
            Err(CryptoError::Malformed("ephemeral public key"))
        );
    }
}
