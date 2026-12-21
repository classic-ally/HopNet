//! Signatures (RFC-028 §Transaction Format v2 tags them on the wire from
//! Phase 2; in Phase 1 they travel as today's 64 bytes).

use ed25519_dalek::{Signature, VerifyingKey};

use crate::suite::split_suite;
use crate::{CryptoError, PublicKeyBundle, SigSuite, Suite};

const ED25519_SIG_LEN: usize = 64;

/// A signature of one suite.
#[derive(Clone, PartialEq, Eq)]
pub struct Sig {
    suite: SigSuite,
    bytes: Vec<u8>,
}

impl Sig {
    /// An Ed25519 signature from today's 64 bytes.
    pub fn ed25519_v1(bytes: [u8; ED25519_SIG_LEN]) -> Self {
        Sig {
            suite: SigSuite::Ed25519V1,
            bytes: bytes.to_vec(),
        }
    }

    /// The suite it was made under.
    pub fn suite(&self) -> SigSuite {
        self.suite
    }

    /// Today's 64 bytes, for the untagged transaction format.
    pub fn as_legacy_bytes(&self) -> Option<[u8; ED25519_SIG_LEN]> {
        match self.suite {
            SigSuite::Ed25519V1 => self.bytes.as_slice().try_into().ok(),
            SigSuite::Ed25519MlDsa65V1 => None,
        }
    }

    /// Canonical encoding: `suite (u16 BE) ‖ signature`.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(2 + self.bytes.len());
        out.extend_from_slice(&Suite::from(self.suite).code().to_be_bytes());
        out.extend_from_slice(&self.bytes);
        out
    }

    /// Decode the canonical encoding. Only supported signature suites decode.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, CryptoError> {
        let (suite, sig) = split_suite(bytes, "signature")?;
        let sig_suite = suite
            .sig()
            .ok_or(CryptoError::WrongSuiteKind(suite.code()))?;
        if !suite.supported() {
            return Err(CryptoError::UnsupportedSuite(suite.code()));
        }
        if sig.len() != ED25519_SIG_LEN {
            return Err(CryptoError::Malformed("signature"));
        }
        Ok(Sig {
            suite: sig_suite,
            bytes: sig.to_vec(),
        })
    }
}

impl std::fmt::Debug for Sig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Sig({:?})", self.suite)
    }
}

/// Verify `sig` over `msg` with `key`. Ed25519 verification is strict
/// (`verify_strict`: no small-order keys, canonical `S`), the same check
/// transactions use today; votes keep their own lax check inside
/// hopnet-consensus until Phase 2.
pub fn verify(key: &PublicKeyBundle, msg: &[u8], sig: &Sig) -> Result<(), CryptoError> {
    match (key.suite(), sig.suite) {
        (Suite::Ed25519V1, SigSuite::Ed25519V1) => {
            let key = VerifyingKey::from_bytes(
                key.as_legacy_bytes()
                    .ok_or(CryptoError::Malformed("public key"))?,
            )
            .map_err(|_| CryptoError::BadSignature)?;
            let bytes: [u8; ED25519_SIG_LEN] = sig
                .bytes
                .as_slice()
                .try_into()
                .map_err(|_| CryptoError::Malformed("signature"))?;
            key.verify_strict(msg, &Signature::from_bytes(&bytes))
                .map_err(|_| CryptoError::BadSignature)
        }
        (suite, _) if suite.sig().is_none() => Err(CryptoError::WrongSuiteKind(suite.code())),
        (suite, _) => Err(CryptoError::UnsupportedSuite(suite.code())),
    }
}

pub(crate) fn sign_ed25519(key: &ed25519_dalek::SigningKey, msg: &[u8]) -> Sig {
    use ed25519_dalek::Signer;
    Sig::ed25519_v1(key.sign(msg).to_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signer() -> (ed25519_dalek::SigningKey, PublicKeyBundle) {
        let key = ed25519_dalek::SigningKey::from_bytes(&[0x24; 32]);
        let public = PublicKeyBundle::ed25519_v1(key.verifying_key().to_bytes());
        (key, public)
    }

    // Should: verify its own signature.
    // Should not: verify after the message or the signature changes.
    #[test]
    fn sign_verify() {
        let (key, public) = signer();
        let sig = sign_ed25519(&key, b"hello");
        assert_eq!(verify(&public, b"hello", &sig), Ok(()));
        assert_eq!(
            verify(&public, b"hellp", &sig),
            Err(CryptoError::BadSignature)
        );
        let mut bytes = sig.as_legacy_bytes().unwrap();
        bytes[0] ^= 1;
        assert_eq!(
            verify(&public, b"hello", &Sig::ed25519_v1(bytes)),
            Err(CryptoError::BadSignature)
        );
    }

    // Should not: verify with a KEM key.
    #[test]
    fn kem_key_cannot_verify() {
        let (key, _) = signer();
        let sig = sign_ed25519(&key, b"x");
        assert_eq!(
            verify(&PublicKeyBundle::x25519_v1([1; 32]), b"x", &sig),
            Err(CryptoError::WrongSuiteKind(0))
        );
    }

    // Should: round-trip the canonical encoding, 66 bytes for Ed25519.
    // Should not: decode a KEM suite or a short signature.
    #[test]
    fn canonical_encoding() {
        let (key, _) = signer();
        let sig = sign_ed25519(&key, b"x");
        let bytes = sig.to_bytes();
        assert_eq!(bytes.len(), 66);
        assert_eq!(&bytes[..2], &[0, 1]);
        assert_eq!(Sig::from_bytes(&bytes), Ok(sig));
        let mut kem = bytes.clone();
        kem[1] = 0;
        assert_eq!(Sig::from_bytes(&kem), Err(CryptoError::WrongSuiteKind(0)));
        assert_eq!(
            Sig::from_bytes(&bytes[..65]),
            Err(CryptoError::Malformed("signature"))
        );
    }
}
