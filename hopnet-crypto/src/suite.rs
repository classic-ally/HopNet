//! The suite registry (RFC-028 I2): one `u16` namespace, so a code never
//! means two things. Codes are frozen once assigned; a retired suite keeps
//! its code forever.

use serde::{Deserialize, Serialize};

use crate::{CryptoError, PublicKeyBundle};

/// Every registered suite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Suite {
    /// X25519 ECIES wraps, byte-identical to the pre-RFC-028 format.
    X25519V1,
    /// Ed25519 signatures.
    Ed25519V1,
    /// X25519 + ML-KEM-768 wraps (X-Wing).
    XWing768V1,
    /// Ed25519 + ML-DSA-65. Registered and committed to, not yet supported.
    Ed25519MlDsa65V1,
}

impl Suite {
    /// The frozen wire code.
    pub const fn code(self) -> u16 {
        match self {
            Suite::X25519V1 => 0x0000,
            Suite::Ed25519V1 => 0x0001,
            Suite::XWing768V1 => 0x0002,
            Suite::Ed25519MlDsa65V1 => 0x0003,
        }
    }

    /// Look a code up. Unknown codes fail; registered but unsupported ones
    /// decode, and fail where they are used.
    pub fn from_code(code: u16) -> Result<Self, CryptoError> {
        match code {
            0x0000 => Ok(Suite::X25519V1),
            0x0001 => Ok(Suite::Ed25519V1),
            0x0002 => Ok(Suite::XWing768V1),
            0x0003 => Ok(Suite::Ed25519MlDsa65V1),
            other => Err(CryptoError::UnknownSuite(other)),
        }
    }

    /// Whether this build can use the suite.
    pub const fn supported(self) -> bool {
        !matches!(self, Suite::Ed25519MlDsa65V1)
    }

    /// This suite as a key-encapsulation suite, if it is one.
    pub const fn kem(self) -> Option<KemSuite> {
        match self {
            Suite::X25519V1 => Some(KemSuite::X25519V1),
            Suite::XWing768V1 => Some(KemSuite::XWing768V1),
            _ => None,
        }
    }

    /// This suite as a signature suite, if it is one.
    pub const fn sig(self) -> Option<SigSuite> {
        match self {
            Suite::Ed25519V1 => Some(SigSuite::Ed25519V1),
            Suite::Ed25519MlDsa65V1 => Some(SigSuite::Ed25519MlDsa65V1),
            _ => None,
        }
    }

    /// Length of a public key under this suite.
    pub(crate) const fn public_key_len(self) -> usize {
        match self {
            Suite::X25519V1 | Suite::Ed25519V1 => 32,
            Suite::XWing768V1 => crate::xwing::PUBLIC_KEY_LEN,
            // Ed25519, then ML-DSA-65.
            Suite::Ed25519MlDsa65V1 => crate::commitment::HYBRID_SIG_KEY_LEN,
        }
    }
}

/// Key-encapsulation suites: what a [`crate::Grant`] is sealed under.
/// Ordered by strength, weakest first: a group key is never granted under a
/// weaker suite than its own (RFC-028 I9).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum KemSuite {
    /// See [`Suite::X25519V1`].
    X25519V1,
    /// See [`Suite::XWing768V1`].
    XWing768V1,
}

impl KemSuite {
    /// The weakest suite among `keys`: what a group key granted to all of
    /// them is minted under. None = no keys, or one that is not a KEM key.
    pub fn weakest<'a>(keys: impl IntoIterator<Item = &'a PublicKeyBundle>) -> Option<Self> {
        let suites = keys.into_iter().map(|key| key.suite().kem());
        // None orders before every suite, so one stray key gives None.
        suites.min().flatten()
    }
}

impl From<KemSuite> for Suite {
    fn from(s: KemSuite) -> Self {
        match s {
            KemSuite::X25519V1 => Suite::X25519V1,
            KemSuite::XWing768V1 => Suite::XWing768V1,
        }
    }
}

/// The weakest suites a release still works with (RFC-028 §Suite Floor).
/// `hopnet --suites` prints them, so that the release before can tell who an
/// upgrade would cut off.
///
/// FORMAT-FROZEN: field names and codes are read by the previous release.
/// Codes, not suites: a later release may name one this build does not know.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SuiteFloors {
    /// Nothing new is sealed under a weaker suite than this one.
    pub kem_write_floor: u16,
    /// Nothing sealed under a weaker suite than this one opens.
    pub kem_read_floor: u16,
}

impl SuiteFloors {
    /// This build's. Sealing and opening enforce them, so a release that
    /// raises one declares it.
    pub const CURRENT: Self = Self {
        kem_write_floor: Suite::X25519V1.code(),
        kem_read_floor: Suite::X25519V1.code(),
    };

    /// Whether anything new may be sealed under `suite`.
    pub fn writes(&self, suite: KemSuite) -> bool {
        reaches(suite, self.kem_write_floor)
    }

    /// Whether what is sealed under `suite` opens.
    pub fn reads(&self, suite: KemSuite) -> bool {
        reaches(suite, self.kem_read_floor)
    }
}

/// A floor this build cannot place is above everything it knows.
fn reaches(suite: KemSuite, floor: u16) -> bool {
    Suite::from_code(floor)
        .ok()
        .and_then(Suite::kem)
        .is_some_and(|floor| suite >= floor)
}

/// Signature suites: what a [`crate::Sig`] is made under.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SigSuite {
    /// See [`Suite::Ed25519V1`].
    Ed25519V1,
    /// See [`Suite::Ed25519MlDsa65V1`].
    Ed25519MlDsa65V1,
}

impl From<SigSuite> for Suite {
    fn from(s: SigSuite) -> Self {
        match s {
            SigSuite::Ed25519V1 => Suite::Ed25519V1,
            SigSuite::Ed25519MlDsa65V1 => Suite::Ed25519MlDsa65V1,
        }
    }
}

/// Read a big-endian suite code off the front of an encoding.
pub(crate) fn split_suite<'a>(
    bytes: &'a [u8],
    what: &'static str,
) -> Result<(Suite, &'a [u8]), CryptoError> {
    let (code, rest) = bytes
        .split_first_chunk::<2>()
        .ok_or(CryptoError::Malformed(what))?;
    Ok((Suite::from_code(u16::from_be_bytes(*code))?, rest))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Impact: suite codes are persisted from Phase 2 on; renumbering one
    // would make every stored value decode as a different algorithm.
    // Should: keep every assigned code where it is.
    #[test]
    fn suite_codes_are_frozen() {
        assert_eq!(Suite::X25519V1.code(), 0x0000);
        assert_eq!(Suite::Ed25519V1.code(), 0x0001);
        assert_eq!(Suite::XWing768V1.code(), 0x0002);
        assert_eq!(Suite::Ed25519MlDsa65V1.code(), 0x0003);
        for s in [
            Suite::X25519V1,
            Suite::Ed25519V1,
            Suite::XWing768V1,
            Suite::Ed25519MlDsa65V1,
        ] {
            assert_eq!(Suite::from_code(s.code()), Ok(s));
        }
    }

    // Should: refuse a code nobody registered.
    #[test]
    fn unknown_codes_are_refused() {
        assert_eq!(Suite::from_code(0x0004), Err(CryptoError::UnknownSuite(4)));
        assert_eq!(
            Suite::from_code(0xffff),
            Err(CryptoError::UnknownSuite(0xffff))
        );
    }

    // Should: support hybrid wraps, and keep hybrid signatures registered only.
    #[test]
    fn hybrid_signatures_are_not_supported_yet() {
        assert!(Suite::X25519V1.supported());
        assert!(Suite::Ed25519V1.supported());
        assert!(Suite::XWing768V1.supported());
        assert!(!Suite::Ed25519MlDsa65V1.supported());
    }

    // Should: name the weakest suite of a group, and none for an empty one or
    // one with a signing key in it.
    #[test]
    fn a_group_is_as_strong_as_its_weakest_member() {
        let classical = PublicKeyBundle::x25519_v1([1; 32]);
        let hybrid = crate::kem::KemSecret::from_seed(KemSuite::XWing768V1, &[1; 32]).public_key();
        let weakest = |keys: &[&PublicKeyBundle]| KemSuite::weakest(keys.iter().copied());
        assert_eq!(weakest(&[&hybrid, &hybrid]), Some(KemSuite::XWing768V1));
        assert_eq!(weakest(&[&hybrid, &classical]), Some(KemSuite::X25519V1));
        assert_eq!(weakest(&[]), None);
        assert_eq!(
            weakest(&[&hybrid, &PublicKeyBundle::ed25519_v1([1; 32])]),
            None
        );
    }

    // Impact: the previous release reads this to tell who an upgrade cuts off;
    // a renamed field would leave it unable to start any upgrade.
    // Should: keep the encoding, and ignore what a later release adds.
    // Should not: read one with a floor missing.
    #[test]
    fn floors_encoding_is_frozen() {
        let json = r#"{"kem_write_floor":0,"kem_read_floor":0}"#;
        assert_eq!(serde_json::to_string(&SuiteFloors::CURRENT).unwrap(), json);
        let later = r#"{"sig_floor":3,"kem_write_floor":2,"kem_read_floor":0}"#;
        let later: SuiteFloors = serde_json::from_str(later).unwrap();
        assert_eq!((later.kem_write_floor, later.kem_read_floor), (2, 0));
        assert!(serde_json::from_str::<SuiteFloors>(r#"{"kem_write_floor":2}"#).is_err());
    }

    // Should: count a floor this build has never heard of, or one that is no
    // KEM suite, as above everything.
    #[test]
    fn an_unknown_floor_retires_everything() {
        for code in [0x0001, 0x00ff] {
            let floors = SuiteFloors {
                kem_write_floor: code,
                kem_read_floor: code,
            };
            assert!(!floors.writes(KemSuite::XWing768V1) && !floors.reads(KemSuite::XWing768V1));
        }
    }
}
