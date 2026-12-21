//! The suite registry (RFC-028 I2): one `u16` namespace, so a code never
//! means two things. Codes are frozen once assigned; a retired suite keeps
//! its code forever.

use crate::CryptoError;

/// Every registered suite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Suite {
    /// X25519 ECIES wraps, byte-identical to the pre-RFC-028 format.
    X25519V1,
    /// Ed25519 signatures.
    Ed25519V1,
    /// X25519 + ML-KEM-768 (X-Wing). Registered, not yet supported.
    XWing768V1,
    /// Ed25519 + ML-DSA-65. Registered, not yet supported.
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
        matches!(self, Suite::X25519V1 | Suite::Ed25519V1)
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
            // X-Wing: ML-KEM-768 encapsulation key (1184) + X25519 (32).
            Suite::XWing768V1 => 1216,
            // Ed25519 (32) + ML-DSA-65 (1952).
            Suite::Ed25519MlDsa65V1 => 1984,
        }
    }
}

/// Key-encapsulation suites: what a [`crate::Grant`] is sealed under.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KemSuite {
    /// See [`Suite::X25519V1`].
    X25519V1,
    /// See [`Suite::XWing768V1`].
    XWing768V1,
}

impl From<KemSuite> for Suite {
    fn from(s: KemSuite) -> Self {
        match s {
            KemSuite::X25519V1 => Suite::X25519V1,
            KemSuite::XWing768V1 => Suite::XWing768V1,
        }
    }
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

    // Should: support only suite 0 in Phase 1, keeping the hybrids registered.
    #[test]
    fn only_classical_suites_are_supported() {
        assert!(Suite::X25519V1.supported());
        assert!(Suite::Ed25519V1.supported());
        assert!(!Suite::XWing768V1.supported());
        assert!(!Suite::Ed25519MlDsa65V1.supported());
    }
}
