/// Everything that can go wrong in `hopnet-crypto`. Messages never carry
/// key material.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CryptoError {
    /// A suite code this build has never heard of.
    #[error("unknown suite {0:#06x}")]
    UnknownSuite(u16),
    /// A registered suite this build cannot use yet (RFC-028 §Suite Floor).
    #[error("suite {0:#06x} is not supported by this build")]
    UnsupportedSuite(u16),
    /// A suite of the wrong kind: a signature suite where a KEM was
    /// expected, or the reverse.
    #[error("suite {0:#06x} is the wrong kind for this value")]
    WrongSuiteKind(u16),
    /// An encoding whose length or layout does not match its suite.
    #[error("malformed {0}")]
    Malformed(&'static str),
    /// A grant addressed to a key this custody does not hold.
    #[error("grant is not addressed to this custody")]
    WrongRecipient,
    /// Authenticated decryption failed: wrong key, wrong binding, or a
    /// tampered ciphertext.
    #[error("decryption failed")]
    Decrypt,
    /// Encryption failed (only on absurd input sizes).
    #[error("encryption failed")]
    Encrypt,
    /// A signature that does not verify.
    #[error("signature does not verify")]
    BadSignature,
    /// Passphrase key derivation failed.
    #[error("key derivation failed")]
    KeyDerivation,
    /// An operation this custody cannot perform (a mesh key has no path
    /// cipher, for example).
    #[error("{0} is not available from this custody")]
    NotAvailable(&'static str),
}
