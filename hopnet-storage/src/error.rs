/// Substrate-level errors for the pure modules (crypto, fragment I/O).
///
/// The host maps these onto its own error taxonomy (the main crate's
/// `FileError`) at the delegation seam — this crate never sees HTTP or
/// database error shapes.
#[derive(Debug)]
pub enum StorageError {
    /// AEAD encrypt/decrypt failure (bad key, truncated or tampered segment).
    Encryption,
    /// Content hash did not match the expected fragment hash.
    HashMismatch,
    /// Fragment file I/O failure.
    Io(std::io::Error),
    /// Failure reading the caller-supplied plaintext source.
    Read(std::io::Error),
    /// Reed-Solomon encode/decode failure.
    Rs,
    /// Host seam failure (StateReader / TxSubmitter impls): DB checkout,
    /// query, or signing problems surface as opaque strings — the substrate
    /// never sees the host's error taxonomy.
    Host(String),
    /// Transient database contention (SQLITE_BUSY / SQLITE_LOCKED). Retryable
    /// and node-local — consumers must not turn this into a verdict on the
    /// data or the operation.
    Transient(rusqlite::ErrorCode),
    /// Ingest refused: storing the blob would leave the fragments
    /// filesystem at or below the free-space floor (`admission`). Nothing was
    /// written; the caller should back off and retry later.
    InsufficientSpace { free: u64, needed: u64, floor: u64 },
    /// A blob insert carried a fragment or an access grant naming another
    /// blob. Nothing was written.
    ForeignBlob,
}

impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StorageError::Encryption => write!(f, "encryption error"),
            StorageError::HashMismatch => write!(f, "fragment hash mismatch"),
            StorageError::Io(e) => write!(f, "fragment I/O error: {}", e),
            StorageError::Read(e) => write!(f, "source read error: {}", e),
            StorageError::Rs => write!(f, "reed-solomon coding error"),
            StorageError::Host(msg) => write!(f, "host seam error: {}", msg),
            StorageError::Transient(code) => {
                write!(f, "transient database contention: {:?}", code)
            }
            StorageError::InsufficientSpace {
                free,
                needed,
                floor,
            } => write!(
                f,
                "insufficient storage: {needed} bytes needed, {free} free, floor {floor}"
            ),
            StorageError::ForeignBlob => {
                write!(f, "blob insert carries rows for another blob")
            }
        }
    }
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StorageError::Io(e) | StorageError::Read(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for StorageError {
    fn from(e: std::io::Error) -> Self {
        StorageError::Io(e)
    }
}

/// Every crypto failure (a tampered segment, a wrong reader, a malformed
/// row) is an [`StorageError::Encryption`], as it was before hopnet-crypto.
impl From<hopnet_crypto::CryptoError> for StorageError {
    fn from(_: hopnet_crypto::CryptoError) -> Self {
        StorageError::Encryption
    }
}
