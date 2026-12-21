//! Drive's path cipher: deterministic AES-256-SIV per path segment, hex
//! encoded so the result can be split on `/` (FORMAT-FROZEN: every stored
//! path and device name is under it).

use aes_siv::aead::{Aead, KeyInit};
use aes_siv::{Aes256SivAead, Key, Nonce};
use zeroize::Zeroizing;

use crate::CryptoError;

/// A user's path cipher. Encrypts and decrypts segments; never yields its
/// key.
#[derive(Clone)]
pub struct PathCipher {
    key: Zeroizing<[u8; 64]>,
    nonce: [u8; 16],
}

impl PathCipher {
    pub(crate) fn new(key: [u8; 64], nonce: [u8; 16]) -> Self {
        PathCipher {
            key: Zeroizing::new(key),
            nonce,
        }
    }

    fn cipher(&self) -> Aes256SivAead {
        Aes256SivAead::new(Key::<Aes256SivAead>::from_slice(self.key.as_slice()))
    }

    /// Encrypt one segment (no `/`) to lowercase hex.
    pub fn encrypt_segment(&self, segment: &str) -> Result<String, CryptoError> {
        let ct = self
            .cipher()
            .encrypt(Nonce::from_slice(&self.nonce), segment.as_bytes())
            .map_err(|_| CryptoError::Encrypt)?;
        Ok(hex::encode(ct))
    }

    /// Decrypt one hex segment.
    pub fn decrypt_segment(&self, hex_segment: &str) -> Result<String, CryptoError> {
        let ct = hex::decode(hex_segment).map_err(|_| CryptoError::Malformed("path segment"))?;
        let pt = self
            .cipher()
            .decrypt(Nonce::from_slice(&self.nonce), ct.as_slice())
            .map_err(|_| CryptoError::Decrypt)?;
        String::from_utf8(pt).map_err(|_| CryptoError::Malformed("path segment"))
    }
}

impl std::fmt::Debug for PathCipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PathCipher(..)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Should: decrypt what it encrypted, deterministically.
    // Should not: decrypt a tampered or non-hex segment.
    #[test]
    fn round_trip() {
        let cipher = PathCipher::new([7; 64], [9; 16]);
        let ct = cipher.encrypt_segment("Documents").unwrap();
        assert_eq!(ct, cipher.encrypt_segment("Documents").unwrap());
        assert_eq!(cipher.decrypt_segment(&ct).unwrap(), "Documents");
        let mut bad = ct.into_bytes();
        bad[0] = if bad[0] == b'0' { b'1' } else { b'0' };
        assert_eq!(
            cipher.decrypt_segment(std::str::from_utf8(&bad).unwrap()),
            Err(CryptoError::Decrypt)
        );
        assert_eq!(
            cipher.decrypt_segment("zz"),
            Err(CryptoError::Malformed("path segment"))
        );
    }
}
