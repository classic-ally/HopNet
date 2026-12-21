/// Database-layer error taxonomy — owned by the projection seam crate
/// (RFC-015) so projection handlers and DB code share it across crates.
pub use hopnet_projection::DatabaseError;

use crate::db::{Blake3Hash, PrivKey, User};
use std::ops::Deref;
pub struct MyNode {
    pub node_id: i32,
    pub privkey: PrivKey,
}
use chrono::{DateTime, Utc};
use either::Either;
pub use hopnet_common::CustomUUID;

use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use serde::{Deserialize, Serialize};

/// Drive-owned (RFC-015): CustomDateTime lives in hopnet-drive's model;
/// re-exported at the old path so call sites don't churn.
pub use hopnet_drive::model::CustomDateTime;

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub enum ChunkType {
    Original,
    Recovery,
}

impl ToSql for ChunkType {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        let v: i32 = match self {
            ChunkType::Original => 0,
            ChunkType::Recovery => 1,
        };
        Ok(ToSqlOutput::from(v))
    }
}

impl FromSql for ChunkType {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value {
            ValueRef::Integer(i) => match i as i32 {
                0 => Ok(ChunkType::Original),
                1 => Ok(ChunkType::Recovery),
                _ => Err(FromSqlError::InvalidType),
            },
            _ => Err(FromSqlError::InvalidType),
        }
    }
}

/// Drive-owned (RFC-015): the inode model lives in hopnet-drive; owner is
/// a wire-compatible single-variant enum (see hopnet_drive::model).
pub use hopnet_drive::{Inode, InodeOwner};

/// A user's X25519 public key (`users.x25519_pubkey`): the 32 bytes, with
/// the same bincode and JSON encodings as the x25519-dalek newtype it
/// replaced (pinned by the tests below).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct XPubKey([u8; 32]);

impl XPubKey {
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// The key as a suite-tagged recipient for `hopnet_crypto::seal`.
    pub fn kem_key(&self) -> hopnet_crypto::PublicKeyBundle {
        hopnet_crypto::PublicKeyBundle::x25519_v1(self.0)
    }
}

impl From<[u8; 32]> for XPubKey {
    fn from(bytes: [u8; 32]) -> Self {
        XPubKey(bytes)
    }
}

impl TryFrom<&hopnet_crypto::PublicKeyBundle> for XPubKey {
    type Error = hopnet_crypto::CryptoError;

    fn try_from(bundle: &hopnet_crypto::PublicKeyBundle) -> Result<Self, Self::Error> {
        if bundle.suite() != hopnet_crypto::Suite::X25519V1 {
            return Err(hopnet_crypto::CryptoError::WrongSuiteKind(
                bundle.suite().code(),
            ));
        }
        bundle
            .as_legacy_bytes()
            .map(|bytes| XPubKey(*bytes))
            .ok_or(hopnet_crypto::CryptoError::Malformed("x25519 public key"))
    }
}

impl ToSql for XPubKey {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(self.as_bytes().to_vec()))
    }
}

impl FromSql for XPubKey {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value {
            ValueRef::Blob(blob) => {
                if blob.len() != 32 {
                    return Err(FromSqlError::InvalidType);
                }
                let mut bytes = [0u8; 32];
                bytes.copy_from_slice(blob);
                Ok(XPubKey::from(bytes))
            }
            _ => Err(FromSqlError::InvalidType),
        }
    }
}

/// Access rows are substrate-owned (RFC-014): pubkey-keyed wraps of the
/// per-blob key. The projection maps users to pubkeys at wrap time; nothing
/// in the substrate knows user ids.
pub use hopnet_storage::BlobAccess;

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> XPubKey {
        XPubKey::from(std::array::from_fn::<u8, 32, _>(|i| i as u8))
    }

    // Impact: XPubKey travels inside the genesis and insert-user consensus
    // payloads and the user JSON; RFC-028 Phase 1b swaps its inner type,
    // which must not move a byte.
    // Should: encode under the transaction bincode config as the 32 key
    // bytes, with no length prefix.
    // Should: decode those bytes back to the same key.
    #[test]
    fn bincode_encoding_is_the_bare_key_bytes() {
        let config = bincode::config::standard();
        let bytes = bincode::serde::encode_to_vec(key(), config).unwrap();
        assert_eq!(bytes, key().as_bytes());
        let (back, _): (XPubKey, usize) =
            bincode::serde::decode_from_slice(&bytes, config).unwrap();
        assert_eq!(back, key());
    }

    // Should: encode as JSON as an array of the 32 key bytes.
    #[test]
    fn json_encoding_is_an_array_of_the_key_bytes() {
        let expected = format!(
            "[{}]",
            (0..32).map(|i| i.to_string()).collect::<Vec<_>>().join(",")
        );
        assert_eq!(serde_json::to_string(&key()).unwrap(), expected);
        assert_eq!(serde_json::from_str::<XPubKey>(&expected).unwrap(), key());
    }
}
