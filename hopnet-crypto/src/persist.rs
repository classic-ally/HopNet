//! Persisted forms of the suite-tagged types (RFC-028 I2): each one is its
//! canonical encoding, as bytes in binary formats (bincode, SQLite blobs)
//! and as lowercase hex in human-readable ones (JSON). Decoding goes
//! through the type's own `from_bytes`, so a stored value is accepted only
//! if it would be accepted off the wire.

use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde::ser::Serializer;
use serde::{Deserialize, Serialize};

use crate::{CryptoError, Grant, KeyCommitment, KeyId, PublicKeyBundle, Sig};

/// A type with one canonical byte encoding.
trait Canonical: Sized {
    const EXPECTING: &'static str;
    fn encode(&self) -> Vec<u8>;
    fn decode(bytes: &[u8]) -> Result<Self, CryptoError>;
}

impl Canonical for Grant {
    const EXPECTING: &'static str = "a canonical grant";
    fn encode(&self) -> Vec<u8> {
        self.to_bytes()
    }
    fn decode(bytes: &[u8]) -> Result<Self, CryptoError> {
        Grant::from_bytes(bytes)
    }
}

impl Canonical for PublicKeyBundle {
    const EXPECTING: &'static str = "a canonical public key";
    fn encode(&self) -> Vec<u8> {
        self.to_bytes()
    }
    fn decode(bytes: &[u8]) -> Result<Self, CryptoError> {
        PublicKeyBundle::from_bytes(bytes)
    }
}

impl Canonical for Sig {
    const EXPECTING: &'static str = "a canonical signature";
    fn encode(&self) -> Vec<u8> {
        self.to_bytes()
    }
    fn decode(bytes: &[u8]) -> Result<Self, CryptoError> {
        Sig::from_bytes(bytes)
    }
}

impl Canonical for KeyId {
    const EXPECTING: &'static str = "a 32-byte key id";
    fn encode(&self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }
    fn decode(bytes: &[u8]) -> Result<Self, CryptoError> {
        let bytes = bytes
            .try_into()
            .map_err(|_| CryptoError::Malformed("key id"))?;
        Ok(KeyId::from_bytes(bytes))
    }
}

impl Canonical for KeyCommitment {
    const EXPECTING: &'static str = "a canonical key commitment";
    fn encode(&self) -> Vec<u8> {
        self.to_bytes()
    }
    fn decode(bytes: &[u8]) -> Result<Self, CryptoError> {
        KeyCommitment::from_bytes(bytes)
    }
}

fn serialize<T: Canonical, S: Serializer>(value: &T, serializer: S) -> Result<S::Ok, S::Error> {
    let bytes = value.encode();
    if serializer.is_human_readable() {
        serializer.serialize_str(&hex::encode(bytes))
    } else {
        serializer.serialize_bytes(&bytes)
    }
}

struct CanonicalVisitor<T>(std::marker::PhantomData<T>);

impl<T: Canonical> CanonicalVisitor<T> {
    fn finish<E: de::Error>(bytes: &[u8]) -> Result<T, E> {
        T::decode(bytes).map_err(E::custom)
    }
}

impl<'de, T: Canonical> Visitor<'de> for CanonicalVisitor<T> {
    type Value = T;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(T::EXPECTING)
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<T, E> {
        let bytes = hex::decode(v).map_err(E::custom)?;
        Self::finish(&bytes)
    }

    fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<T, E> {
        Self::finish(v)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<T, A::Error> {
        let mut bytes = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(b) = seq.next_element::<u8>()? {
            bytes.push(b);
        }
        Self::finish(&bytes)
    }
}

fn deserialize<'de, T: Canonical, D: Deserializer<'de>>(deserializer: D) -> Result<T, D::Error> {
    let visitor = CanonicalVisitor::<T>(std::marker::PhantomData);
    if deserializer.is_human_readable() {
        deserializer.deserialize_str(visitor)
    } else {
        deserializer.deserialize_bytes(visitor)
    }
}

macro_rules! persisted {
    ($($ty:ty),*) => {$(
        impl Serialize for $ty {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serialize(self, serializer)
            }
        }

        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                deserialize(deserializer)
            }
        }

        #[cfg(feature = "sql")]
        impl rusqlite::types::ToSql for $ty {
            fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
                Ok(rusqlite::types::ToSqlOutput::Owned(
                    rusqlite::types::Value::Blob(self.encode()),
                ))
            }
        }

        #[cfg(feature = "sql")]
        impl rusqlite::types::FromSql for $ty {
            fn column_result(
                value: rusqlite::types::ValueRef<'_>,
            ) -> rusqlite::types::FromSqlResult<Self> {
                <$ty as Canonical>::decode(value.as_blob()?)
                    .map_err(|e| rusqlite::types::FromSqlError::Other(Box::new(e)))
            }
        }
    )*};
}

persisted!(Grant, PublicKeyBundle, Sig, KeyId, KeyCommitment);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Custody, SigSuite, Suite, SymKey, UserCustody, WrapDomain, seal};

    fn bincode_hex<T: Serialize>(value: &T) -> String {
        hex::encode(bincode::serde::encode_to_vec(value, bincode::config::standard()).unwrap())
    }

    fn from_bincode<T: for<'de> Deserialize<'de>>(hex_str: &str) -> T {
        let bytes = hex::decode(hex_str).unwrap();
        bincode::serde::decode_from_slice(&bytes, bincode::config::standard())
            .unwrap()
            .0
    }

    fn grant() -> Grant {
        Grant::from_x25519_v1(&[0x11; 32], &[0x22; 32], &[0x33; 48]).unwrap()
    }

    // Impact: every table and envelope that stores a grant from Phase 2
    // writes these bytes; a change orphans every stored wrap.
    // Should: encode a grant in bincode as its length-prefixed canonical
    // bytes, and read the same bytes back.
    #[test]
    fn grant_bincode_golden() {
        let hex_str = bincode_hex(&grant());
        assert_eq!(
            hex_str,
            "72000073d66a7b8c63f1c69ea96bb378a8a380f20c2de5d69376fceda49651b0ba8b6f2222222222222222222222222222222222222222222222222222222222222222333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333"
        );
        assert_eq!(from_bincode::<Grant>(&hex_str), grant());
    }

    // Should: encode a public key in bincode as its length-prefixed
    // canonical bytes, and in JSON as their hex.
    #[test]
    fn public_key_bundle_goldens() {
        let key = PublicKeyBundle::x25519_v1([0x44; 32]);
        assert_eq!(
            bincode_hex(&key),
            "2200004444444444444444444444444444444444444444444444444444444444444444"
        );
        assert_eq!(
            serde_json::to_string(&key).unwrap(),
            "\"00004444444444444444444444444444444444444444444444444444444444444444\""
        );
        let back: PublicKeyBundle =
            serde_json::from_str(&serde_json::to_string(&key).unwrap()).unwrap();
        assert_eq!(back, key);
        assert_eq!(from_bincode::<PublicKeyBundle>(&bincode_hex(&key)), key);
    }

    // Should: encode a signature in bincode as its length-prefixed
    // canonical bytes, and read the same bytes back.
    #[test]
    fn sig_bincode_golden() {
        let sig = Sig::ed25519_v1([0x55; 64]);
        let hex_str = bincode_hex(&sig);
        assert_eq!(
            hex_str,
            "42000155555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555555"
        );
        assert_eq!(from_bincode::<Sig>(&hex_str), sig);
    }

    // Should: encode a key id as its 32 bytes, hex in JSON.
    #[test]
    fn key_id_goldens() {
        let id = KeyId::from_bytes([0x66; 32]);
        assert_eq!(
            bincode_hex(&id),
            "206666666666666666666666666666666666666666666666666666666666666666"
        );
        assert_eq!(
            serde_json::to_string(&id).unwrap(),
            "\"6666666666666666666666666666666666666666666666666666666666666666\""
        );
        assert_eq!(from_bincode::<KeyId>(&bincode_hex(&id)), id);
    }

    // Impact: a stored value must clear the same checks as one off the
    // wire; serde is not a side door around the suite and length rules.
    // Should not: decode a grant under a signature suite, a truncated key,
    // or a key id of the wrong length.
    #[test]
    fn persisted_forms_reject_what_from_bytes_rejects() {
        let mut wrong_suite = grant().to_bytes();
        wrong_suite[..2].copy_from_slice(&Suite::from(SigSuite::Ed25519V1).code().to_be_bytes());
        assert!(serde_json::from_value::<Grant>(hex::encode(wrong_suite).into()).is_err());
        assert!(serde_json::from_value::<PublicKeyBundle>("0001aa".into()).is_err());
        assert!(serde_json::from_value::<KeyId>(hex::encode([0; 31]).into()).is_err());
    }

    // Should: carry a sealed grant through JSON and still open it.
    #[test]
    fn sealed_grant_survives_json() {
        let user = UserCustody::generate();
        let key = SymKey::from_bytes([9; 32]);
        let sealed = seal(&WrapDomain::BLOB, &[1; 16], &key, &user.kem_key()).unwrap();
        let back: Grant = serde_json::from_str(&serde_json::to_string(&sealed).unwrap()).unwrap();
        let opened = user.open(&back, &WrapDomain::BLOB, &[1; 16]).unwrap();
        assert_eq!(opened, key);
    }

    // Impact: wrap tables key and store these columns from Phase 2; a row
    // that would not decode off the wire must not decode out of a table.
    // Should: store each type as its canonical bytes and read it back.
    // Should not: read a blob that is not a canonical encoding.
    #[cfg(feature = "sql")]
    #[test]
    fn sql_columns_hold_canonical_bytes() {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE t (id BLOB, key BLOB, grant BLOB, sig BLOB)")
            .unwrap();
        let key = PublicKeyBundle::x25519_v1([0x44; 32]);
        let sig = Sig::ed25519_v1([0x55; 64]);
        db.execute(
            "INSERT INTO t VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![key.key_id(), key, grant(), sig],
        )
        .unwrap();
        let (stored_key, stored_grant): (Vec<u8>, Vec<u8>) = db
            .query_row("SELECT key, grant FROM t", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(stored_key, key.to_bytes());
        assert_eq!(stored_grant, grant().to_bytes());
        let back: (KeyId, PublicKeyBundle, Grant, Sig) = db
            .query_row("SELECT id, key, grant, sig FROM t", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })
            .unwrap();
        assert_eq!(back, (key.key_id(), key, grant(), sig));

        db.execute("UPDATE t SET grant = x'0001aa'", []).unwrap();
        assert!(
            db.query_row("SELECT grant FROM t", [], |r| r.get::<_, Grant>(0))
                .is_err()
        );
    }
}
