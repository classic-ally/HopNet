//! Transactions and what their signatures cover (RFC-028 §Transaction
//! Format v2).
//!
//! Two formats decode. Format 2 is what everything signs now: its
//! signatures bind the chain, the nonce and the signing key, so a
//! transaction cannot be replayed under a fresh nonce, in a later epoch or
//! in another mesh. Format 1 is what epochs before compat generation 2
//! hold; it is read so that their blocks still hash and verify, and never
//! signed again. A transaction remembers which one it came from and
//! encodes back to the same bytes.
//!
//! The formats tell themselves apart by their first byte: format 1 opens
//! with the length of its function name, which is never empty; format 2
//! opens with an empty string.

use std::ops::Deref;

use bincode::config;
use bincode::serde::encode_to_vec;
use ed25519_dalek::Signature;
use hopnet_common::CustomUUID;
use hopnet_crypto::{Custody, KeyId, PublicKeyBundle, Sig};
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use serde::de::{self, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::types::{Blake3Hash, PrivKey};

const TX_FORMAT_V2: u16 = 2;

const AUTHORITY_DOMAIN: &[u8] = b"hopnet/tx/authority/v2\0";
const SUBMITTER_DOMAIN: &[u8] = b"hopnet/tx/submitter/v2\0";

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct RpcCall {
    pub function: String,
    pub payload: Vec<u8>,
}

impl RpcCall {
    /// What a format-1 signature covers.
    fn encode(&self) -> Result<Vec<u8>, TransactionError> {
        encode_to_vec(self, config::standard()).map_err(|_| TransactionError::EncodingError)
    }

    /// The signature a format-1 transaction carries. Nothing accepts it in
    /// a new block; it builds the history of earlier epochs.
    pub fn sign_v1(&self, private_key: &PrivKey) -> Result<Signature, TransactionError> {
        use ed25519_dalek::Signer;
        private_key
            .try_sign(&self.encode()?)
            .map_err(|_| TransactionError::SigningError)
    }
}

/// A format-1 signer: the signature covers the call alone.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct SignedIdentity {
    pub id: i32,
    #[serde(with = "signature_tuple")]
    pub signature: Signature,
}

/// The serde encoding of an Ed25519 signature inside format-1
/// transactions: a 64-element tuple of bytes, as `ed25519` serialized it
/// before 3.0.
///
/// `ed25519` 3.0 switched `Signature`'s serde to `serdect` (a length-
/// prefixed byte string in bincode, a hex string in JSON). Transactions
/// live inside decided blocks, sealed snapshots and lineage records, so
/// their bytes are frozen: this pins the old encoding regardless of the
/// library's.
pub mod signature_tuple {
    use ed25519_dalek::Signature;
    use serde::de::{self, SeqAccess, Visitor};
    use serde::ser::SerializeTuple;
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(sig: &Signature, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_tuple(Signature::BYTE_SIZE)?;
        for byte in sig.to_bytes() {
            seq.serialize_element(&byte)?;
        }
        seq.end()
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Signature, D::Error> {
        struct TupleVisitor;

        impl<'de> Visitor<'de> for TupleVisitor {
            type Value = Signature;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a 64-byte Ed25519 signature tuple")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Signature, A::Error> {
                let mut bytes = [0u8; Signature::BYTE_SIZE];
                for (i, byte) in bytes.iter_mut().enumerate() {
                    *byte = seq
                        .next_element()?
                        .ok_or_else(|| de::Error::invalid_length(i, &self))?;
                }
                Ok(Signature::from_bytes(&bytes))
            }
        }

        deserializer.deserialize_tuple(Signature::BYTE_SIZE, TupleVisitor)
    }
}

/// On whose authority a transaction acts, when not the relaying node's own.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Authority {
    User(i32),
}

/// The authority's signature over [`authority_bytes`].
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct AuthorityAuth {
    pub authority: Authority,
    #[serde(with = "key_id_bytes")]
    pub key_id: KeyId,
    #[serde(with = "sig_bytes")]
    pub signature: Sig,
}

/// The relaying node's signature: over [`submitter_bytes`] when there is an
/// authority, over [`authority_bytes`] naming none when there is not.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct SubmitterAuth {
    pub node_id: i32,
    #[serde(with = "key_id_bytes")]
    pub key_id: KeyId,
    #[serde(with = "sig_bytes")]
    pub signature: Sig,
}

mod key_id_bytes {
    use hopnet_crypto::KeyId;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(id: &KeyId, s: S) -> Result<S::Ok, S::Error> {
        id.as_bytes().serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<KeyId, D::Error> {
        <[u8; 32]>::deserialize(d).map(KeyId::from_bytes)
    }
}

mod sig_bytes {
    use hopnet_crypto::Sig;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(sig: &Sig, s: S) -> Result<S::Ok, S::Error> {
        sig.to_bytes().serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Sig, D::Error> {
        Sig::from_bytes(&Vec::<u8>::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

/// Who signed a transaction, in the format it was signed under.
#[derive(Debug, Clone)]
pub enum TxAuth {
    V1 {
        submitter: SignedIdentity,
        user: Option<SignedIdentity>,
    },
    V2 {
        submitter: SubmitterAuth,
        authority: Option<AuthorityAuth>,
    },
}

#[derive(Debug, Clone)]
pub struct Transaction {
    pub rpc: RpcCall,
    /// UUIDv7 nonce for dedup (prevents stale resubmission).
    pub nonce: CustomUUID,
    pub auth: TxAuth,
}

/// What the authority signs. `authority` is absent for a transaction the
/// node makes on its own behalf; the node then signs these bytes itself.
fn authority_bytes(
    chain_id: &Blake3Hash,
    nonce: &CustomUUID,
    authority: Option<Authority>,
    key_id: &KeyId,
    rpc: &RpcCall,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(128 + rpc.function.len() + rpc.payload.len());
    out.extend_from_slice(AUTHORITY_DOMAIN);
    out.extend_from_slice(chain_id.as_bytes());
    out.extend_from_slice(nonce.as_bytes());
    match authority {
        None => out.push(0),
        Some(Authority::User(user_id)) => {
            out.push(1);
            out.extend_from_slice(&user_id.to_be_bytes());
        }
    }
    out.extend_from_slice(key_id.as_bytes());
    // Length-prefixed, so that no byte can move between the name and the
    // payload.
    out.extend_from_slice(&(rpc.function.len() as u32).to_be_bytes());
    out.extend_from_slice(rpc.function.as_bytes());
    out.extend_from_slice(&rpc.payload);
    out
}

/// What the relaying node signs for a transaction with an authority: that
/// it relayed exactly this authority's signature over exactly these bytes.
fn submitter_bytes(
    chain_id: &Blake3Hash,
    node_id: i32,
    key_id: &KeyId,
    authority_bytes: &[u8],
    authority_sig: &Sig,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(SUBMITTER_DOMAIN);
    out.extend_from_slice(chain_id.as_bytes());
    out.extend_from_slice(&node_id.to_be_bytes());
    out.extend_from_slice(key_id.as_bytes());
    out.extend_from_slice(blake3::hash(authority_bytes).as_bytes());
    out.extend_from_slice(&authority_sig.to_bytes());
    out
}

fn sign_as_node(key: &PrivKey, msg: &[u8]) -> Result<Sig, TransactionError> {
    use ed25519_dalek::Signer;
    key.try_sign(msg)
        .map(|sig| Sig::ed25519_v1(sig.to_bytes()))
        .map_err(|_| TransactionError::SigningError)
}

impl Transaction {
    /// Sign a node's own transaction.
    pub fn new(
        chain_id: &Blake3Hash,
        function: String,
        payload: Vec<u8>,
        submitter_id: i32,
        submitter_key: &PrivKey,
    ) -> Result<Self, TransactionError> {
        Self::sign(
            chain_id,
            RpcCall { function, payload },
            CustomUUID::new(None),
            submitter_id,
            submitter_key,
            None,
        )
    }

    /// Sign a user's transaction, relayed by a node.
    pub fn new_with_user(
        chain_id: &Blake3Hash,
        function: String,
        payload: Vec<u8>,
        submitter_id: i32,
        submitter_key: &PrivKey,
        user_id: i32,
        user_custody: &dyn Custody,
    ) -> Result<Self, TransactionError> {
        Self::sign(
            chain_id,
            RpcCall { function, payload },
            CustomUUID::new(None),
            submitter_id,
            submitter_key,
            Some((Authority::User(user_id), user_custody)),
        )
    }

    /// Sign under a nonce of the caller's choosing.
    pub fn sign(
        chain_id: &Blake3Hash,
        rpc: RpcCall,
        nonce: CustomUUID,
        submitter_id: i32,
        submitter_key: &PrivKey,
        authority: Option<(Authority, &dyn Custody)>,
    ) -> Result<Self, TransactionError> {
        let node_key = submitter_key.public().bundle().key_id();
        let (submitted, authority) = match authority {
            None => (
                authority_bytes(chain_id, &nonce, None, &node_key, &rpc),
                None,
            ),
            Some((authority, custody)) => {
                let key_id = custody
                    .sig_key()
                    .map_err(|_| TransactionError::SigningError)?
                    .key_id();
                let signed = authority_bytes(chain_id, &nonce, Some(authority), &key_id, &rpc);
                let signature = custody
                    .sign(&signed)
                    .map_err(|_| TransactionError::SigningError)?;
                (
                    submitter_bytes(chain_id, submitter_id, &node_key, &signed, &signature),
                    Some(AuthorityAuth {
                        authority,
                        key_id,
                        signature,
                    }),
                )
            }
        };
        Ok(Transaction {
            rpc,
            nonce,
            auth: TxAuth::V2 {
                submitter: SubmitterAuth {
                    node_id: submitter_id,
                    key_id: node_key,
                    signature: sign_as_node(submitter_key, &submitted)?,
                },
                authority,
            },
        })
    }

    /// Node that submitted this transaction.
    pub fn submitter_node(&self) -> i32 {
        match &self.auth {
            TxAuth::V1 { submitter, .. } => submitter.id,
            TxAuth::V2 { submitter, .. } => submitter.node_id,
        }
    }

    /// User who initiated this (if a user operation).
    pub fn user_id(&self) -> Option<i32> {
        match &self.auth {
            TxAuth::V1 { user, .. } => user.as_ref().map(|u| u.id),
            TxAuth::V2 { authority, .. } => authority.as_ref().map(|a| match a.authority {
                Authority::User(user_id) => user_id,
            }),
        }
    }

    /// The key a user operation was signed with. None for a node's own, and on
    /// format 1, which does not name it.
    pub fn user_key(&self) -> Option<KeyId> {
        match &self.auth {
            TxAuth::V1 { .. } => None,
            TxAuth::V2 { authority, .. } => authority.as_ref().map(|a| a.key_id),
        }
    }

    /// Whether the signatures bind the chain and the nonce. Format 1 does
    /// not: a new block or a forward carrying it is refused.
    pub fn is_chain_bound(&self) -> bool {
        matches!(self.auth, TxAuth::V2 { .. })
    }

    /// Check the submitting node's signature against its registered key.
    pub fn verify_signature(
        &self,
        chain_id: &Blake3Hash,
        node_key: &PublicKeyBundle,
    ) -> Result<(), TransactionError> {
        match &self.auth {
            TxAuth::V1 { submitter, .. } => self.verify_v1(node_key, submitter),
            TxAuth::V2 {
                submitter,
                authority,
            } => {
                let signed = match authority {
                    None => {
                        authority_bytes(chain_id, &self.nonce, None, &submitter.key_id, &self.rpc)
                    }
                    Some(auth) => submitter_bytes(
                        chain_id,
                        submitter.node_id,
                        &submitter.key_id,
                        &self.signed_by_authority(chain_id, auth),
                        &auth.signature,
                    ),
                };
                verify_v2(node_key, &submitter.key_id, &signed, &submitter.signature)
            }
        }
    }

    /// Check the user's signature against their registered key.
    pub fn verify_user_signature(
        &self,
        chain_id: &Blake3Hash,
        user_key: &PublicKeyBundle,
    ) -> Result<(), TransactionError> {
        match &self.auth {
            TxAuth::V1 {
                user: Some(user), ..
            } => self.verify_v1(user_key, user),
            TxAuth::V2 {
                authority: Some(auth),
                ..
            } => verify_v2(
                user_key,
                &auth.key_id,
                &self.signed_by_authority(chain_id, auth),
                &auth.signature,
            ),
            _ => Err(TransactionError::InvalidSignature),
        }
    }

    fn signed_by_authority(&self, chain_id: &Blake3Hash, auth: &AuthorityAuth) -> Vec<u8> {
        authority_bytes(
            chain_id,
            &self.nonce,
            Some(auth.authority),
            &auth.key_id,
            &self.rpc,
        )
    }

    fn verify_v1(
        &self,
        key: &PublicKeyBundle,
        signer: &SignedIdentity,
    ) -> Result<(), TransactionError> {
        let sig = Sig::ed25519_v1(signer.signature.to_bytes());
        hopnet_crypto::verify(key, &self.rpc.encode()?, &sig)
            .map_err(|_| TransactionError::InvalidSignature)
    }
}

fn verify_v2(
    registered: &PublicKeyBundle,
    claimed: &KeyId,
    signed: &[u8],
    sig: &Sig,
) -> Result<(), TransactionError> {
    if registered.key_id() != *claimed {
        return Err(TransactionError::InvalidSignature);
    }
    hopnet_crypto::verify(registered, signed, sig).map_err(|_| TransactionError::InvalidSignature)
}

#[derive(Serialize)]
struct WireV1<'a> {
    rpc: &'a RpcCall,
    submitter: &'a SignedIdentity,
    user: &'a Option<SignedIdentity>,
    nonce: &'a CustomUUID,
}

#[derive(Serialize)]
struct WireV2<'a> {
    marker: &'a str,
    format: u16,
    rpc: &'a RpcCall,
    nonce: &'a CustomUUID,
    submitter: &'a SubmitterAuth,
    authority: &'a Option<AuthorityAuth>,
}

impl Serialize for Transaction {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.auth {
            TxAuth::V1 { submitter, user } => WireV1 {
                rpc: &self.rpc,
                submitter,
                user,
                nonce: &self.nonce,
            }
            .serialize(serializer),
            TxAuth::V2 {
                submitter,
                authority,
            } => WireV2 {
                marker: "",
                format: TX_FORMAT_V2,
                rpc: &self.rpc,
                nonce: &self.nonce,
                submitter,
                authority,
            }
            .serialize(serializer),
        }
    }
}

/// Reads bincode only: field by field, choosing the format on the first.
impl<'de> Deserialize<'de> for Transaction {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct TxVisitor;

        impl<'de> Visitor<'de> for TxVisitor {
            type Value = Transaction;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a transaction of format 1 or 2")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Transaction, A::Error> {
                let mut read = 0;
                let first: String = field(&mut seq, &mut read)?;
                if !first.is_empty() {
                    let rpc = RpcCall {
                        function: first,
                        payload: field(&mut seq, &mut read)?,
                    };
                    let submitter = field(&mut seq, &mut read)?;
                    let user = field(&mut seq, &mut read)?;
                    return Ok(Transaction {
                        rpc,
                        nonce: field(&mut seq, &mut read)?,
                        auth: TxAuth::V1 { submitter, user },
                    });
                }
                let format: u16 = field(&mut seq, &mut read)?;
                if format != TX_FORMAT_V2 {
                    return Err(de::Error::custom(format_args!(
                        "transaction format {format} is newer than this release reads"
                    )));
                }
                let rpc: RpcCall = field(&mut seq, &mut read)?;
                if rpc.function.is_empty() {
                    return Err(de::Error::custom("transaction names no function"));
                }
                Ok(Transaction {
                    rpc,
                    nonce: field(&mut seq, &mut read)?,
                    auth: TxAuth::V2 {
                        submitter: field(&mut seq, &mut read)?,
                        authority: field(&mut seq, &mut read)?,
                    },
                })
            }
        }

        fn field<'de, T: Deserialize<'de>, A: SeqAccess<'de>>(
            seq: &mut A,
            read: &mut usize,
        ) -> Result<T, A::Error> {
            let value = seq
                .next_element()?
                .ok_or_else(|| de::Error::invalid_length(*read, &"a whole transaction"))?;
            *read += 1;
            Ok(value)
        }

        // Format 2's six fields are the longest.
        deserializer.deserialize_tuple(6, TxVisitor)
    }
}

#[derive(Debug)]
pub enum TransactionError {
    SigningError,
    EncodingError,
    InvalidSignature,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Transactions(pub Vec<Transaction>);

impl Deref for Transactions {
    type Target = Vec<Transaction>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl ToSql for Transactions {
    fn to_sql(&self) -> Result<ToSqlOutput<'_>, rusqlite::Error> {
        match bincode::serde::encode_to_vec(self, bincode::config::standard()) {
            Ok(data) => Ok(ToSqlOutput::Owned(rusqlite::types::Value::Blob(data))),
            Err(e) => Err(rusqlite::Error::ToSqlConversionFailure(Box::new(e))),
        }
    }
}

impl FromSql for Transactions {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value {
            ValueRef::Blob(b) => {
                match bincode::serde::decode_from_slice(b, bincode::config::standard()) {
                    Ok((data, _)) => Ok(Transactions(data)),
                    Err(_) => Err(FromSqlError::InvalidType),
                }
            }
            _ => Err(FromSqlError::InvalidType),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hopnet_crypto::UserCustody;

    const CHAIN: [u8; 32] = [0xC4; 32];

    fn chain() -> Blake3Hash {
        Blake3Hash::from_bytes(CHAIN)
    }

    fn node_key() -> PrivKey {
        PrivKey(ed25519_dalek::SigningKey::from_bytes(&[0x11; 32]))
    }

    fn user() -> UserCustody {
        UserCustody::from_keychain(&[0x22; 32])
    }

    fn rpc() -> RpcCall {
        RpcCall {
            function: "insert_files".into(),
            payload: vec![1, 2, 3],
        }
    }

    fn nonce() -> CustomUUID {
        CustomUUID::from_fixed_bytes([0x33; 16])
    }

    fn node_tx() -> Transaction {
        Transaction::sign(&chain(), rpc(), nonce(), 4, &node_key(), None).unwrap()
    }

    fn user_tx() -> Transaction {
        let custody = user();
        Transaction::sign(
            &chain(),
            rpc(),
            nonce(),
            4,
            &node_key(),
            Some((Authority::User(9), &custody)),
        )
        .unwrap()
    }

    fn v1_tx() -> Transaction {
        let user_key = PrivKey(ed25519_dalek::SigningKey::from_bytes(&[0x22; 32]));
        let identity = |id, key: &PrivKey| SignedIdentity {
            id,
            signature: rpc().sign_v1(key).unwrap(),
        };
        Transaction {
            rpc: rpc(),
            nonce: nonce(),
            auth: TxAuth::V1 {
                submitter: identity(4, &node_key()),
                user: Some(identity(9, &user_key)),
            },
        }
    }

    fn encode(tx: &Transaction) -> Vec<u8> {
        encode_to_vec(tx, config::standard()).unwrap()
    }

    fn node_ok(tx: &Transaction) -> bool {
        tx.verify_signature(&chain(), &node_key().public().bundle())
            .is_ok()
    }

    fn user_ok(tx: &Transaction) -> bool {
        tx.verify_user_signature(&chain(), &user().sig_key())
            .is_ok()
    }

    // Impact: transactions are frozen inside decided blocks, sealed
    // snapshots and lineage records; a library upgrade that re-encodes the
    // signature makes every existing block undecodable (ed25519 3.0 did).
    // Should: encode a format-1 signature as 64 bare bytes in bincode,
    // with no length prefix, and decode those bytes back.
    #[test]
    fn signed_identity_signature_keeps_the_tuple_encoding() {
        let bytes: [u8; 64] = std::array::from_fn(|i| i as u8);
        let identity = SignedIdentity {
            id: 7,
            signature: Signature::from_bytes(&bytes),
        };
        let encoded = encode_to_vec(&identity, config::standard()).unwrap();
        // bincode standard: id 7 as a zigzag varint (one byte), then the
        // 64 signature bytes with no length prefix.
        let mut expected = vec![14u8];
        expected.extend_from_slice(&bytes);
        assert_eq!(encoded, expected);

        let (decoded, _): (SignedIdentity, usize) =
            bincode::serde::decode_from_slice(&encoded, config::standard()).unwrap();
        assert_eq!(decoded.signature.to_bytes(), bytes);
    }

    // Impact: blocks hash over these bytes, and every node of the mesh and
    // every later release must agree on them.
    // Should: encode both formats, with and without a user, to the frozen
    // bytes, and read each back as the format it was.
    // Should: read a transaction followed by others in one list.
    #[test]
    fn both_formats_round_trip() {
        for (tx, chain_bound, golden) in [
            (
                v1_tx(),
                false,
                "7daa06bb789234bb11cc3b0bfb306b8fa5abfcd5cce8bfffa58a50b32b36675c",
            ),
            (
                node_tx(),
                true,
                "3f3f83ac77639067bd384e9d14a546292db6f41f1e512f73ea89f4ce29aedc94",
            ),
            (
                user_tx(),
                true,
                "8604782af07c4d0b0017d628aa5a8be26e7c6a9d2b6885b4f9d86f4e19be2697",
            ),
        ] {
            let bytes = encode(&tx);
            assert_eq!(blake3::hash(&bytes).to_hex().as_str(), golden);
            let (back, read): (Transaction, usize) =
                bincode::serde::decode_from_slice(&bytes, config::standard()).unwrap();
            assert_eq!(read, bytes.len());
            assert_eq!(encode(&back), bytes);
            assert_eq!(back.is_chain_bound(), chain_bound);
            assert_eq!(back.submitter_node(), 4);
            assert!(node_ok(&back));
        }

        let list = Transactions(vec![v1_tx(), user_tx(), node_tx(), v1_tx()]);
        let bytes = encode_to_vec(&list, config::standard()).unwrap();
        let (back, read): (Transactions, usize) =
            bincode::serde::decode_from_slice(&bytes, config::standard()).unwrap();
        assert_eq!((back.len(), read), (4, bytes.len()));
        assert_eq!(encode_to_vec(&back, config::standard()).unwrap(), bytes);
    }

    // Should not: read a format this release does not know, or a format-2
    // transaction without a function name.
    #[test]
    fn unknown_formats_are_refused() {
        let decode = |bytes: &[u8]| {
            bincode::serde::decode_from_slice::<Transaction, _>(bytes, config::standard())
        };
        let mut newer = encode(&node_tx());
        assert_eq!(newer[..2], [0, 2]);
        newer[1] = 3;
        assert!(decode(&newer).is_err());

        let mut nameless = node_tx();
        nameless.rpc.function.clear();
        assert!(decode(&encode(&nameless)).is_err());
    }

    // Impact: other clients will sign these bytes themselves (RFC-027).
    // Should: lay the signed bytes out exactly as the RFC states.
    #[test]
    fn signed_bytes_layout() {
        let key_id = user().sig_key().key_id();
        let signed = authority_bytes(
            &chain(),
            &nonce(),
            Some(Authority::User(9)),
            &key_id,
            &rpc(),
        );
        let mut expected = b"hopnet/tx/authority/v2\0".to_vec();
        expected.extend_from_slice(&CHAIN);
        expected.extend_from_slice(&[0x33; 16]);
        expected.extend_from_slice(&[1, 0, 0, 0, 9]);
        expected.extend_from_slice(key_id.as_bytes());
        expected.extend_from_slice(&[0, 0, 0, 12]);
        expected.extend_from_slice(b"insert_files\x01\x02\x03");
        assert_eq!(signed, expected);

        let node_id = node_key().public().bundle().key_id();
        let sig = Sig::ed25519_v1([5; 64]);
        let mut expected = b"hopnet/tx/submitter/v2\0".to_vec();
        expected.extend_from_slice(&CHAIN);
        expected.extend_from_slice(&[0, 0, 0, 4]);
        expected.extend_from_slice(node_id.as_bytes());
        expected.extend_from_slice(blake3::hash(&signed).as_bytes());
        expected.extend_from_slice(&[0, 1]);
        expected.extend_from_slice(&[5; 64]);
        assert_eq!(
            submitter_bytes(&chain(), 4, &node_id, &signed, &sig),
            expected
        );
    }

    // Should: verify both signatures of a user's transaction and the one of
    // a node's.
    // Should not: verify a user on a transaction that names none.
    #[test]
    fn genuine_signatures_verify() {
        assert!(node_ok(&user_tx()) && user_ok(&user_tx()));
        assert!(node_ok(&node_tx()) && !user_ok(&node_tx()));
        assert!(node_ok(&v1_tx()) && user_ok(&v1_tx()));
    }

    // Should not: verify under another chain, nonce, function, payload, or a
    // byte moved from the payload into the function name.
    #[test]
    fn signatures_bind_everything_they_cover() {
        let other = Blake3Hash::from_bytes([0xC5; 32]);
        let user_key = user().sig_key();
        let key = node_key().public().bundle();
        for tx in [node_tx(), user_tx()] {
            assert!(tx.verify_signature(&other, &key).is_err());
            assert!(tx.verify_user_signature(&other, &user_key).is_err());

            let tampers: [fn(&mut Transaction); 4] = [
                |t| t.nonce = CustomUUID::from_fixed_bytes([0x34; 16]),
                |t| t.rpc.function.push('x'),
                |t| t.rpc.payload[0] ^= 1,
                |t| {
                    let moved = t.rpc.payload.remove(0);
                    t.rpc.function.push(char::from(moved));
                },
            ];
            for tamper in tampers {
                let mut bad = tx.clone();
                tamper(&mut bad);
                assert!(!node_ok(&bad) && !user_ok(&bad));
            }
        }
    }

    // Impact: the relaying node vouches for one authority's signature; if
    // it could be swapped or dropped, a relay could change who acts.
    // Should not: verify the node's signature after the user, the user's
    // signature or the node's own id is changed, or the user is removed.
    #[test]
    fn the_submitter_vouches_for_the_authority() {
        let edit = |change: fn(&mut SubmitterAuth, &mut Option<AuthorityAuth>)| {
            let mut tx = user_tx();
            let TxAuth::V2 {
                submitter,
                authority,
            } = &mut tx.auth
            else {
                unreachable!("signed as format 2")
            };
            change(submitter, authority);
            tx
        };
        let other_user = edit(|_, a| a.as_mut().unwrap().authority = Authority::User(10));
        assert!(!node_ok(&other_user) && !user_ok(&other_user));
        let other_sig = edit(|_, a| a.as_mut().unwrap().signature = Sig::ed25519_v1([1; 64]));
        assert!(!node_ok(&other_sig) && !user_ok(&other_sig));
        assert!(!node_ok(&edit(|_, a| *a = None)));
        assert!(!node_ok(&edit(|s, _| s.node_id = 5)));
    }

    // Should not: verify when the claimed key is not the registered one,
    // even though the signature is that key's own; nor a wrong signature
    // that claims the registered key.
    #[test]
    fn the_key_must_be_the_registered_one() {
        let stranger = PrivKey(ed25519_dalek::SigningKey::from_bytes(&[0x44; 32]));
        let mut tx = Transaction::sign(&chain(), rpc(), nonce(), 4, &stranger, None).unwrap();
        assert!(tx
            .verify_signature(&chain(), &stranger.public().bundle())
            .is_ok());
        assert!(!node_ok(&tx));
        if let TxAuth::V2 { submitter, .. } = &mut tx.auth {
            submitter.key_id = node_key().public().bundle().key_id();
        }
        assert!(!node_ok(&tx));
    }
}
