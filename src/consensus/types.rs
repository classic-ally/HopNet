//! Application transaction types (the consensus crate owns the protocol
//! types now). The bespoke engine's Ballot/QC/TC/vote machinery was deleted
//! at Stage 5b; `hopnet_consensus::types` is the canonical block shape —
//! these Transaction types bridge to it via bincode until the main crate
//! re-points entirely.

use super::*;
use bincode::config;
use bincode::serde::encode_to_vec;
use blake3::Hasher;
use ed25519_dalek::Signature;
use hopnet_common::CustomUUID;
use rusqlite::{ToSql, types::FromSql, types::FromSqlResult, types::ToSqlOutput, types::ValueRef};
use serde::{Deserialize, Serialize};
use std::ops::Deref;

#[derive(Debug)]
pub enum BlockError {
    EncodingError,
    DatabaseError,
    ValidationError,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct RpcCall {
    pub function: String,
    pub payload: Vec<u8>,
}

impl RpcCall {
    pub fn encode(&self) -> Result<Vec<u8>, TransactionError> {
        encode_to_vec(self, config::standard()).map_err(|_| TransactionError::EncodingError)
    }

    pub fn sign(&self, private_key: &PrivKey) -> Result<Signature, TransactionError> {
        let data = &self.encode()?;
        let signature = private_key
            .try_sign(data)
            .map_err(|_| TransactionError::SigningError)?;
        Ok(signature)
    }

    /// Sign as a user, through their custody: the same 64-byte Ed25519
    /// signature the untagged transaction format carries.
    pub fn sign_as_user(
        &self,
        custody: &dyn hopnet_crypto::Custody,
    ) -> Result<Signature, TransactionError> {
        let sig = custody
            .sign(&self.encode()?)
            .map_err(|_| TransactionError::SigningError)?;
        let bytes = sig
            .as_legacy_bytes()
            .ok_or(TransactionError::SigningError)?;
        Ok(Signature::from_bytes(&bytes))
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct SignedIdentity {
    pub id: i32,
    #[serde(with = "hopnet_consensus::types::signature_tuple")]
    pub signature: Signature,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Transaction {
    pub rpc: RpcCall,
    pub submitter: SignedIdentity, // Node that submitted this transaction
    pub user: Option<SignedIdentity>, // User who initiated this (if user operation)
    pub nonce: CustomUUID,         // UUIDv7 nonce for dedup (prevents stale resubmission)
}

impl Transaction {
    // Create a node-only transaction (automated operations)
    pub fn new(
        function: String,
        payload: Vec<u8>,
        submitter_id: i32,
        submitter_key: &PrivKey,
    ) -> Result<Self, TransactionError> {
        let rpc = RpcCall { function, payload };
        let signature = rpc.sign(submitter_key)?;

        Ok(Transaction {
            rpc,
            submitter: SignedIdentity {
                id: submitter_id,
                signature,
            },
            user: None,
            nonce: CustomUUID::new(None),
        })
    }

    // Create a user-initiated transaction
    pub fn new_with_user(
        function: String,
        payload: Vec<u8>,
        submitter_id: i32,
        submitter_key: &PrivKey,
        user_id: i32,
        user_custody: &dyn hopnet_crypto::Custody,
    ) -> Result<Self, TransactionError> {
        let rpc = RpcCall { function, payload };
        let submitter_signature = rpc.sign(submitter_key)?;
        let user_signature = rpc.sign_as_user(user_custody)?;

        Ok(Transaction {
            rpc,
            submitter: SignedIdentity {
                id: submitter_id,
                signature: submitter_signature,
            },
            user: Some(SignedIdentity {
                id: user_id,
                signature: user_signature,
            }),
            nonce: CustomUUID::new(None),
        })
    }

    pub fn verify_signature(&self, submitter_pubkey: &PubKey) -> Result<(), TransactionError> {
        let message = self.rpc.encode()?;
        submitter_pubkey
            .verify_strict(&message, &self.submitter.signature)
            .map_err(|_| TransactionError::InvalidSignature)
    }

    pub fn verify_user_signature(&self, user_pubkey: &PubKey) -> Result<(), TransactionError> {
        if let Some(user) = &self.user {
            let message = self.rpc.encode()?;
            user_pubkey
                .verify_strict(&message, &user.signature)
                .map_err(|_| TransactionError::InvalidSignature)
        } else {
            Err(TransactionError::InvalidSignature)
        }
    }
}

#[derive(Debug)]
pub enum TransactionError {
    SigningError,
    EncodingError,
    InvalidSignature,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Transactions(pub Vec<Transaction>);

impl Deref for Transactions {
    type Target = Vec<Transaction>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl ToSql for Transactions {
    fn to_sql(&self) -> Result<ToSqlOutput<'_>, rusqlite::Error> {
        // let's turn transactions into Vec<u8>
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
                    Err(_) => Err(rusqlite::types::FromSqlError::InvalidType),
                }
            }
            _ => Err(rusqlite::types::FromSqlError::InvalidType),
        }
    }
}
