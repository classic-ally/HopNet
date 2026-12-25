//! `grant_rewrap`: move grants from a key to a newer one of the same holder.

use hopnet_crypto::{Grant, KeyId};
use hopnet_projection::{rekey, user_keys};
use hopnet_storage::groups;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::db::DatabaseError;
use crate::handlers::{HandlerCtx, HandlerResult, TransactionHandler, TxMeta};

pub const TX_FUNCTIONS: &[&str] = &["grant_rewrap"];

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct GrantRewrapPayload {
    /// The [`rekey::GrantHolder`] the rows are in.
    pub holder: String,
    pub from: KeyId,
    pub to: KeyId,
    pub rows: Vec<RewrappedRow>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct RewrappedRow {
    pub row: Vec<u8>,
    /// [`grant_digest`] of the grant this one was made from. The row may hold
    /// another by the time the transaction is decided, of another key.
    pub was: [u8; 32],
    pub grant: Grant,
}

pub fn grant_digest(grant: &Grant) -> [u8; 32] {
    *blake3::hash(&grant.to_bytes()).as_bytes()
}

/// Whether `user_id` may move grants from `from` to `to`: both are keys of
/// theirs, or of one group they hold the newer key of, and `to` is the newer
/// and still sealed to.
///
/// Nobody can check that the new grant holds the key the old one did. For a
/// user's own rows they hurt only themselves; a group's members are trusted
/// with its rows.
fn may_move(
    conn: &Connection,
    user_id: i32,
    from: &KeyId,
    to: &KeyId,
) -> Result<bool, DatabaseError> {
    let keys = user_keys::kem_keys(conn, user_id)?;
    let own = |id: &KeyId| keys.iter().find(|k| k.public_key.key_id() == *id);
    if let (Some(from), Some(to)) = (own(from), own(to)) {
        return Ok(to.live && from.generation < to.generation);
    }

    let recall = |e| DatabaseError::of_storage(e, DatabaseError::RecallError);
    let (Some(old), Some(new)) = (
        groups::key(conn, from).map_err(recall)?,
        groups::key(conn, to).map_err(recall)?,
    ) else {
        return Ok(false);
    };
    if old.group != new.group || old.generation >= new.generation || new.retired_height.is_some() {
        return Ok(false);
    }
    let member = groups::grant_to(conn, to, &user_keys::kem_key_ids(conn, user_id)?);
    Ok(member.map_err(recall)?.is_some())
}

pub struct GrantRewrapHandler;

impl TransactionHandler for GrantRewrapHandler {
    fn name(&self) -> &'static str {
        "grant_rewrap"
    }

    fn process(
        &self,
        tx: &TxMeta<'_>,
        _execute: bool,
        _ctx: &HandlerCtx<'_>,
        db_tx: &rusqlite::Transaction<'_>,
    ) -> HandlerResult {
        let (payload, _) = bincode::serde::decode_from_slice::<GrantRewrapPayload, _>(
            tx.payload,
            bincode::config::standard(),
        )
        .map_err(|_| DatabaseError::InvalidPayload)?;
        let user_id = tx.user_id.ok_or(DatabaseError::AuthorizationError)?;
        let holder = rekey::holder(&payload.holder).ok_or(DatabaseError::InvalidPayload)?;
        if !may_move(db_tx, user_id, &payload.from, &payload.to)? {
            return Err(DatabaseError::AuthorizationError);
        }

        for new in &payload.rows {
            if new.grant.recipient() != payload.to {
                return Err(DatabaseError::InvalidPayload);
            }
            // Another session of the user's may have moved the row, or its
            // content may have been replaced or deleted. Nothing to do then.
            match holder.get(db_tx, &payload.from, &new.row)? {
                Some(old) if grant_digest(&old) == new.was => {
                    holder.replace(db_tx, &payload.from, &new.row, &new.grant)?
                }
                _ => {}
            }
        }
        Ok(())
    }
}

inventory::submit! {
    &GrantRewrapHandler as &dyn TransactionHandler
}

#[cfg(test)]
mod golden {
    use super::*;

    // Impact: every validator decodes this; a changed shape splits a mesh
    // whose nodes were built apart.
    // Should: encode the holder's name, the two key ids, then each row's
    // name, the digest of the grant it replaces, and the new grant.
    #[test]
    fn grant_rewrap_payload_golden_bytes() {
        let grant = Grant::from_x25519_v1(&[0x44; 32], &[0x55; 32], &[0x66; 48]).unwrap();
        let payload = GrantRewrapPayload {
            holder: "blob".into(),
            from: KeyId::from_bytes([0x11; 32]),
            to: grant.recipient(),
            rows: vec![RewrappedRow {
                row: vec![0x22; 16],
                was: [0x33; 32],
                grant: grant.clone(),
            }],
        };
        let expected = [
            "04626c6f62".to_string(),
            format!("20{}", "11".repeat(32)),
            format!("20{}", hex::encode(grant.recipient().as_bytes())),
            format!("0110{}", "22".repeat(16)),
            "33".repeat(32),
            format!("72{}", hex::encode(grant.to_bytes())),
        ];
        let bytes = bincode::serde::encode_to_vec(&payload, bincode::config::standard()).unwrap();
        assert_eq!(hex::encode(bytes), expected.concat());
    }
}
