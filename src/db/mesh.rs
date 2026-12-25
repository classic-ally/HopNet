//! Mesh-wide keypair state (RFC-014 "all users" access primitive).
//!
//! `mesh_key` holds the single mesh public key (canonical bundle bytes);
//! `mesh_key_access` holds a grant of the private key to each member, keyed
//! by the member's key id. Rows are written ONLY by transaction handlers
//! (genesis / insert_user) so joining nodes reproduce them through ordinary
//! replay.

use crate::db::DatabaseError;
use hopnet_crypto::{KeyId, PublicKeyBundle};
use hopnet_storage::MeshKeyGrant;
use rusqlite::{OptionalExtension, params};

pub fn insert_mesh_key_tx(
    db_tx: &rusqlite::Transaction,
    pubkey: &PublicKeyBundle,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "INSERT INTO mesh_key (internal_id, pubkey, key_version) VALUES (1, ?, 1)",
            params![pubkey],
        )
        .map_err(|e| {
            tracing::error!("Failed to insert mesh_key: {:?}", e);
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    Ok(())
}

pub fn insert_mesh_grant_tx(
    db_tx: &rusqlite::Transaction,
    grant: &MeshKeyGrant,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "INSERT OR REPLACE INTO mesh_key_access (recipient_key_id, grant) VALUES (?, ?)",
            params![grant.recipient(), grant.grant],
        )
        .map_err(|e| {
            tracing::error!("Failed to insert mesh_key_access grant: {:?}", e);
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    Ok(())
}

pub fn get_mesh_pubkey(
    conn: &rusqlite::Connection,
) -> Result<Option<PublicKeyBundle>, DatabaseError> {
    conn.query_row(
        "SELECT pubkey FROM mesh_key WHERE internal_id = 1",
        [],
        |r| r.get(0),
    )
    .optional()
    .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))
}

/// Fetch a member's mesh-key grant (their unwrap capability), under the first
/// of `recipients` that has one.
pub fn get_mesh_grant(
    conn: &rusqlite::Connection,
    recipients: &[KeyId],
) -> Result<Option<MeshKeyGrant>, DatabaseError> {
    let mut stmt = conn
        .prepare_cached("SELECT grant FROM mesh_key_access WHERE recipient_key_id = ?")
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
    for recipient in recipients {
        let grant = stmt
            .query_row([recipient], |row| row.get(0))
            .optional()
            .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
        if let Some(grant) = grant {
            return Ok(Some(MeshKeyGrant { grant }));
        }
    }
    Ok(None)
}
