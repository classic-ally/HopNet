//! Narrow READ helpers against the HOST-owned `users` table.
//!
//! The users table is host-owned; drive SQL may READ it (same SQLite DB —
//! the ownership boundary is code, not schema). Which keys a user holds is
//! `hopnet_projection::user_keys`' to answer. Prepare/query failures map to
//! `RecallError`, pool checkout failures to `LockError`, wrap failures to
//! `ProcessingError`.

use hopnet_common::CustomUUID;
use hopnet_crypto::PublicKeyBundle;
use hopnet_projection::{user_keys, DatabaseError};
use r2d2::PooledConnection;
use r2d2_sqlite::SqliteConnectionManager;
use rusqlite::OptionalExtension;

/// The recipient fields the share flow needs: id + the key to seal to.
pub struct RecipientUser {
    pub user_id: i32,
    pub kem_key: PublicKeyBundle,
}

/// Look up a recipient by username (share flow). `Ok(None)` = no such user.
pub fn get_recipient_by_username(
    conn: &rusqlite::Connection,
    username: &str,
) -> Result<Option<RecipientUser>, DatabaseError> {
    let user_id: Option<i32> = conn
        .query_row(
            "SELECT user_id FROM users WHERE username = ?",
            rusqlite::params![username],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
    let Some(user_id) = user_id else {
        return Ok(None);
    };
    let kem_key = user_keys::kem_key(conn, user_id)?.ok_or(DatabaseError::RecallError)?;
    Ok(Some(RecipientUser { user_id, kem_key }))
}

/// Whether a user row exists (upload flow's pre-check).
pub fn user_exists(
    db_connection: Result<PooledConnection<SqliteConnectionManager>, r2d2::Error>,
    user_id: i32,
) -> Result<bool, DatabaseError> {
    match db_connection {
        Ok(db_lock) => {
            let row: Option<i32> = db_lock
                .query_row(
                    "SELECT user_id FROM users WHERE user_id = ?",
                    rusqlite::params![user_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
            Ok(row.is_some())
        }
        Err(_) => Err(DatabaseError::LockError),
    }
}

/// Wrap the per-blob key to a user's newest key, resolved from the DB.
pub fn blob_access_for_user_with_conn(
    conn: &rusqlite::Connection,
    blob_id: CustomUUID,
    user_id: i32,
    per_blob_key: &hopnet_crypto::SymKey,
) -> Result<hopnet_storage::BlobAccess, DatabaseError> {
    // User not found is a recall error, as before.
    let pubkey = user_keys::kem_key(conn, user_id)?.ok_or(DatabaseError::RecallError)?;
    hopnet_storage::crypto::wrap_blob_key(&blob_id, &pubkey, per_blob_key)
        .map_err(|_| DatabaseError::ProcessingError)
}

pub fn blob_access_for_user(
    db_connection: Result<PooledConnection<SqliteConnectionManager>, r2d2::Error>,
    blob_id: CustomUUID,
    user_id: i32,
    per_blob_key: &hopnet_crypto::SymKey,
) -> Result<hopnet_storage::BlobAccess, DatabaseError> {
    match db_connection {
        Ok(db_lock) => blob_access_for_user_with_conn(&db_lock, blob_id, user_id, per_blob_key),
        Err(_) => Err(DatabaseError::LockError),
    }
}
