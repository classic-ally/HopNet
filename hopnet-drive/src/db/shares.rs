//! Drive share DB operations (RFC-015).
//!
//! Moved verbatim from the host's `db::shares`; the host re-exports this
//! module at its old path. Queries JOIN the host-owned `users` table —
//! drive SQL may READ host tables (same SQLite DB; the ownership boundary
//! is code, not schema).

use hopnet_common::CustomUUID;
use hopnet_projection::DatabaseError;
use r2d2::PooledConnection;
use r2d2_sqlite::SqliteConnectionManager;
use rusqlite::{params, OptionalExtension};

use crate::display_name::SealedDisplayName;
use crate::envelopes::ShareFilePayload;

/// An incoming share row from the database.
pub struct IncomingShareRow {
    pub id: CustomUUID,
    pub data_block_id: CustomUUID,
    pub sender_id: i32,
    pub recipient_id: i32,
    pub file_access: hopnet_storage::BlobAccess,
    pub display_name: SealedDisplayName,
}

/// The columns [`incoming_share_from_row`] reads, in order.
const INCOMING_SHARE_COLUMNS: &str = "id, data_block_id, sender_id, recipient_id, file_access, \
     display_name_grant, encrypted_display_name, display_ephemeral_pubkey";

/// Map a row selected with [`INCOMING_SHARE_COLUMNS`] first. A row with a
/// display-name grant was sealed from the RFC-028 boundary on; one without
/// carries the v0 ephemeral key.
fn incoming_share_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<IncomingShareRow> {
    let file_access: Vec<u8> = row.get(4)?;
    let (file_access, _) = bincode::serde::decode_from_slice::<hopnet_storage::BlobAccess, _>(
        &file_access,
        bincode::config::standard(),
    )
    .map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(4, rusqlite::types::Type::Blob, Box::new(e))
    })?;
    let grant: Option<hopnet_crypto::Grant> = row.get(5)?;
    let encrypted: Vec<u8> = row.get(6)?;
    let display_name = match grant {
        Some(grant) => SealedDisplayName::Granted {
            grant,
            sealed: encrypted,
        },
        None => SealedDisplayName::V0 {
            ephemeral: row.get(7)?,
            ciphertext: encrypted,
        },
    };
    Ok(IncomingShareRow {
        id: row.get(0)?,
        data_block_id: row.get(1)?,
        sender_id: row.get(2)?,
        recipient_id: row.get(3)?,
        file_access,
        display_name,
    })
}

fn encode_file_access(access: &hopnet_storage::BlobAccess) -> Result<Vec<u8>, DatabaseError> {
    bincode::serde::encode_to_vec(access, bincode::config::standard())
        .map_err(|_| DatabaseError::ProcessingError)
}

/// Share member info for the detail view.
pub struct ShareMember {
    pub username: String,
    pub user_id: i32,
    pub status: String,
}

pub fn insert_incoming_share(
    db_tx: &rusqlite::Transaction,
    share: &ShareFilePayload,
) -> Result<(), DatabaseError> {
    db_tx.execute(
        "INSERT INTO incoming_shares (id, data_block_id, sender_id, recipient_id, file_access, display_name_grant, encrypted_display_name) VALUES (?, ?, ?, ?, ?, ?, ?)",
        params![
            share.id,
            share.data_block_id,
            share.sender_id,
            share.recipient_id,
            encode_file_access(&share.file_access)?,
            share.display_name_grant,
            share.encrypted_display_name
        ]
    ).map_err(|e| {
        tracing::error!("Failed to insert incoming_share {}: {:?}", share.id, e);
        DatabaseError::classified(&e, DatabaseError::InsertError)
    })?;
    Ok(())
}

pub fn get_incoming_shares_for_user(
    db_connection: Result<PooledConnection<SqliteConnectionManager>, r2d2::Error>,
    recipient_id: i32,
) -> Result<Vec<(IncomingShareRow, String)>, DatabaseError> {
    match db_connection {
        Ok(db_lock) => {
            let mut stmt = db_lock
                .prepare(&format!(
                    "SELECT {INCOMING_SHARE_COLUMNS}, u.username
                     FROM incoming_shares s
                     JOIN users u ON s.sender_id = u.user_id
                     WHERE s.recipient_id = ?
                     ORDER BY s.id"
                ))
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;

            let rows = stmt
                .query_map([recipient_id], |row| {
                    Ok((incoming_share_from_row(row)?, row.get::<_, String>(8)?))
                })
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))?;

            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))
        }
        Err(_) => Err(DatabaseError::LockError),
    }
}

pub fn get_incoming_share_count(
    db_connection: Result<PooledConnection<SqliteConnectionManager>, r2d2::Error>,
    recipient_id: i32,
) -> Result<i64, DatabaseError> {
    match db_connection {
        Ok(db_lock) => db_lock
            .query_row(
                "SELECT COUNT(*) FROM incoming_shares WHERE recipient_id = ?",
                [recipient_id],
                |row| row.get(0),
            )
            .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError)),
        Err(_) => Err(DatabaseError::LockError),
    }
}

pub fn get_incoming_share_by_id(
    conn: &rusqlite::Connection,
    share_id: &CustomUUID,
) -> Result<Option<IncomingShareRow>, DatabaseError> {
    conn.query_row(
        &format!("SELECT {INCOMING_SHARE_COLUMNS} FROM incoming_shares WHERE id = ?"),
        params![share_id],
        incoming_share_from_row,
    )
    .optional()
    .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))
}

pub fn delete_incoming_share(
    db_tx: &rusqlite::Transaction,
    share_id: &CustomUUID,
) -> Result<(), DatabaseError> {
    let rows = db_tx
        .execute(
            "DELETE FROM incoming_shares WHERE id = ?",
            params![share_id],
        )
        .map_err(|e| {
            tracing::error!("Failed to delete incoming_share {}: {:?}", share_id, e);
            DatabaseError::classified(&e, DatabaseError::ProcessingError)
        })?;

    if rows == 0 {
        return Err(DatabaseError::NotFound);
    }
    Ok(())
}

pub fn insert_share_members(
    db_tx: &rusqlite::Transaction,
    data_block_id: CustomUUID,
    user_ids: &[i32],
) -> Result<(), DatabaseError> {
    for &user_id in user_ids {
        db_tx
            .execute(
                "INSERT OR IGNORE INTO shares (data_block_id, user_id) VALUES (?, ?)",
                params![data_block_id, user_id],
            )
            .map_err(|e| {
                tracing::error!(
                    "Failed to insert share member data_block={} user={}: {:?}",
                    data_block_id,
                    user_id,
                    e
                );
                DatabaseError::classified(&e, DatabaseError::InsertError)
            })?;
    }
    Ok(())
}

/// Check if a share already exists for this recipient+data_block (across both tables).
pub fn share_exists_for_recipient(
    db_tx: &rusqlite::Transaction,
    data_block_id: &CustomUUID,
    recipient_id: i32,
) -> Result<bool, DatabaseError> {
    let exists: bool = db_tx
        .query_row(
            "SELECT EXISTS(
            SELECT 1 FROM incoming_shares WHERE data_block_id = ? AND recipient_id = ?
            UNION ALL
            SELECT 1 FROM shares WHERE data_block_id = ? AND user_id = ?
        )",
            params![data_block_id, recipient_id, data_block_id, recipient_id],
            |row| row.get(0),
        )
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;

    Ok(exists)
}

/// Get user_ids of all accepted members sharing a data_block.
pub fn get_sharers_for_data_block_conn(
    conn: &rusqlite::Connection,
    data_block_id: &CustomUUID,
) -> Result<Vec<i32>, DatabaseError> {
    let mut stmt = conn
        .prepare("SELECT user_id FROM shares WHERE data_block_id = ?")
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;

    let rows = stmt
        .query_map(params![data_block_id], |row| row.get::<_, i32>(0))
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))?;

    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))
}

pub fn get_sharers_for_data_block(
    db_tx: &rusqlite::Transaction,
    data_block_id: &CustomUUID,
) -> Result<Vec<i32>, DatabaseError> {
    get_sharers_for_data_block_conn(db_tx, data_block_id)
}

/// Every share waiting for `recipient_id`, oldest first.
pub fn pending_shares_to(
    conn: &rusqlite::Connection,
    recipient_id: i32,
) -> Result<Vec<IncomingShareRow>, DatabaseError> {
    conn.prepare_cached(&format!(
        "SELECT {INCOMING_SHARE_COLUMNS} FROM incoming_shares WHERE recipient_id = ? ORDER BY id"
    ))
    .and_then(|mut stmt| {
        stmt.query_map([recipient_id], incoming_share_from_row)?
            .collect()
    })
    .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))
}

/// Replace a pending share's file access with one to another of its
/// recipient's keys.
pub fn set_file_access(
    db_tx: &rusqlite::Transaction,
    share_id: &CustomUUID,
    access: &hopnet_storage::BlobAccess,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "UPDATE incoming_shares SET file_access = ? WHERE id = ?",
            params![encode_file_access(access)?, share_id],
        )
        .map(|_| ())
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))
}

/// The same for its display name's grant.
pub fn set_display_name_grant(
    db_tx: &rusqlite::Transaction,
    share_id: &CustomUUID,
    grant: &hopnet_crypto::Grant,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "UPDATE incoming_shares SET display_name_grant = ? WHERE id = ?",
            params![grant, share_id],
        )
        .map(|_| ())
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))
}

/// Get pending incoming_shares for a data_block.
pub fn get_incoming_shares_for_data_block_conn(
    conn: &rusqlite::Connection,
    data_block_id: &CustomUUID,
) -> Result<Vec<IncomingShareRow>, DatabaseError> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {INCOMING_SHARE_COLUMNS} FROM incoming_shares WHERE data_block_id = ?"
        ))
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;

    let rows = stmt
        .query_map(params![data_block_id], incoming_share_from_row)
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))?;

    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))
}

pub fn get_incoming_shares_for_data_block(
    db_tx: &rusqlite::Transaction,
    data_block_id: &CustomUUID,
) -> Result<Vec<IncomingShareRow>, DatabaseError> {
    get_incoming_shares_for_data_block_conn(db_tx, data_block_id)
}

/// Batch-update shares table: old_data_block_id → new_data_block_id.
pub fn update_shares_data_block(
    db_tx: &rusqlite::Transaction,
    old_data_block_id: &CustomUUID,
    new_data_block_id: &CustomUUID,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "UPDATE shares SET data_block_id = ? WHERE data_block_id = ?",
            params![new_data_block_id, old_data_block_id],
        )
        .map_err(|e| {
            tracing::error!(
                "Failed to update shares data_block {} -> {}: {:?}",
                old_data_block_id,
                new_data_block_id,
                e
            );
            DatabaseError::classified(&e, DatabaseError::ProcessingError)
        })?;
    Ok(())
}

/// End every accepted membership of a data block whose content is gone.
pub fn remove_shares_of_data_block(
    db_tx: &rusqlite::Transaction,
    data_block_id: &CustomUUID,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "DELETE FROM shares WHERE data_block_id = ?",
            params![data_block_id],
        )
        .map_err(|e| {
            tracing::error!("Failed to end shares of data_block {data_block_id}: {e:?}");
            DatabaseError::classified(&e, DatabaseError::ProcessingError)
        })?;
    Ok(())
}

/// Move one pending share from the old content to the new, with the file
/// access sealed for it. The id comes off the wire: a share of any other
/// data block is left alone.
pub fn update_incoming_share_data_block(
    db_tx: &rusqlite::Transaction,
    share_id: &CustomUUID,
    old_data_block_id: &CustomUUID,
    new_data_block_id: &CustomUUID,
    new_file_access: &hopnet_storage::BlobAccess,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "UPDATE incoming_shares SET data_block_id = ?, file_access = ?
             WHERE id = ? AND data_block_id = ?",
            params![
                new_data_block_id,
                encode_file_access(new_file_access)?,
                share_id,
                old_data_block_id
            ],
        )
        .map_err(|e| {
            tracing::error!(
                "Failed to update incoming_share {} data_block: {:?}",
                share_id,
                e
            );
            DatabaseError::classified(&e, DatabaseError::ProcessingError)
        })?;
    Ok(())
}

/// Remove a user from the shares table for a given data_block.
pub fn remove_user_from_shares(
    db_tx: &rusqlite::Transaction,
    data_block_id: &CustomUUID,
    user_id: i32,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "DELETE FROM shares WHERE data_block_id = ? AND user_id = ?",
            params![data_block_id, user_id],
        )
        .map_err(|e| {
            tracing::error!(
                "Failed to remove user {} from shares for data_block {}: {:?}",
                user_id,
                data_block_id,
                e
            );
            DatabaseError::classified(&e, DatabaseError::ProcessingError)
        })?;
    Ok(())
}

/// Remove all incoming_shares where sender_id matches and data_block_id matches.
pub fn remove_sender_incoming_shares(
    db_tx: &rusqlite::Transaction,
    data_block_id: &CustomUUID,
    sender_id: i32,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "DELETE FROM incoming_shares WHERE data_block_id = ? AND sender_id = ?",
            params![data_block_id, sender_id],
        )
        .map_err(|e| {
            tracing::error!(
                "Failed to remove sender {} incoming_shares for data_block {}: {:?}",
                sender_id,
                data_block_id,
                e
            );
            DatabaseError::classified(&e, DatabaseError::ProcessingError)
        })?;
    Ok(())
}

/// Get data_block_id for a user's inode by inode_id.
pub fn get_data_block_for_inode(
    db_tx: &rusqlite::Transaction,
    inode_id: &CustomUUID,
    user_id: i32,
) -> Result<Option<CustomUUID>, DatabaseError> {
    let row = db_tx
        .query_row(
            "SELECT data_id FROM inodes WHERE id = ? AND owner_id = ?",
            params![inode_id, user_id],
            |row| row.get::<_, Option<CustomUUID>>(0),
        )
        .optional()
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;

    match row {
        Some(data_id) => Ok(data_id),
        None => Err(DatabaseError::NotFound),
    }
}

pub fn get_share_details(
    db_connection: Result<PooledConnection<SqliteConnectionManager>, r2d2::Error>,
    data_block_id: &CustomUUID,
) -> Result<Vec<ShareMember>, DatabaseError> {
    match db_connection {
        Ok(db_lock) => {
            let mut stmt = db_lock
                .prepare(
                    "SELECT u.username, s.user_id, 'accepted' as status
                 FROM shares s
                 JOIN users u ON s.user_id = u.user_id
                 WHERE s.data_block_id = ?
                 UNION ALL
                 SELECT u.username, ist.recipient_id as user_id, 'pending' as status
                 FROM incoming_shares ist
                 JOIN users u ON ist.recipient_id = u.user_id
                 WHERE ist.data_block_id = ?",
                )
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;

            let rows = stmt
                .query_map(params![data_block_id, data_block_id], |row| {
                    Ok(ShareMember {
                        username: row.get(0)?,
                        user_id: row.get(1)?,
                        status: row.get(2)?,
                    })
                })
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))?;

            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))
        }
        Err(_) => Err(DatabaseError::LockError),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::files::modify_item;
    use crate::http::files::build_share_propagation;
    use hopnet_crypto::{Custody, SymKey, UserCustody};
    use hopnet_projection::user_keys::test_support;
    use hopnet_projection::DataBlockReferenceProvider;
    use hopnet_storage::store::BlobInsertOp;

    const ALICE: i32 = 1;
    const BOB: i32 = 2;

    struct Shared {
        conn: rusqlite::Connection,
        bob: UserCustody,
        inode: CustomUUID,
        blob: CustomUUID,
        share: CustomUUID,
    }

    /// Alice's file `/f`, with a share to Bob he has not accepted yet.
    fn pending_share() -> Shared {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE users (user_id INTEGER PRIMARY KEY, username TEXT, x25519_pubkey BLOB);
             CREATE TABLE nodes (node_id INTEGER PRIMARY KEY);",
        )
        .unwrap();
        test_support::create_table(&conn);
        hopnet_storage::store::CHAIN.install(&conn).unwrap();
        crate::db::CHAIN.install(&conn).unwrap();

        let (alice, bob) = (UserCustody::generate(), UserCustody::generate());
        for (id, custody) in [(ALICE, &alice), (BOB, &bob)] {
            conn.execute(
                "INSERT INTO users VALUES (?1, ?2, ?3)",
                params![
                    id,
                    format!("user{id}"),
                    custody.kem_key().as_legacy_bytes().unwrap().as_slice()
                ],
            )
            .unwrap();
            test_support::add_kem_key(&conn, id, 0, &custody.kem_key());
        }

        let (inode, blob) = (CustomUUID::new(None), CustomUUID::new(None));
        let share = CustomUUID::new(None);
        conn.execute(
            "INSERT INTO data_blocks (id, file_hash, fragment_count, added_bytes, file_size)
             VALUES (?1, x'00', 0, 0, 10)",
            [&blob],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO inodes (id, owner_id, path, type, data_id) VALUES (?1, ?2, '/f', 0, ?3)",
            params![inode, ALICE, blob],
        )
        .unwrap();
        let access = hopnet_storage::crypto::wrap_blob_key(
            &blob,
            &bob.kem_key(),
            &SymKey::from_bytes([1; 32]),
        )
        .unwrap();
        conn.execute(
            "INSERT INTO incoming_shares
                 (id, data_block_id, sender_id, recipient_id, file_access,
                  encrypted_display_name, display_ephemeral_pubkey)
             VALUES (?1, ?2, ?3, ?4, ?5, x'00', x'00')",
            params![
                share,
                blob,
                ALICE,
                BOB,
                encode_file_access(&access).unwrap()
            ],
        )
        .unwrap();
        Shared {
            conn,
            bob,
            inode,
            blob,
            share,
        }
    }

    /// Replace the content of Alice's file, as the edit routes do.
    fn edit(s: &mut Shared, content: Option<&SymKey>) -> Option<CustomUUID> {
        let new = content.map(|key| {
            let id = CustomUUID::new(None);
            let propagated = build_share_propagation(&s.conn, &s.inode, ALICE, &id, key).unwrap();
            (id, propagated)
        });
        let (id, op, updates) = match new {
            Some((id, (access, updates))) => {
                let op = BlobInsertOp {
                    blob_id: id.clone(),
                    integrity_hash: hopnet_common::Blake3Hash::from_bytes([0; 32]),
                    added_bytes: 0,
                    file_size: 10,
                    fragments: vec![],
                    access,
                };
                (Some(id), Some(op), updates)
            }
            None => (None, None, None),
        };
        let tx = s.conn.transaction().unwrap();
        modify_item(
            &tx,
            ALICE,
            s.inode.clone(),
            None,
            false,
            Some(op),
            updates,
            "/nonexistent",
            5,
        )
        .unwrap();
        tx.commit().unwrap();
        id
    }

    fn referenced(s: &mut Shared, blob: &CustomUUID) -> bool {
        let tx = s.conn.transaction().unwrap();
        crate::reference_provider::FilesystemReferenceProvider
            .references_data_block(&tx, &blob.to_string())
            .unwrap()
    }

    // Impact: only files with an accepted share moved their pending ones, so
    // the recipient of a first, unaccepted share was left on the old blob,
    // which cleanup then tried and failed to delete on every run.
    // Should: point a pending share at the new content, readable by its
    // recipient, when nobody has accepted a share of the file yet.
    #[test]
    fn an_edit_moves_a_share_nobody_accepted_yet() {
        let mut s = pending_share();
        let key = SymKey::from_bytes([2; 32]);
        let new = edit(&mut s, Some(&key)).unwrap();

        let tx = s.conn.transaction().unwrap();
        let share = get_incoming_share_by_id(&tx, &s.share).unwrap().unwrap();
        assert_eq!(share.data_block_id, new);
        assert_eq!(share.file_access.blob_id, new);
        assert_eq!(
            hopnet_storage::crypto::unwrap_blob_key(&share.file_access, &s.bob).unwrap(),
            key
        );
        drop(tx);
        let old = s.blob.clone();
        assert!(!referenced(&mut s, &old), "nothing uses the old content");
    }

    // Impact: cleanup asks only this provider; a blob it calls unused but a
    // share row still names fails the whole cleanup batch on its foreign key.
    // Should: keep the shared content when the sender empties the file while
    // the share is pending.
    #[test]
    fn a_pending_share_keeps_its_content_when_the_file_is_emptied() {
        let mut s = pending_share();
        edit(&mut s, None);
        let old = s.blob.clone();
        assert!(referenced(&mut s, &old));
    }

    // Should: drop the accepted memberships of a file that was emptied, so
    // that cleanup can delete the old content.
    #[test]
    fn emptying_a_shared_file_ends_its_memberships() {
        let mut s = pending_share();
        let tx = s.conn.transaction().unwrap();
        delete_incoming_share(&tx, &s.share).unwrap();
        insert_share_members(&tx, s.blob.clone(), &[ALICE, BOB]).unwrap();
        tx.commit().unwrap();

        edit(&mut s, None);

        let old = s.blob.clone();
        assert!(!referenced(&mut s, &old));
        s.conn
            .execute("DELETE FROM data_blocks WHERE id = ?1", [&old])
            .expect("nothing may still name the old content");
    }
}
