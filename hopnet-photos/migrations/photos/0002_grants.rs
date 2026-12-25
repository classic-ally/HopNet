//! Photos step 2 (RFC-028 Phase 2): key wraps become suite-tagged grants.
//!
//! `photo_metadata_access` and `shared_library_keys` become keyed by the key
//! each row is sealed to, `shared_library_invites` keeps its `user_id`; a
//! `grant` column replaces each row's ephemeral and wrapped key. These rows never
//! stored their recipient's key, so it comes from `users.x25519_pubkey`
//! (identity runs before photos). A row whose user no longer exists is
//! dropped: nobody can open it, and every node drops the same ones. A wrap
//! that does not convert fails the step: only validated handlers write
//! these tables, so it would be corruption.
//!
//! FROZEN once released (RFC-020): a later change is a new step.

use hopnet_crypto::{CryptoError, Grant};
use rusqlite::{Connection, Row};

fn corrupt(e: CryptoError) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(e))
}

fn x25519(bytes: Vec<u8>) -> rusqlite::Result<[u8; 32]> {
    bytes
        .try_into()
        .map_err(|_| corrupt(CryptoError::Malformed("x25519 key")))
}

/// Columns 0 to 2 (recipient key, ephemeral key, wrapped key) as a grant.
fn grant(row: &Row<'_>) -> rusqlite::Result<Grant> {
    let recipient = x25519(row.get(0)?)?;
    let ephemeral = x25519(row.get(1)?)?;
    let wrapped: Vec<u8> = row.get(2)?;
    Grant::from_x25519_v1(&recipient, &ephemeral, &wrapped).map_err(corrupt)
}

/// One table's wraps as grants: `select` yields the wrap in columns 0 to 2 and
/// the row's id and user id in 3 and 4.
fn converted(conn: &Connection, select: &str) -> rusqlite::Result<Vec<(String, i64, Grant)>> {
    conn.prepare(select)?
        .query_map([], |r| Ok((r.get(3)?, r.get(4)?, grant(r)?)))?
        .collect()
}

pub(crate) fn grants(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE photo_metadata_access_grants (
            photo_id                 TEXT NOT NULL,
            recipient_key_id         BLOB NOT NULL,         -- KeyId of the grant's recipient
            grant                    BLOB NOT NULL,         -- canonical Grant of the metadata key

            PRIMARY KEY (photo_id, recipient_key_id),
            FOREIGN KEY (photo_id) REFERENCES photos(id)
        );
        CREATE TABLE shared_library_keys_grants (
            library_id               TEXT NOT NULL,
            recipient_key_id         BLOB NOT NULL,         -- KeyId of the grant's recipient
            grant                    BLOB NOT NULL,        -- canonical Grant of the library key

            PRIMARY KEY (library_id, recipient_key_id),
            FOREIGN KEY (library_id) REFERENCES shared_libraries(id)
        );
        CREATE TABLE shared_library_invites_grants (
            library_id               TEXT NOT NULL,
            user_id                  INTEGER NOT NULL,     -- invitee
            invited_by               INTEGER NOT NULL,
            operation_id             TEXT NOT NULL,        -- UUIDv7, audit/ordering
            grant                    BLOB NOT NULL,        -- canonical Grant of the library key to the invitee

            PRIMARY KEY (library_id, user_id),
            FOREIGN KEY (library_id) REFERENCES shared_libraries(id),
            FOREIGN KEY (user_id) REFERENCES users(user_id),
            FOREIGN KEY (invited_by) REFERENCES users(user_id)
        );",
    )?;

    for (table, id, wrapped) in [
        (
            "photo_metadata_access",
            "photo_id",
            "encrypted_metadata_key",
        ),
        ("shared_library_keys", "library_id", "wrapped_key"),
    ] {
        let mut insert = conn.prepare(&format!(
            "INSERT INTO {table}_grants ({id}, recipient_key_id, grant) VALUES (?1, ?2, ?3)"
        ))?;
        let rows = converted(
            conn,
            &format!(
                "SELECT u.x25519_pubkey, w.ephemeral_pubkey, w.{wrapped}, w.{id}, w.user_id
                 FROM {table} w JOIN users u ON u.user_id = w.user_id"
            ),
        )?;
        for (id, _, grant) in rows {
            insert.execute(rusqlite::params![id, grant.recipient(), grant])?;
        }
    }
    let mut insert = conn.prepare(
        "INSERT INTO shared_library_invites_grants
             (library_id, user_id, invited_by, operation_id, grant)
         SELECT library_id, user_id, invited_by, operation_id, ?3
         FROM shared_library_invites WHERE library_id = ?1 AND user_id = ?2",
    )?;
    let invites = converted(
        conn,
        "SELECT u.x25519_pubkey, i.ephemeral_pubkey, i.wrapped_key, i.library_id, i.user_id
         FROM shared_library_invites i JOIN users u ON u.user_id = i.user_id",
    )?;
    for (library_id, user_id, grant) in invites {
        insert.execute(rusqlite::params![library_id, user_id, grant])?;
    }

    conn.execute_batch(
        "DROP TABLE photo_metadata_access;
        ALTER TABLE photo_metadata_access_grants RENAME TO photo_metadata_access;
        CREATE INDEX idx_photo_metadata_access_recipient
            ON photo_metadata_access(recipient_key_id);
        DROP TABLE shared_library_keys;
        ALTER TABLE shared_library_keys_grants RENAME TO shared_library_keys;
        DROP TABLE shared_library_invites;
        ALTER TABLE shared_library_invites_grants RENAME TO shared_library_invites;",
    )
}
