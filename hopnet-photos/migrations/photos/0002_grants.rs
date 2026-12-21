//! Photos step 2 (RFC-028 Phase 2): key wraps become suite-tagged grants.
//!
//! `photo_metadata_access`, `shared_library_keys` and
//! `shared_library_invites` keep their `user_id` keys; a `grant` column
//! replaces each row's ephemeral key and wrapped key. These rows never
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

/// Convert one table: `select` yields the wrap in columns 0 to 2 and
/// the row's id and user id in 3 and 4; `copy` inserts the row `(?1, ?2)`
/// with the grant `?3`.
fn convert(conn: &Connection, select: &str, copy: &str) -> rusqlite::Result<()> {
    let rows: Vec<(String, i64, Grant)> = conn
        .prepare(select)?
        .query_map([], |r| Ok((r.get(3)?, r.get(4)?, grant(r)?)))?
        .collect::<Result<_, _>>()?;
    let mut insert = conn.prepare(copy)?;
    for (id, user_id, grant) in rows {
        insert.execute(rusqlite::params![id, user_id, grant])?;
    }
    Ok(())
}

pub(crate) fn grants(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE photo_metadata_access_grants (
            photo_id                 TEXT NOT NULL,
            user_id                  INTEGER NOT NULL,
            grant                    BLOB NOT NULL,         -- canonical Grant of the metadata key

            PRIMARY KEY (photo_id, user_id),
            FOREIGN KEY (photo_id) REFERENCES photos(id),
            FOREIGN KEY (user_id) REFERENCES users(user_id)
        );
        CREATE TABLE shared_library_keys_grants (
            library_id               TEXT NOT NULL,
            user_id                  INTEGER NOT NULL,
            grant                    BLOB NOT NULL,        -- canonical Grant of the library key

            PRIMARY KEY (library_id, user_id),
            FOREIGN KEY (library_id) REFERENCES shared_libraries(id),
            FOREIGN KEY (user_id) REFERENCES users(user_id)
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

    convert(
        conn,
        "SELECT u.x25519_pubkey, a.ephemeral_pubkey, a.encrypted_metadata_key, a.photo_id, a.user_id
         FROM photo_metadata_access a JOIN users u ON u.user_id = a.user_id",
        "INSERT INTO photo_metadata_access_grants (photo_id, user_id, grant) VALUES (?1, ?2, ?3)",
    )?;
    convert(
        conn,
        "SELECT u.x25519_pubkey, k.ephemeral_pubkey, k.wrapped_key, k.library_id, k.user_id
         FROM shared_library_keys k JOIN users u ON u.user_id = k.user_id",
        "INSERT INTO shared_library_keys_grants (library_id, user_id, grant) VALUES (?1, ?2, ?3)",
    )?;
    convert(
        conn,
        "SELECT u.x25519_pubkey, i.ephemeral_pubkey, i.wrapped_key, i.library_id, i.user_id
         FROM shared_library_invites i JOIN users u ON u.user_id = i.user_id",
        "INSERT INTO shared_library_invites_grants
             (library_id, user_id, invited_by, operation_id, grant)
         SELECT library_id, user_id, invited_by, operation_id, ?3
         FROM shared_library_invites WHERE library_id = ?1 AND user_id = ?2",
    )?;

    conn.execute_batch(
        "DROP TABLE photo_metadata_access;
        ALTER TABLE photo_metadata_access_grants RENAME TO photo_metadata_access;
        DROP TABLE shared_library_keys;
        ALTER TABLE shared_library_keys_grants RENAME TO shared_library_keys;
        DROP TABLE shared_library_invites;
        ALTER TABLE shared_library_invites_grants RENAME TO shared_library_invites;",
    )
}
