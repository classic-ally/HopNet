//! Storage step 8 (RFC-028 Phases 2 and 3): key wraps become suite-tagged grants
//! addressed by key id.
//!
//! - `blob_access(blob_id, recipient_pubkey, ephemeral_pubkey,
//!   wrapped_key)` becomes `blob_access(blob_id, recipient_key_id, grant)`
//! - `mesh_key` and `mesh_key_access` become the first rows of `group_keys`
//!   and `group_key_access`: every group whose private key is granted to its
//!   members, by generation. The mesh key is generation 0 of its group.
//!
//! Every existing wrap is an X25519 (suite 0) wrap; it converts through
//! `Grant::from_x25519_v1`, which derives the recipient's key id. A row
//! that does not convert fails the step: only validated handlers write
//! these tables, so it would be corruption, not data to drop.
//!
//! FROZEN once released (RFC-020): a later change is a new step.

use hopnet_crypto::{CryptoError, Grant, PublicKeyBundle};
use rusqlite::Connection;

fn corrupt(e: CryptoError) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(e))
}

fn x25519(bytes: Vec<u8>) -> rusqlite::Result<[u8; 32]> {
    bytes
        .try_into()
        .map_err(|_| corrupt(CryptoError::Malformed("x25519 key")))
}

/// The raw wrap in columns `at` (recipient), `at + 1` (ephemeral) and
/// `at + 2` (wrapped key) as a grant.
fn grant_at(row: &rusqlite::Row<'_>, at: usize) -> rusqlite::Result<Grant> {
    let recipient = x25519(row.get(at)?)?;
    let ephemeral = x25519(row.get(at + 1)?)?;
    let wrapped: Vec<u8> = row.get(at + 2)?;
    Grant::from_x25519_v1(&recipient, &ephemeral, &wrapped).map_err(corrupt)
}

pub(crate) fn grants(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE blob_access_grants (
            blob_id          TEXT NOT NULL,
            recipient_key_id BLOB NOT NULL,  -- KeyId of the recipient (a user or the mesh key)
            grant            BLOB NOT NULL,  -- canonical Grant (suite, key id, encapsulation, wrapped key)

            PRIMARY KEY (blob_id, recipient_key_id),
            FOREIGN KEY (blob_id) REFERENCES data_blocks(id)
        );
        CREATE TABLE group_keys (
            key_id         BLOB PRIMARY KEY,  -- KeyId of public_key
            kind           TEXT NOT NULL,     -- 'mesh' or 'photo_library'
            group_id       TEXT NOT NULL,     -- the library's id; '' for the mesh
            generation     INTEGER NOT NULL,
            public_key     BLOB NOT NULL,     -- canonical PublicKeyBundle (suite, key)
            created_height INTEGER NOT NULL,  -- 0: from before group keys, or genesis
            retired_height INTEGER,           -- nothing new may be sealed to it from here on

            UNIQUE (kind, group_id, generation)
        );
        CREATE TABLE group_key_access (
            group_key_id     BLOB NOT NULL,
            recipient_key_id BLOB NOT NULL,  -- a member's KeyId
            grant            BLOB NOT NULL,  -- canonical Grant of the group's private key

            PRIMARY KEY (group_key_id, recipient_key_id),
            FOREIGN KEY (group_key_id) REFERENCES group_keys(key_id)
        );
        CREATE INDEX idx_group_key_access_recipient ON group_key_access(recipient_key_id);",
    )?;

    let blob_rows: Vec<(String, Grant)> = conn
        .prepare(
            "SELECT blob_id, recipient_pubkey, ephemeral_pubkey, wrapped_key FROM blob_access",
        )?
        .query_map([], |r| Ok((r.get(0)?, grant_at(r, 1)?)))?
        .collect::<Result<_, _>>()?;
    {
        let mut insert = conn.prepare(
            "INSERT INTO blob_access_grants (blob_id, recipient_key_id, grant) VALUES (?1, ?2, ?3)",
        )?;
        for (blob_id, grant) in blob_rows {
            insert.execute(rusqlite::params![blob_id, grant.recipient(), grant])?;
        }
    }

    let mesh_keys: Vec<Vec<u8>> = conn
        .prepare("SELECT pubkey FROM mesh_key")?
        .query_map([], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    let mesh_grants: Vec<Grant> = conn
        .prepare("SELECT recipient_pubkey, ephemeral_pubkey, wrapped_privkey FROM mesh_key_access")?
        .query_map([], |r| grant_at(r, 0))?
        .collect::<Result<_, _>>()?;
    // A singleton table, so one key or none.
    let mesh_key = match mesh_keys.into_iter().next() {
        Some(pubkey) => Some(PublicKeyBundle::x25519_v1(x25519(pubkey)?)),
        None if mesh_grants.is_empty() => None,
        None => return Err(corrupt(CryptoError::Malformed("mesh key"))),
    };
    if let Some(mesh_key) = mesh_key {
        conn.execute(
            "INSERT INTO group_keys
                 (key_id, kind, group_id, generation, public_key, created_height)
             VALUES (?1, 'mesh', '', 0, ?2, 0)",
            rusqlite::params![mesh_key.key_id(), mesh_key],
        )?;
        let mut insert = conn.prepare(
            "INSERT INTO group_key_access (group_key_id, recipient_key_id, grant)
             VALUES (?1, ?2, ?3)",
        )?;
        for grant in mesh_grants {
            insert.execute(rusqlite::params![
                mesh_key.key_id(),
                grant.recipient(),
                grant
            ])?;
        }
    }

    conn.execute_batch(
        "DROP INDEX idx_blob_access_recipient;
        DROP TABLE blob_access;
        ALTER TABLE blob_access_grants RENAME TO blob_access;
        CREATE INDEX idx_blob_access_recipient ON blob_access(recipient_key_id);
        DROP TABLE mesh_key_access;
        DROP TABLE mesh_key;",
    )
}
