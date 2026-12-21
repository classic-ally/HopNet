//! Storage step 8 (RFC-028 Phase 2): key wraps become suite-tagged grants
//! addressed by key id.
//!
//! - `blob_access(blob_id, recipient_pubkey, ephemeral_pubkey,
//!   wrapped_key)` becomes `blob_access(blob_id, recipient_key_id, grant)`
//! - `mesh_key_access(recipient_pubkey, ephemeral_pubkey,
//!   wrapped_privkey)` becomes `mesh_key_access(recipient_key_id, grant)`
//! - `mesh_key.pubkey` becomes the key's canonical bundle bytes
//!
//! Every existing wrap is an X25519 (suite 0) wrap; it converts through
//! `Grant::from_x25519_v1`, which derives the recipient's key id. A row
//! that does not convert fails the step: only validated handlers write
//! these tables, so it would be corruption, not data to drop.
//!
//! FROZEN once released (RFC-020): a later change is a new step.

use hopnet_crypto::{Grant, PublicKeyBundle};
use rusqlite::Connection;

fn corrupt(e: hopnet_crypto::CryptoError) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(e))
}

fn x25519(bytes: Vec<u8>) -> rusqlite::Result<[u8; 32]> {
    bytes
        .try_into()
        .map_err(|_| corrupt(hopnet_crypto::CryptoError::Malformed("x25519 key")))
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
        CREATE TABLE mesh_key_access_grants (
            recipient_key_id BLOB PRIMARY KEY, -- member's KeyId
            grant            BLOB NOT NULL     -- canonical Grant of the mesh private key
        );",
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

    let mesh_rows: Vec<Grant> = conn
        .prepare("SELECT recipient_pubkey, ephemeral_pubkey, wrapped_privkey FROM mesh_key_access")?
        .query_map([], |r| grant_at(r, 0))?
        .collect::<Result<_, _>>()?;
    {
        let mut insert = conn.prepare(
            "INSERT INTO mesh_key_access_grants (recipient_key_id, grant) VALUES (?1, ?2)",
        )?;
        for grant in mesh_rows {
            insert.execute(rusqlite::params![grant.recipient(), grant])?;
        }
    }

    let mesh_pubkeys: Vec<(i64, Vec<u8>)> = conn
        .prepare("SELECT internal_id, pubkey FROM mesh_key")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    for (id, pubkey) in mesh_pubkeys {
        let bundle = PublicKeyBundle::x25519_v1(x25519(pubkey)?);
        conn.execute(
            "UPDATE mesh_key SET pubkey = ?1 WHERE internal_id = ?2",
            rusqlite::params![bundle, id],
        )?;
    }

    conn.execute_batch(
        "DROP INDEX idx_blob_access_recipient;
        DROP TABLE blob_access;
        ALTER TABLE blob_access_grants RENAME TO blob_access;
        CREATE INDEX idx_blob_access_recipient ON blob_access(recipient_key_id);
        DROP TABLE mesh_key_access;
        ALTER TABLE mesh_key_access_grants RENAME TO mesh_key_access;",
    )
}
