//! Drive step 2 (RFC-028 Phase 2): a pending share's wraps become
//! suite-tagged grants.
//!
//! - `incoming_shares.file_access` holds a bincode file access; its raw
//!   X25519 wrap `{blob_id, recipient_pubkey, ephemeral_pubkey,
//!   wrapped_key}` is re-encoded as `{blob_id, grant}` through
//!   `Grant::from_x25519_v1`
//! - `display_name_grant` is added: shares sealed from here on carry the
//!   display-name key as a grant and no ephemeral key, so
//!   `display_ephemeral_pubkey` becomes nullable. Existing names stay v0
//!   (re-sealing needs the recipient's private key); exactly one of the
//!   two is set on every row.
//!
//! A row whose file access does not decode or convert fails the step: only
//! validated handlers write it, so it would be corruption.
//!
//! FROZEN once released (RFC-020): both encodings are spelled out here, not
//! borrowed from the live `BlobAccess`, and a later change is a new step.

use hopnet_common::CustomUUID;
use hopnet_crypto::Grant;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

/// The file access as written before this step.
#[derive(Deserialize)]
struct RawWrapAccess {
    blob_id: CustomUUID,
    recipient_pubkey: [u8; 32],
    ephemeral_pubkey: [u8; 32],
    wrapped_key: Vec<u8>,
}

/// The file access as written from this step on.
#[derive(Serialize)]
struct GrantAccess {
    blob_id: CustomUUID,
    grant: Grant,
}

fn corrupt<E: std::error::Error + Send + Sync + 'static>(e: E) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(e))
}

fn regrant(file_access: &[u8]) -> rusqlite::Result<Vec<u8>> {
    let config = bincode::config::standard();
    let (raw, read) = bincode::serde::decode_from_slice::<RawWrapAccess, _>(file_access, config)
        .map_err(corrupt)?;
    if read != file_access.len() {
        return Err(corrupt(hopnet_crypto::CryptoError::Malformed(
            "file access trailing bytes",
        )));
    }
    let grant = Grant::from_x25519_v1(
        &raw.recipient_pubkey,
        &raw.ephemeral_pubkey,
        &raw.wrapped_key,
    )
    .map_err(corrupt)?;
    bincode::serde::encode_to_vec(
        GrantAccess {
            blob_id: raw.blob_id,
            grant,
        },
        config,
    )
    .map_err(corrupt)
}

pub(crate) fn grants(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE incoming_shares_grants (
            id                       TEXT PRIMARY KEY,
            data_block_id            TEXT NOT NULL,
            sender_id                INTEGER NOT NULL,
            recipient_id             INTEGER NOT NULL,
            file_access              BLOB NOT NULL,  -- bincode {blob_id, grant}
            display_ephemeral_pubkey BLOB,           -- v0 display names only
            encrypted_display_name   BLOB NOT NULL,
            display_name_grant       BLOB,           -- canonical Grant of the display-name key
            FOREIGN KEY (data_block_id) REFERENCES data_blocks(id),
            FOREIGN KEY (sender_id) REFERENCES users(user_id),
            FOREIGN KEY (recipient_id) REFERENCES users(user_id),
            CHECK ((display_name_grant IS NULL) <> (display_ephemeral_pubkey IS NULL))
        );",
    )?;

    let rows: Vec<(String, Vec<u8>)> = conn
        .prepare("SELECT id, file_access FROM incoming_shares")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    {
        let mut insert = conn.prepare(
            "INSERT INTO incoming_shares_grants
                (id, data_block_id, sender_id, recipient_id, file_access,
                 display_ephemeral_pubkey, encrypted_display_name)
             SELECT id, data_block_id, sender_id, recipient_id, ?2,
                 display_ephemeral_pubkey, encrypted_display_name
             FROM incoming_shares WHERE id = ?1",
        )?;
        for (id, file_access) in rows {
            insert.execute(rusqlite::params![id, regrant(&file_access)?])?;
        }
    }

    conn.execute_batch(
        "DROP INDEX idx_incoming_shares_recipient;
        DROP INDEX idx_incoming_shares_data_block;
        DROP TABLE incoming_shares;
        ALTER TABLE incoming_shares_grants RENAME TO incoming_shares;
        CREATE INDEX idx_incoming_shares_recipient ON incoming_shares(recipient_id);
        CREATE INDEX idx_incoming_shares_data_block ON incoming_shares(data_block_id);",
    )
}
