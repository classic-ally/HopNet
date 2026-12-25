//! Identity step 2 (RFC-028 Phase 2): a node's keys, by purpose and
//! generation.
//!
//! `node_keys` names the key a node signs with (`sig`) and the one its
//! transport endpoint is (`transport`). Generation 0 of both is the one
//! Ed25519 key every node registered with, which stays in `nodes.pubkey`.
//!
//! A key that does not convert fails the step: only validated handlers
//! write `nodes`, so it would be corruption, not data to drop.
//!
//! FROZEN once released (RFC-020): a later change is a new step.

use hopnet_crypto::{CryptoError, PublicKeyBundle};
use rusqlite::Connection;

/// `nodes.pubkey` as every release wrote it: a length byte, then the key.
fn registered_key(blob: &[u8]) -> rusqlite::Result<PublicKeyBundle> {
    blob.strip_prefix(&[32])
        .and_then(|key| <[u8; 32]>::try_from(key).ok())
        .map(PublicKeyBundle::ed25519_v1)
        .ok_or_else(|| {
            rusqlite::Error::ToSqlConversionFailure(Box::new(CryptoError::Malformed("node key")))
        })
}

pub(crate) fn node_keys(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE node_keys (
            node_id     INTEGER NOT NULL,
            generation  INTEGER NOT NULL, -- 0: the key the node registered with
            purpose     TEXT NOT NULL,    -- 'sig' or 'transport'
            key_id      BLOB NOT NULL,    -- KeyId of public_key
            public_key  BLOB NOT NULL,    -- canonical PublicKeyBundle (suite, key)

            PRIMARY KEY (node_id, generation, purpose),
            UNIQUE (purpose, key_id),
            FOREIGN KEY (node_id) REFERENCES nodes(node_id)
        );",
    )?;

    let registered: Vec<(i32, Vec<u8>)> = conn
        .prepare("SELECT node_id, pubkey FROM nodes ORDER BY node_id")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut insert = conn.prepare(
        "INSERT INTO node_keys (node_id, generation, purpose, key_id, public_key)
         VALUES (?1, 0, ?2, ?3, ?4)",
    )?;
    for (node_id, pubkey) in registered {
        let key = registered_key(&pubkey)?;
        for purpose in ["sig", "transport"] {
            insert.execute(rusqlite::params![node_id, purpose, key.key_id(), key])?;
        }
    }
    Ok(())
}
