//! Identity step 2 (RFC-028 Phases 2 and 3): every key of a node and of a
//! user, by purpose and generation, and the roots a user's later keys derive
//! from.
//!
//! - `node_keys` names the key a node signs with (`sig`) and the one its
//!   transport endpoint is (`transport`). Generation 0 of both is the one
//!   Ed25519 key every node registered with, which stays in `nodes.pubkey`.
//! - `user_keys` names the key a user signs with (`sig`) and the one grants
//!   to them are sealed to (`kem`). Generation 0 stays in `users.pubkey` and
//!   `users.x25519_pubkey`.
//! - `user_roots` starts empty: generation 0 is the identity key, whose
//!   passphrase wrap is in `users`.
//! - Every device so far holds generation 0.
//!
//! A key that does not convert fails the step: only validated handlers
//! write `nodes` and `users`, so it would be corruption, not data to drop.
//!
//! FROZEN once released (RFC-020): a later change is a new step.

use hopnet_crypto::{CryptoError, PublicKeyBundle};
use rusqlite::Connection;

fn malformed(what: &'static str) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(CryptoError::Malformed(what)))
}

/// `nodes.pubkey` and `users.pubkey` as every release wrote them: a length
/// byte, then the key.
fn signing_key(blob: &[u8]) -> Option<PublicKeyBundle> {
    let key = blob.strip_prefix(&[32])?;
    Some(PublicKeyBundle::ed25519_v1(key.try_into().ok()?))
}

/// `users.x25519_pubkey` as every release wrote it: the key.
fn kem_key(blob: &[u8]) -> Option<PublicKeyBundle> {
    Some(PublicKeyBundle::x25519_v1(blob.try_into().ok()?))
}

pub(crate) fn keys(conn: &Connection) -> rusqlite::Result<()> {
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
        );
        CREATE TABLE user_keys (
            user_id         INTEGER NOT NULL,
            generation      INTEGER NOT NULL, -- 0: the key the user was created with
            purpose         TEXT NOT NULL,    -- 'sig' or 'kem'
            key_id          BLOB NOT NULL,    -- KeyId of public_key
            public_key      BLOB NOT NULL,    -- canonical PublicKeyBundle (suite, key)
            revoked_height  INTEGER,          -- nothing new may use the key from here on

            PRIMARY KEY (user_id, generation, purpose),
            FOREIGN KEY (user_id) REFERENCES users(user_id)
        );
        CREATE TABLE user_roots (
            user_id         INTEGER NOT NULL,
            generation      INTEGER NOT NULL, -- from 1
            passphrase_wrap BLOB,             -- the root under its passphrase; NULL once superseded
            carried         BLOB NOT NULL,    -- path and fingerprint keys, sealed under the root
            previous_root   BLOB,             -- the root before it, likewise; NULL once that retired
            created_height  INTEGER NOT NULL,

            PRIMARY KEY (user_id, generation),
            FOREIGN KEY (user_id) REFERENCES users(user_id)
        );
        ALTER TABLE device_tokens ADD COLUMN
            root_generation INTEGER NOT NULL DEFAULT 0; -- which root wrapped_user_key holds",
    )?;

    let nodes: Vec<(i32, Vec<u8>)> = conn
        .prepare("SELECT node_id, pubkey FROM nodes ORDER BY node_id")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut insert = conn.prepare(
        "INSERT INTO node_keys (node_id, generation, purpose, key_id, public_key)
         VALUES (?1, 0, ?2, ?3, ?4)",
    )?;
    for (node_id, pubkey) in nodes {
        let key = signing_key(&pubkey).ok_or_else(|| malformed("node key"))?;
        for purpose in ["sig", "transport"] {
            insert.execute(rusqlite::params![node_id, purpose, key.key_id(), key])?;
        }
    }

    let users: Vec<(i32, Vec<u8>, Vec<u8>)> = conn
        .prepare("SELECT user_id, pubkey, x25519_pubkey FROM users ORDER BY user_id")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    let mut insert = conn.prepare(
        "INSERT INTO user_keys (user_id, generation, purpose, key_id, public_key)
         VALUES (?1, 0, ?2, ?3, ?4)",
    )?;
    for (user_id, pubkey, x25519) in users {
        let sig = signing_key(&pubkey).ok_or_else(|| malformed("user signing key"))?;
        let kem = kem_key(&x25519).ok_or_else(|| malformed("user kem key"))?;
        for (purpose, key) in [("sig", sig), ("kem", kem)] {
            insert.execute(rusqlite::params![user_id, purpose, key.key_id(), key])?;
        }
    }
    Ok(())
}
