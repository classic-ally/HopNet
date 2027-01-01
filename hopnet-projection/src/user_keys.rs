//! A user's keys by purpose and generation: READ and WRITE access to the
//! host-owned `user_keys` (RFC-028 §Root Generations), shared by the host
//! and every projection so that all of them answer "is this theirs" alike.
//!
//! - Senders seal to the newest `kem` key ([`kem_key`]).
//! - Readers look a grant up under any `kem` key the user still holds: data
//!   keeps its old grants until the re-wrap worker reaches them.
//! - Handlers accept a grant to any key that is still live
//!   ([`holds_kem_key`]), so that a transaction sealed just before a
//!   rotation still applies after it.
//! - A key is live until `revoked_height` is set.

use hopnet_common::CustomUUID;
use hopnet_crypto::{KeyId, PublicKeyBundle};
use rusqlite::{params, Connection, OptionalExtension};

use crate::DatabaseError;

fn recall(what: &str, user_id: i32, e: &rusqlite::Error) -> DatabaseError {
    tracing::error!("{what} of user {user_id} failed: {e}");
    DatabaseError::classified(e, DatabaseError::RecallError)
}

/// Record the public keys of one generation: the only writer of
/// `user_keys` rows outside the identity chain.
pub fn insert_generation(
    conn: &Connection,
    user_id: i32,
    generation: u32,
    sig: &PublicKeyBundle,
    kem: &PublicKeyBundle,
) -> Result<(), DatabaseError> {
    for (purpose, key) in [("sig", sig), ("kem", kem)] {
        conn.execute(
            "INSERT INTO user_keys (user_id, generation, purpose, key_id, public_key)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![user_id, generation, purpose, key.key_id(), key],
        )
        .map_err(|e| {
            tracing::error!("insert keys of user {user_id} failed: {e}");
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    }
    Ok(())
}

/// End one generation's keys: nothing new may be sealed to them, or signed
/// by them, from `height` on.
pub fn revoke_generation(
    conn: &Connection,
    user_id: i32,
    generation: u32,
    height: u64,
) -> Result<(), DatabaseError> {
    conn.execute(
        "UPDATE user_keys SET revoked_height = ?3
         WHERE user_id = ?1 AND generation = ?2 AND revoked_height IS NULL",
        params![
            user_id,
            generation,
            hopnet_common::height::height_to_db(height)
        ],
    )
    .map(|_| ())
    .map_err(|e| {
        tracing::error!("revoke keys of user {user_id} failed: {e}");
        DatabaseError::classified(&e, DatabaseError::ProcessingError)
    })
}

/// The key to seal new grants to `user_id` with. None = unknown user.
pub fn kem_key(conn: &Connection, user_id: i32) -> Result<Option<PublicKeyBundle>, DatabaseError> {
    conn.prepare_cached(
        "SELECT public_key FROM user_keys
         WHERE user_id = ?1 AND purpose = 'kem' ORDER BY generation DESC LIMIT 1",
    )
    .and_then(|mut stmt| stmt.query_row([user_id], |r| r.get(0)).optional())
    .map_err(|e| recall("kem key", user_id, &e))
}

/// The key to seal new grants to each user with, by user.
pub fn newest_kem_keys(conn: &Connection) -> Result<Vec<PublicKeyBundle>, DatabaseError> {
    conn.prepare_cached(
        "SELECT public_key FROM user_keys k
         WHERE purpose = 'kem' AND generation = (SELECT MAX(generation) FROM user_keys
                                WHERE user_id = k.user_id AND purpose = 'kem')
         ORDER BY user_id",
    )
    .and_then(|mut stmt| stmt.query_map([], |r| r.get(0))?.collect())
    .map_err(|e| {
        tracing::error!("kem keys of all users failed: {e}");
        DatabaseError::classified(&e, DatabaseError::RecallError)
    })
}

/// The ids grants to `user_id` may be addressed to, newest first. Empty =
/// unknown user.
pub fn kem_key_ids(conn: &Connection, user_id: i32) -> Result<Vec<KeyId>, DatabaseError> {
    conn.prepare_cached(
        "SELECT key_id FROM user_keys
         WHERE user_id = ?1 AND purpose = 'kem' AND revoked_height IS NULL
         ORDER BY generation DESC",
    )
    .and_then(|mut stmt| stmt.query_map([user_id], |r| r.get(0))?.collect())
    .map_err(|e| recall("kem key ids", user_id, &e))
}

/// Whether `key` is a live `kem` key of `user_id`.
pub fn holds_kem_key(conn: &Connection, user_id: i32, key: &KeyId) -> Result<bool, DatabaseError> {
    Ok(kem_key_ids(conn, user_id)?.contains(key))
}

/// One of a user's `kem` keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KemKey {
    pub generation: u32,
    pub public_key: PublicKeyBundle,
    /// Not revoked: new grants to it are accepted.
    pub live: bool,
}

/// Every `kem` key `user_id` ever had, newest first.
pub fn kem_keys(conn: &Connection, user_id: i32) -> Result<Vec<KemKey>, DatabaseError> {
    conn.prepare_cached(
        "SELECT generation, public_key, revoked_height IS NULL FROM user_keys
         WHERE user_id = ?1 AND purpose = 'kem' ORDER BY generation DESC",
    )
    .and_then(|mut stmt| {
        stmt.query_map([user_id], |r| {
            Ok(KemKey {
                generation: r.get(0)?,
                public_key: r.get(1)?,
                live: r.get(2)?,
            })
        })?
        .collect()
    })
    .map_err(|e| recall("kem keys", user_id, &e))
}

/// The id and generation of a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SigKey {
    pub generation: u32,
    pub key_id: KeyId,
}

/// The live key `user_id` signs with since their last passphrase change. None =
/// unknown user.
pub fn newest_sig_key(conn: &Connection, user_id: i32) -> Result<Option<SigKey>, DatabaseError> {
    conn.prepare_cached(
        "SELECT generation, key_id FROM user_keys
         WHERE user_id = ?1 AND purpose = 'sig' AND revoked_height IS NULL
         ORDER BY generation DESC LIMIT 1",
    )
    .and_then(|mut stmt| {
        stmt.query_row([user_id], |r| {
            Ok(SigKey {
                generation: r.get(0)?,
                key_id: r.get(1)?,
            })
        })
        .optional()
    })
    .map_err(|e| recall("sig key", user_id, &e))
}

/// Whose `kem` key `key` is, and of which generation.
pub fn kem_key_owner(conn: &Connection, key: &KeyId) -> Result<Option<(i32, u32)>, DatabaseError> {
    conn.prepare_cached(
        "SELECT user_id, generation FROM user_keys WHERE key_id = ?1 AND purpose = 'kem'",
    )
    .and_then(|mut stmt| {
        stmt.query_row([key], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()
    })
    .map_err(|e| {
        tracing::error!("owner of {key:?} failed: {e}");
        DatabaseError::classified(&e, DatabaseError::RecallError)
    })
}

/// Whether any user has or had a key with this id: a new one must be new.
pub fn is_taken(conn: &Connection, key: &KeyId) -> Result<bool, DatabaseError> {
    conn.prepare_cached("SELECT EXISTS (SELECT 1 FROM user_keys WHERE key_id = ?1)")
        .and_then(|mut stmt| stmt.query_row([key], |r| r.get(0)))
        .map_err(|e| {
            tracing::error!("lookup of {key:?} failed: {e}");
            DatabaseError::classified(&e, DatabaseError::RecallError)
        })
}

/// SQL: the ids of every key a grant `user` (an expression, usually a
/// parameter) can open may be sealed to. Their own, and those of the groups
/// that granted them a key.
pub fn openable_by(user: &str) -> String {
    format!(
        "(SELECT key_id FROM user_keys WHERE user_id = {user} AND purpose = 'kem'
          UNION ALL
          SELECT g.group_key_id FROM group_key_access g
          JOIN user_keys k ON k.key_id = g.recipient_key_id
          WHERE k.user_id = {user} AND k.purpose = 'kem')"
    )
}

/// The users who can open what is sealed to `key`: its owner, or whoever was
/// granted it if it is a group's.
pub fn readers_of(conn: &Connection, key: &KeyId) -> Result<Vec<i32>, DatabaseError> {
    conn.prepare_cached(
        "SELECT DISTINCT user_id FROM user_keys WHERE purpose = 'kem' AND (key_id = ?1
           OR key_id IN (SELECT recipient_key_id FROM group_key_access
                         WHERE group_key_id = ?1)) ORDER BY user_id",
    )
    .and_then(|mut stmt| stmt.query_map([key], |r| r.get(0))?.collect())
    .map_err(|e| {
        tracing::error!("readers of {key:?} failed: {e}");
        DatabaseError::classified(&e, DatabaseError::RecallError)
    })
}

/// A user's grant of a blob's key, under whichever of their keys it was
/// sealed to, newest first, or else a group's they were granted. None = the
/// user cannot read the blob.
pub fn blob_access(
    conn: &Connection,
    blob_id: &CustomUUID,
    user_id: i32,
) -> Result<Option<hopnet_storage::BlobAccess>, DatabaseError> {
    let mut keys = kem_key_ids(conn, user_id)?;
    let groups = hopnet_storage::groups::granted_ids(conn, &keys)
        .map_err(|e| DatabaseError::of_storage(e, DatabaseError::RecallError))?;
    keys.extend(groups);
    for key in keys {
        let access = hopnet_storage::store::get_blob_access(conn, blob_id, &key)
            .map_err(|_| DatabaseError::RecallError)?;
        if access.is_some() {
            return Ok(access);
        }
    }
    Ok(None)
}

/// The host's `user_keys` table for a test database that stubs host tables.
/// The real one comes from the identity chain.
#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    use super::*;

    /// Create the table.
    pub fn create_table(conn: &Connection) {
        conn.execute_batch(
            "CREATE TABLE user_keys (
                user_id INTEGER NOT NULL, generation INTEGER NOT NULL, purpose TEXT NOT NULL,
                key_id BLOB NOT NULL, public_key BLOB NOT NULL, revoked_height INTEGER,
                PRIMARY KEY (user_id, generation, purpose));",
        )
        .unwrap();
    }

    /// Test user `user_id`'s generation-0 key: `[user_id; 32]`.
    pub fn test_kem_key(user_id: i32) -> PublicKeyBundle {
        PublicKeyBundle::x25519_v1([user_id as u8; 32])
    }

    /// Give `user_id` one more `kem` key (and a placeholder `sig` key).
    pub fn add_kem_key(conn: &Connection, user_id: i32, generation: u32, kem: &PublicKeyBundle) {
        let sig = PublicKeyBundle::ed25519_v1([user_id as u8; 32]);
        insert_generation(conn, user_id, generation, &sig, kem).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{add_kem_key, create_table};
    use super::*;

    fn key(byte: u8) -> PublicKeyBundle {
        PublicKeyBundle::x25519_v1([byte; 32])
    }

    fn conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        create_table(&conn);
        conn.execute_batch(
            "CREATE TABLE blob_access (blob_id TEXT, recipient_key_id BLOB, grant BLOB,
                                       PRIMARY KEY (blob_id, recipient_key_id));
             CREATE TABLE group_key_access (group_key_id BLOB, recipient_key_id BLOB, grant BLOB,
                                            PRIMARY KEY (group_key_id, recipient_key_id));",
        )
        .unwrap();
        conn
    }

    // Should: seal to the newest key, and accept grants to every live one.
    // Should not: accept a revoked key, or another user's.
    #[test]
    fn newest_key_seals_and_every_live_key_reads() {
        let conn = conn();
        for (generation, byte) in [(0, 1), (1, 2), (2, 3)] {
            add_kem_key(&conn, 7, generation, &key(byte));
        }
        add_kem_key(&conn, 8, 0, &key(9));
        conn.execute(
            "UPDATE user_keys SET revoked_height = 5 WHERE user_id = 7 AND generation = 0",
            [],
        )
        .unwrap();

        assert_eq!(kem_key(&conn, 7).unwrap(), Some(key(3)));
        assert_eq!(
            kem_key_ids(&conn, 7).unwrap(),
            [key(3).key_id(), key(2).key_id()]
        );
        assert!(holds_kem_key(&conn, 7, &key(2).key_id()).unwrap());
        assert!(!holds_kem_key(&conn, 7, &key(1).key_id()).unwrap());
        assert!(!holds_kem_key(&conn, 7, &key(9).key_id()).unwrap());
        assert_eq!(kem_key(&conn, 99).unwrap(), None);
    }

    // Should: find a blob grant sealed to an older key, and prefer the
    // newest key's when there are several; or one to a group they hold a key of,
    // whose readers they then are.
    #[test]
    fn blob_access_is_found_under_any_generation() {
        let conn = conn();
        add_kem_key(&conn, 7, 0, &key(1));
        add_kem_key(&conn, 7, 1, &key(2));
        let blob = CustomUUID::new(None);
        let grant_to = |byte: u8| {
            let grant =
                hopnet_crypto::Grant::from_x25519_v1(&[byte; 32], &[0; 32], &[0; 48]).unwrap();
            conn.execute(
                "INSERT INTO blob_access VALUES (?1, ?2, ?3)",
                params![blob, grant.recipient(), grant],
            )
            .unwrap();
        };
        let found = || blob_access(&conn, &blob, 7).unwrap().map(|a| a.recipient());

        assert_eq!(found(), None);
        grant_to(1);
        assert_eq!(found(), Some(key(1).key_id()));
        grant_to(2);
        assert_eq!(found(), Some(key(2).key_id()));
        assert!(blob_access(&conn, &blob, 8).unwrap().is_none());

        add_kem_key(&conn, 8, 0, &key(8));
        grant_to(9);
        assert!(blob_access(&conn, &blob, 8).unwrap().is_none());
        conn.execute(
            "INSERT INTO group_key_access VALUES (?1, ?2, X'00')",
            [key(9).key_id(), key(8).key_id()],
        )
        .unwrap();
        let through_group = blob_access(&conn, &blob, 8).unwrap().unwrap();
        assert_eq!(through_group.recipient(), key(9).key_id());
        assert_eq!(readers_of(&conn, &key(9).key_id()).unwrap(), [8]);
        assert_eq!(readers_of(&conn, &key(1).key_id()).unwrap(), [7]);
    }
}
