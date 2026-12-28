//! A user's stored root generations (`user_roots`, RFC-028 §Root
//! Generations): what unlocks their newest root into a custody.

use hopnet_common::height::height_to_db;
use hopnet_crypto::{CryptoError, PublicKeyBundle, Root, RootRecord, UserCustody};
use hopnet_projection::user_keys;
use rusqlite::{Connection, params};

use super::DatabaseError;
use crate::types::User;

fn recall(user_id: i32, e: &rusqlite::Error) -> DatabaseError {
    tracing::error!("roots of user {user_id} failed: {e}");
    DatabaseError::classified(e, DatabaseError::RecallError)
}

/// The newest generation of a user's root; 0 for one who never rotated.
pub fn newest_generation(conn: &Connection, user_id: i32) -> Result<u32, DatabaseError> {
    conn.prepare_cached("SELECT COALESCE(MAX(generation), 0) FROM user_roots WHERE user_id = ?1")
        .and_then(|mut stmt| stmt.query_row([user_id], |r| r.get(0)))
        .map_err(|e| recall(user_id, &e))
}

/// Every record of a user's generations from 1 up, for
/// [`UserCustody::unlock`].
pub fn records(conn: &Connection, user_id: i32) -> Result<Vec<RootRecord>, DatabaseError> {
    conn.prepare_cached(
        "SELECT r.generation, r.carried, r.previous_root, k.public_key FROM user_roots r
         JOIN user_keys k ON k.user_id = r.user_id AND k.generation = r.generation
                         AND k.purpose = 'kem'
         WHERE r.user_id = ?1 ORDER BY r.generation",
    )
    .and_then(|mut stmt| {
        stmt.query_map([user_id], |r| {
            let kem: PublicKeyBundle = r.get(3)?;
            Ok(RootRecord {
                generation: r.get(0)?,
                kem: kem.suite().kem().ok_or(rusqlite::Error::InvalidQuery)?,
                carried: r.get(1)?,
                previous_root: r.get(2)?,
            })
        })?
        .collect()
    })
    .map_err(|e| recall(user_id, &e))
}

/// Store a generation a rotation minted: its root and keys, and the end of
/// the passphrase wrap it replaces. The older root stays reachable through
/// the new one until its generation retires.
pub fn insert_generation(
    tx: &rusqlite::Transaction,
    user_id: i32,
    passphrase_wrap: &[u8],
    record: &RootRecord,
    sig: &PublicKeyBundle,
    kem: &PublicKeyBundle,
    height: u64,
) -> Result<(), DatabaseError> {
    let failed = |e: rusqlite::Error| {
        tracing::error!("new root of user {user_id} failed: {e}");
        DatabaseError::classified(&e, DatabaseError::InsertError)
    };
    tx.execute(
        "INSERT INTO user_roots
             (user_id, generation, passphrase_wrap, carried, previous_root, created_height)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            user_id,
            record.generation,
            passphrase_wrap,
            record.carried,
            record.previous_root,
            height_to_db(height)
        ],
    )
    .map_err(failed)?;
    if record.generation == 1 {
        // Generation 0's wrap lives in the user row, whose columns are
        // NOT NULL.
        tx.execute(
            "UPDATE users SET encrypted_privkey = X'', key_salt = X'' WHERE user_id = ?1",
            [user_id],
        )
        .map_err(failed)?;
    }
    tx.execute(
        "UPDATE user_roots SET passphrase_wrap = NULL WHERE user_id = ?1 AND generation < ?2",
        params![user_id, record.generation],
    )
    .map_err(failed)?;
    user_keys::insert_generation(tx, user_id, record.generation, sig, kem)
}

/// Retire a superseded generation: its keys end, and the newer root stops
/// opening it. Its caller has checked that nothing is sealed to it.
pub fn retire_generation(
    tx: &rusqlite::Transaction,
    user_id: i32,
    generation: u32,
    height: u64,
) -> Result<(), DatabaseError> {
    user_keys::revoke_generation(tx, user_id, generation, height)?;
    tx.execute(
        "UPDATE user_roots SET previous_root = NULL WHERE user_id = ?1 AND generation = ?2",
        params![user_id, generation + 1],
    )
    .map(|_| ())
    .map_err(|e| {
        tracing::error!("retiring root {generation} of user {user_id} failed: {e}");
        DatabaseError::classified(&e, DatabaseError::ProcessingError)
    })
}

/// The custody of a root this machine kept (the macOS keychain). None = the
/// passphrase changed since, and the root opens nothing newer.
pub fn unlock_kept_root(
    conn: &Connection,
    user_id: i32,
    root: Root,
) -> Result<Option<UserCustody>, DatabaseError> {
    if root.generation() != newest_generation(conn, user_id)? {
        return Ok(None);
    }
    UserCustody::unlock(root, &records(conn, user_id)?)
        .map(Some)
        .map_err(|e| {
            tracing::error!("kept root of user {user_id} does not unlock: {e}");
            DatabaseError::RecallError
        })
}

/// Everything a passphrase unlocks a user from.
pub struct PassphraseUnlock {
    /// Generation 0's wrap: `users.encrypted_privkey` and `users.key_salt`.
    identity: (Vec<u8>, Vec<u8>),
    /// The newest later generation and its wrap.
    newest: Option<(u32, Vec<u8>)>,
    records: Vec<RootRecord>,
}

impl PassphraseUnlock {
    pub fn load(conn: &Connection, user: &User) -> Result<Self, DatabaseError> {
        let newest = match newest_generation(conn, user.user_id)? {
            0 => None,
            generation => Some(
                conn.query_row(
                    "SELECT generation, passphrase_wrap FROM user_roots
                     WHERE user_id = ?1 AND generation = ?2",
                    params![user.user_id, generation],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .map_err(|e| recall(user.user_id, &e))?,
            ),
        };
        Ok(PassphraseUnlock {
            identity: (user.encrypted_privkey.clone(), user.key_salt.clone()),
            newest,
            records: records(conn, user.user_id)?,
        })
    }

    /// Unlock the user's custody. Slow by design (Argon2id): run it on a
    /// blocking thread.
    pub fn open(&self, passphrase: &str) -> Result<UserCustody, CryptoError> {
        let root = match &self.newest {
            Some((generation, wrap)) => Root::from_passphrase(*generation, wrap, passphrase)?,
            None => Root::from_identity_passphrase(&self.identity.0, &self.identity.1, passphrase)?,
        };
        UserCustody::unlock(root, &self.records)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::LazyLock;

    use hopnet_crypto::{Custody, NewGeneration};

    use super::*;
    use crate::consensus::tests::{MockNetwork, create_test_app_state};

    /// The secret of generation 0 of [`ROTATED`].
    pub(crate) const IDENTITY: [u8; 32] = [7; 32];

    /// One rotation, shared: minting it costs a full Argon2 pass.
    pub(crate) static ROTATED: LazyLock<NewGeneration> = LazyLock::new(|| {
        UserCustody::from_keychain(&IDENTITY)
            .rotate("new words")
            .unwrap()
    });

    /// `ROTATED`'s custody, unlocked afresh.
    pub(crate) fn rotated_custody() -> UserCustody {
        let root = Root::from_keychain(1, &ROTATED.custody.keychain_secret());
        UserCustody::unlock(root, std::slice::from_ref(&ROTATED.record)).unwrap()
    }

    /// Rotate `user_id` to [`ROTATED`].
    pub(crate) fn rotate(conn: &mut Connection, user_id: i32) {
        let tx = conn.transaction().unwrap();
        insert_generation(
            &tx,
            user_id,
            &ROTATED.passphrase_wrap,
            &ROTATED.record,
            &ROTATED.custody.sig_key(),
            &ROTATED.custody.kem_key(),
            9,
        )
        .unwrap();
        tx.commit().unwrap();
    }

    /// Insert `custody`'s user the way a transaction does; returns their id.
    pub(crate) fn insert_user(conn: &mut Connection, custody: &UserCustody) -> i32 {
        let (pubkey, x25519) = crate::auth::user_public_keys(custody).unwrap();
        let user = User::new(0, "u".into(), pubkey, x25519, vec![1; 60], vec![2; 16]);
        let tx = conn.transaction().unwrap();
        tx.execute(
            "INSERT OR IGNORE INTO sequences (name, next_id) VALUES ('users', 5)",
            [],
        )
        .unwrap();
        let id = crate::db::users::insert_user_tx(&tx, user).unwrap();
        tx.commit().unwrap();
        id
    }

    // Impact: after a rotation the new passphrase is the only way in, on
    // every node, from stored rows alone.
    // Should: unlock the newest generation, still holding the older keys.
    // Should not: unlock with another passphrase, or keep the replaced
    // passphrase wrap.
    #[test]
    fn the_new_passphrase_unlocks_every_generation() {
        let state = create_test_app_state();
        let mut conn = state.db_pool.get().unwrap();
        let identity = UserCustody::from_keychain(&IDENTITY);
        let id = insert_user(&mut conn, &identity);
        assert_eq!(newest_generation(&conn, id).unwrap(), 0);
        rotate(&mut conn, id);
        assert_eq!(newest_generation(&conn, id).unwrap(), 1);

        let user = crate::db::users::get_user_by_userid_conn(&conn, id)
            .unwrap()
            .unwrap();
        assert!(user.encrypted_privkey.is_empty() && user.key_salt.is_empty());
        let unlock = PassphraseUnlock::load(&conn, &user).unwrap();
        assert!(unlock.open("old words").is_err());
        let custody = unlock.open("new words").unwrap();
        assert_eq!(custody.generation(), 1);
        assert_eq!(
            custody.key_ids(),
            user_keys::kem_key_ids(&conn, id).unwrap()
        );
        assert!(custody.key_ids().contains(&identity.kem_key().key_id()));
    }

    // Impact: work signed just before a rotation may be decided after it,
    // and every validator must judge it the same way.
    // Should: accept signatures of the old key and of the new one.
    // Should not: accept a revoked key's.
    #[test]
    fn signatures_verify_under_every_live_key() {
        use crate::consensus::malachite::app::TxVerifier;

        let network = MockNetwork::setup_with_validators(1);
        let node = &network.nodes[0];
        let mut conn = node.app_state.db_pool.get().unwrap();
        let identity = UserCustody::from_keychain(&IDENTITY);
        let id = insert_user(&mut conn, &identity);
        let signed_by = |custody: &UserCustody| {
            crate::consensus::types::Transaction::new_with_user(
                &node.chain_id(),
                "test".into(),
                vec![],
                node.node_id,
                &node.signing_key,
                id,
                custody,
            )
            .unwrap()
        };
        let (old, new) = (signed_by(&identity), signed_by(&rotated_custody()));
        let accepted = |conn: &Connection| {
            let verifier = TxVerifier::for_new_work(conn).unwrap();
            [&old, &new].map(|tx| verifier.check_new(tx).is_ok())
        };

        assert_eq!(accepted(&conn), [true, false]);
        rotate(&mut conn, id);
        assert_eq!(accepted(&conn), [true, true]);
        conn.execute(
            "UPDATE user_keys SET revoked_height = 10 WHERE user_id = ?1 AND generation = 0",
            [id],
        )
        .unwrap();
        assert_eq!(accepted(&conn), [false, true]);
    }

    // Impact: the Mac app signs its owner in from the root it kept; with an
    // outdated one it would run on keys that open nothing new.
    // Should: unlock from the newest root, with the older keys.
    // Should not: unlock from one the passphrase change replaced.
    #[test]
    fn a_kept_root_unlocks_until_the_passphrase_changes() {
        let state = create_test_app_state();
        let mut conn = state.db_pool.get().unwrap();
        let id = insert_user(&mut conn, &UserCustody::from_keychain(&IDENTITY));
        let old = || Root::from_keychain(0, &IDENTITY);
        let unlocked = |conn: &Connection, root| {
            unlock_kept_root(conn, id, root)
                .unwrap()
                .map(|custody| custody.key_ids().len())
        };
        assert_eq!(unlocked(&conn, old()), Some(1));

        rotate(&mut conn, id);
        assert_eq!(unlocked(&conn, old()), None);
        let new = Root::from_keychain(1, &ROTATED.custody.keychain_secret());
        assert_eq!(unlocked(&conn, new), Some(2));
    }
}
