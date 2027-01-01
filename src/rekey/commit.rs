//! Commitments to post-quantum keys (RFC-028 Phase 4b): `commit_pq_keys`,
//! and who brings it.
//!
//! Users and nodes record the hash of the keys they will sign with, while an
//! Ed25519 signature still proves whose they are. A user's is brought by their
//! re-key worker, a node's by its upgrade tick.

use hopnet_crypto::{KeyCommitment, Suite, UserCustody, node_key_commitment};
use hopnet_projection::user_keys;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::AppState;
use crate::db::DatabaseError;
use crate::db::commitments::{self, Subject};
use crate::handlers::{HandlerCtx, HandlerResult, TransactionHandler, TxMeta};

pub const COMMIT_PQ_KEYS: &str = "commit_pq_keys";

/// Whose keys: the user's who signed the transaction, or the node's. Which
/// one is never in the payload.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitSubject {
    User,
    Node,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct CommitPqKeysPayload {
    pub subject: CommitSubject,
    /// Of the key the transaction is signed with.
    pub generation: u32,
    pub commitment: KeyCommitment,
}

/// Whether the transaction is signed with the newest key of `user_id`, and
/// that is of `generation`, which has post-quantum keys to commit to.
///
/// An older key signs other transactions until it retires, but not this one:
/// its root may have leaked, which is why people change their passphrase, and
/// a commitment cannot be corrected.
fn may_commit(
    conn: &Connection,
    user_id: i32,
    generation: u32,
    tx: &TxMeta<'_>,
) -> Result<bool, DatabaseError> {
    let Some(newest) = user_keys::newest_sig_key(conn, user_id)? else {
        return Ok(false);
    };
    let kem = user_keys::kem_keys(conn, user_id)?;
    Ok(generation > 0
        && newest.generation == generation
        && tx.user_key == Some(newest.key_id)
        && kem.first().is_some_and(|key| {
            key.generation == generation && key.public_key.suite() == Suite::XWing768V1
        }))
}

/// Nobody can check what a commitment stands for before its keys are shown. A
/// wrong one costs its own subject only.
pub struct CommitPqKeysHandler;

impl TransactionHandler for CommitPqKeysHandler {
    fn name(&self) -> &'static str {
        COMMIT_PQ_KEYS
    }

    fn process(
        &self,
        tx: &TxMeta<'_>,
        _execute: bool,
        ctx: &HandlerCtx<'_>,
        db_tx: &rusqlite::Transaction<'_>,
    ) -> HandlerResult {
        let (payload, _) = bincode::serde::decode_from_slice::<CommitPqKeysPayload, _>(
            tx.payload,
            bincode::config::standard(),
        )
        .map_err(|_| DatabaseError::InvalidPayload)?;
        if !payload.commitment.is_post_quantum() {
            return Err(DatabaseError::InvalidPayload);
        }
        let generation = payload.generation;
        let (subject, allowed) = match (payload.subject, tx.user_id) {
            (CommitSubject::User, Some(user_id)) => (
                Subject::User(user_id),
                may_commit(db_tx, user_id, generation, tx)?,
            ),
            (CommitSubject::Node, None) => (
                Subject::Node(tx.submitter_node),
                commitments::node_generation(db_tx, tx.submitter_node)? == Some(generation),
            ),
            _ => return Err(DatabaseError::AuthorizationError),
        };
        if !allowed {
            return Err(DatabaseError::AuthorizationError);
        }
        match commitments::get(db_tx, subject, generation)? {
            // Another session of the user's was first.
            Some(recorded) if recorded == payload.commitment => Ok(()),
            Some(_) => Err(DatabaseError::ConflictError),
            None => {
                commitments::insert(db_tx, subject, generation, &payload.commitment, ctx.height)
            }
        }
    }
}

inventory::submit! {
    &CommitPqKeysHandler as &dyn TransactionHandler
}

/// What is left to do about one subject's commitment.
#[derive(Debug, PartialEq)]
pub(super) enum Step {
    /// Recorded, or there is nothing to commit to.
    Done,
    Submit(CommitPqKeysPayload),
}

/// Compare what is recorded for `subject` with its own commitment.
fn step(
    conn: &Connection,
    subject: Subject,
    generation: u32,
    own: KeyCommitment,
) -> Result<Step, DatabaseError> {
    match commitments::get(conn, subject, generation)? {
        None => Ok(Step::Submit(CommitPqKeysPayload {
            subject: match subject {
                Subject::User(_) => CommitSubject::User,
                Subject::Node(_) => CommitSubject::Node,
            },
            generation,
            commitment: own,
        })),
        Some(recorded) => {
            if recorded != own {
                // Somebody else held the key, and was first. Only new keys help:
                // another passphrase, or registering the node again.
                tracing::error!(
                    "{subject:?} generation {generation} has a commitment to keys that are not its own"
                );
            }
            Ok(Step::Done)
        }
    }
}

/// What is left to do for a user's newest generation.
pub(super) fn user_step(
    conn: &Connection,
    user_id: i32,
    custody: &UserCustody,
) -> Result<Step, DatabaseError> {
    match custody.key_commitment() {
        Some(own) => step(conn, Subject::User(user_id), custody.generation(), own),
        None => Ok(Step::Done),
    }
}

/// What is left to do for a node, whose signing key is `seed`. None = it is
/// not registered yet.
fn node_step(
    conn: &Connection,
    node_id: i32,
    seed: &[u8; 32],
) -> Result<Option<Step>, DatabaseError> {
    commitments::node_generation(conn, node_id)?
        .map(|generation| {
            step(
                conn,
                Subject::Node(node_id),
                generation,
                node_key_commitment(seed),
            )
        })
        .transpose()
}

/// Record this node's commitment if it is missing. True = nothing is left to
/// do; otherwise the caller tries again later.
pub async fn commit_node_keys(app_state: &AppState) -> bool {
    let Ok(node_id) = app_state.get_node_id() else {
        return false;
    };
    let seed = zeroize::Zeroizing::new(app_state.private_key.0.to_bytes());
    let found = super::blocking(app_state, move |conn| node_step(conn, node_id, &seed)).await;
    let payload = match found {
        Ok(Some(Step::Done)) => return true,
        Ok(Some(Step::Submit(payload))) => payload,
        Ok(None) => return false,
        Err(e) => {
            tracing::debug!("node key commitment: {e}");
            return false;
        }
    };
    let Ok(bytes) = bincode::serde::encode_to_vec(&payload, bincode::config::standard()) else {
        return false;
    };
    let Ok(tx) = crate::consensus::dispatch::create_signed_transaction(
        app_state,
        COMMIT_PQ_KEYS.to_string(),
        bytes,
    ) else {
        return false;
    };
    match app_state.consensus_queue.submit(tx).await {
        Ok(_) => {
            tracing::info!("committed to this node's post-quantum keys");
            true
        }
        Err(e) => {
            tracing::debug!("node key commitment not accepted yet: {e:?}");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hopnet_crypto::{Custody, KeyId};
    use hopnet_projection::{NullNotifier, NullScheduler};

    use crate::db::roots::tests::{IDENTITY, insert_user, rotate, rotated_custody};

    const NODE: i32 = 1;
    const NODE_SEED: [u8; 32] = [5; 32];

    fn database() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        crate::db::chains::install(&conn).unwrap();
        conn
    }

    /// Decide `payload` at height 10, as a user (with the key that signed) or
    /// as the node itself.
    fn commit(
        conn: &mut Connection,
        user: Option<(i32, KeyId)>,
        payload: &CommitPqKeysPayload,
    ) -> HandlerResult {
        let bytes = bincode::serde::encode_to_vec(payload, bincode::config::standard()).unwrap();
        let meta = TxMeta {
            function: COMMIT_PQ_KEYS,
            payload: &bytes,
            submitter_node: NODE,
            user_id: user.map(|(id, _)| id),
            user_key: user.map(|(_, key)| key),
        };
        let ctx = HandlerCtx {
            fragments_dir: "",
            node_id: Some(NODE),
            height: 10,
            notifier: &NullNotifier,
            work: &NullScheduler,
        };
        let tx = conn.transaction().unwrap();
        CommitPqKeysHandler.process(&meta, true, &ctx, &tx)?;
        tx.commit().unwrap();
        Ok(())
    }

    /// A user who changed their passphrase once.
    fn rotated_user(conn: &mut Connection) -> (i32, UserCustody) {
        let user = insert_user(conn, &UserCustody::from_keychain(&IDENTITY));
        rotate(conn, user);
        (user, rotated_custody())
    }

    fn register_node(conn: &Connection, owner: i32) {
        let key = ed25519_dalek::SigningKey::from_bytes(&NODE_SEED).verifying_key();
        crate::db::nodes::insert_node_row(conn, NODE, "thor", owner, &crate::types::PubKey(key))
            .unwrap();
    }

    fn to_submit(step: Step) -> CommitPqKeysPayload {
        match step {
            Step::Submit(payload) => payload,
            Step::Done => panic!("nothing to submit"),
        }
    }

    fn recorded(conn: &Connection) -> Vec<(String, i32, u32, KeyCommitment, i64)> {
        conn.prepare("SELECT * FROM key_commitments")
            .unwrap()
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    // Impact: the switch to post-quantum signatures will trust these to tell
    // whose a key is, if they are old enough.
    // Should: have a user who changed their passphrase commit once, recorded
    // with its height, and list them as missing until then.
    // Should: take the same commitment again without a change.
    #[test]
    fn a_user_commits_once() {
        let mut conn = database();
        let (user, custody) = rotated_user(&mut conn);
        assert_eq!(commitments::uncommitted_users(&conn).unwrap(), ["u"]);

        let payload = to_submit(user_step(&conn, user, &custody).unwrap());
        let signer = Some((user, custody.sig_key().key_id()));
        assert_eq!(commit(&mut conn, signer, &payload), Ok(()));
        assert_eq!(commit(&mut conn, signer, &payload), Ok(()));

        assert_eq!(user_step(&conn, user, &custody).unwrap(), Step::Done);
        assert!(commitments::uncommitted_users(&conn).unwrap().is_empty());
        let own = custody.key_commitment().unwrap();
        assert_eq!(recorded(&conn), [("user".to_string(), user, 1, own, 10)]);
    }

    // Should: have a registered node commit once, and list it as missing until
    // then.
    // Should not: have one commit before it is registered.
    #[test]
    fn a_node_commits_once() {
        let mut conn = database();
        assert_eq!(node_step(&conn, NODE, &NODE_SEED).unwrap(), None);
        let (owner, _) = rotated_user(&mut conn);
        register_node(&conn, owner);
        assert_eq!(commitments::uncommitted_nodes(&conn).unwrap(), ["thor"]);

        let payload = to_submit(node_step(&conn, NODE, &NODE_SEED).unwrap().unwrap());
        assert_eq!(commit(&mut conn, None, &payload), Ok(()));
        assert_eq!(commit(&mut conn, None, &payload), Ok(()));

        let next = node_step(&conn, NODE, &NODE_SEED).unwrap();
        assert_eq!(next, Some(Step::Done));
        assert!(commitments::uncommitted_nodes(&conn).unwrap().is_empty());
        let own = node_key_commitment(&NODE_SEED);
        assert_eq!(recorded(&conn), [("node".to_string(), NODE, 0, own, 10)]);
    }

    // Should not: have a user commit who has never changed their passphrase.
    #[test]
    fn a_first_generation_has_nothing_to_commit() {
        let mut conn = database();
        let identity = UserCustody::from_keychain(&IDENTITY);
        let user = insert_user(&mut conn, &identity);
        assert_eq!(user_step(&conn, user, &identity).unwrap(), Step::Done);
    }

    // Impact: an older key still signs until its generation retires. If its
    // root leaked, whoever has it must not get to name the user's future keys.
    // Should not: take a user's commitment signed with an older key of theirs,
    // or with one the transaction does not name.
    #[test]
    fn only_the_newest_key_commits() {
        let mut conn = database();
        let (user, custody) = rotated_user(&mut conn);
        let payload = to_submit(user_step(&conn, user, &custody).unwrap());
        let refused = Err(DatabaseError::AuthorizationError);

        let old = UserCustody::from_keychain(&IDENTITY).sig_key().key_id();
        assert_eq!(commit(&mut conn, Some((user, old)), &payload), refused);
        let bytes = bincode::serde::encode_to_vec(&payload, bincode::config::standard()).unwrap();
        let meta = TxMeta {
            function: COMMIT_PQ_KEYS,
            payload: &bytes,
            submitter_node: NODE,
            user_id: Some(user),
            user_key: None,
        };
        assert!(!may_commit(&conn, user, 1, &meta).unwrap());
        assert!(recorded(&conn).is_empty());
    }

    // Should not: take a commitment for a generation that is not the newest,
    // for the first one, from a node for its user or from a user for their
    // node, from an unknown node, or one that names a classical suite.
    #[test]
    fn commitments_out_of_place_are_refused() {
        let mut conn = database();
        let (user, custody) = rotated_user(&mut conn);
        let own = to_submit(user_step(&conn, user, &custody).unwrap());
        let signer = Some((user, custody.sig_key().key_id()));
        let refused = Err(DatabaseError::AuthorizationError);
        let node = CommitPqKeysPayload {
            subject: CommitSubject::Node,
            generation: 0,
            commitment: node_key_commitment(&NODE_SEED),
        };
        assert_eq!(commit(&mut conn, None, &node), refused);
        register_node(&conn, user);

        for generation in [0, 2] {
            let payload = CommitPqKeysPayload {
                generation,
                ..own.clone()
            };
            assert_eq!(commit(&mut conn, signer, &payload), refused);
        }
        let later = CommitPqKeysPayload {
            generation: 1,
            ..node.clone()
        };
        assert_eq!(commit(&mut conn, None, &later), refused);
        assert_eq!(commit(&mut conn, None, &own), refused);
        assert_eq!(commit(&mut conn, signer, &node), refused);

        let mut classical = own.commitment.to_bytes();
        classical[..4].copy_from_slice(&[0, 1, 0, 0]);
        let payload = CommitPqKeysPayload {
            commitment: KeyCommitment::from_bytes(&classical).unwrap(),
            ..own
        };
        let invalid = Err(DatabaseError::InvalidPayload);
        assert_eq!(commit(&mut conn, signer, &payload), invalid);
        assert!(recorded(&conn).is_empty());
    }

    // Impact: a commitment that could be replaced could be replaced by whoever
    // forges the signature later.
    // Should not: change a recorded commitment, or keep trying to when it is
    // not to the subject's own keys.
    #[test]
    fn a_recorded_commitment_stays() {
        let mut conn = database();
        let (user, custody) = rotated_user(&mut conn);
        let signer = Some((user, custody.sig_key().key_id()));
        let own = to_submit(user_step(&conn, user, &custody).unwrap());
        let foreign = CommitPqKeysPayload {
            commitment: node_key_commitment(&[9; 32]),
            ..own.clone()
        };
        assert_eq!(commit(&mut conn, signer, &foreign), Ok(()));
        let conflict = Err(DatabaseError::ConflictError);
        assert_eq!(commit(&mut conn, signer, &own), conflict);
        assert_eq!(recorded(&conn)[0].3, foreign.commitment);
        assert_eq!(user_step(&conn, user, &custody).unwrap(), Step::Done);
    }

    // Should: ask for a new commitment after the next passphrase change, and
    // keep the earlier one.
    #[test]
    fn a_new_generation_commits_again() {
        let mut conn = database();
        let (user, custody) = rotated_user(&mut conn);
        let first = to_submit(user_step(&conn, user, &custody).unwrap());
        let signer = Some((user, custody.sig_key().key_id()));
        assert_eq!(commit(&mut conn, signer, &first), Ok(()));

        let next = custody.rotate("newer words").unwrap().custody;
        user_keys::insert_generation(&conn, user, 2, &next.sig_key(), &next.kem_key()).unwrap();
        assert_eq!(commitments::uncommitted_users(&conn).unwrap(), ["u"]);
        let second = to_submit(user_step(&conn, user, &next).unwrap());
        assert_eq!(second.generation, 2);
        let signer = Some((user, next.sig_key().key_id()));
        assert_eq!(commit(&mut conn, signer, &second), Ok(()));
        assert_eq!(recorded(&conn).len(), 2);
    }

    // Impact: every validator decodes this; a changed shape splits a mesh
    // whose nodes were built apart.
    // Should: encode whose keys, the generation, then the commitment with its
    // suites.
    #[test]
    fn payload_golden_bytes() {
        let commitment = [&[0, 3, 0, 2][..], &[0x77; 32]].concat();
        let encode = |subject, generation| {
            let payload = CommitPqKeysPayload {
                subject,
                generation,
                commitment: KeyCommitment::from_bytes(&commitment).unwrap(),
            };
            hex::encode(
                bincode::serde::encode_to_vec(&payload, bincode::config::standard()).unwrap(),
            )
        };
        let tail = format!("2400030002{}", "77".repeat(32));
        assert_eq!(encode(CommitSubject::User, 1), format!("0001{tail}"));
        assert_eq!(encode(CommitSubject::Node, 0), format!("0100{tail}"));
    }
}
