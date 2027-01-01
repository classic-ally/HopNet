//! The transactions that change keys: `create_root_generation` starts a new
//! generation of a user's root, `grant_rewrap` moves grants from a key to a
//! newer one of the same holder, and `retire_root_generation` ends a
//! generation nothing is sealed to any more. `mesh_rotate_key` replaces the
//! mesh's own key by a stronger one.

use hopnet_crypto::{
    Custody, Grant, KemSuite, KeyId, NewGeneration, PublicKeyBundle, RootRecord, Suite,
};
use hopnet_projection::{rekey, user_keys};
use hopnet_storage::groups;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::db::{DatabaseError, roots};
use crate::handlers::{HandlerCtx, HandlerResult, TransactionHandler, TxMeta};

pub const TX_FUNCTIONS: &[&str] = &[
    super::commit::COMMIT_PQ_KEYS,
    "create_root_generation",
    "grant_rewrap",
    "mesh_rotate_key",
    "retire_root_generation",
];

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct GrantRewrapPayload {
    /// The [`rekey::GrantHolder`] the rows are in.
    pub holder: String,
    pub from: KeyId,
    pub to: KeyId,
    pub rows: Vec<RewrappedRow>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct RewrappedRow {
    pub row: Vec<u8>,
    /// [`Grant::digest`] of the grant this one was made from. The row may hold
    /// another by the time the transaction is decided, of another key.
    pub was: [u8; 32],
    pub grant: Grant,
}

/// Whether `user_id` may move grants from `from` to `to`: both are keys of
/// theirs, or of one group they hold the newer key of, and `to` is the newer,
/// of no weaker suite, and still sealed to.
///
/// Nobody can check that the new grant holds the key the old one did. For a
/// user's own rows they hurt only themselves; a group's members are trusted
/// with its rows.
fn may_move(
    conn: &Connection,
    user_id: i32,
    from: &KeyId,
    to: &KeyId,
) -> Result<bool, DatabaseError> {
    let keys = user_keys::kem_keys(conn, user_id)?;
    let own = |id: &KeyId| keys.iter().find(|k| k.public_key.key_id() == *id);
    if let (Some(from), Some(to)) = (own(from), own(to)) {
        return Ok(to.live
            && from.generation < to.generation
            && !is_weaker(&to.public_key, &from.public_key));
    }

    let recall = |e| DatabaseError::of_storage(e, DatabaseError::RecallError);
    let (Some(old), Some(new)) = (
        groups::key(conn, from).map_err(recall)?,
        groups::key(conn, to).map_err(recall)?,
    ) else {
        return Ok(false);
    };
    if old.group != new.group
        || old.generation >= new.generation
        || new.retired_height.is_some()
        || is_weaker(&new.public_key, &old.public_key)
    {
        return Ok(false);
    }
    let member = groups::grant_to(conn, to, &user_keys::kem_key_ids(conn, user_id)?);
    Ok(member.map_err(recall)?.is_some())
}

/// Whether `key` is of a weaker suite than `than` (RFC-028 I9).
fn is_weaker(key: &PublicKeyBundle, than: &PublicKeyBundle) -> bool {
    key.suite().kem() < than.suite().kem()
}

pub struct GrantRewrapHandler;

impl TransactionHandler for GrantRewrapHandler {
    fn name(&self) -> &'static str {
        "grant_rewrap"
    }

    fn process(
        &self,
        tx: &TxMeta<'_>,
        _execute: bool,
        _ctx: &HandlerCtx<'_>,
        db_tx: &rusqlite::Transaction<'_>,
    ) -> HandlerResult {
        let (payload, _) = bincode::serde::decode_from_slice::<GrantRewrapPayload, _>(
            tx.payload,
            bincode::config::standard(),
        )
        .map_err(|_| DatabaseError::InvalidPayload)?;
        let user_id = tx.user_id.ok_or(DatabaseError::AuthorizationError)?;
        let holder = rekey::holder(&payload.holder).ok_or(DatabaseError::InvalidPayload)?;
        if !may_move(db_tx, user_id, &payload.from, &payload.to)? {
            return Err(DatabaseError::AuthorizationError);
        }

        for new in &payload.rows {
            if new.grant.recipient() != payload.to {
                return Err(DatabaseError::InvalidPayload);
            }
            // Another session of the user's may have moved the row, or its
            // content may have been replaced or deleted. Nothing to do then.
            match holder.get(db_tx, &payload.from, &new.row)? {
                Some(old) if old.digest() == new.was => {
                    holder.replace(db_tx, &payload.from, &new.row, &new.grant)?
                }
                _ => {}
            }
        }
        Ok(())
    }
}

inventory::submit! {
    &GrantRewrapHandler as &dyn TransactionHandler
}

/// `create_root_generation`: a passphrase change. Everything secret in it is
/// sealed under the new root, or under the new passphrase.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct CreateRootGenerationPayload {
    pub generation: u32,
    pub passphrase_wrap: Vec<u8>,
    pub carried: Vec<u8>,
    pub previous_root: Vec<u8>,
    pub sig_key: PublicKeyBundle,
    pub kem_key: PublicKeyBundle,
}

impl CreateRootGenerationPayload {
    /// The transaction that stores `minted`. None = its record was changed:
    /// a generation just minted still reaches the one before it.
    pub fn of(minted: &NewGeneration) -> Option<Self> {
        Some(CreateRootGenerationPayload {
            generation: minted.record.generation,
            passphrase_wrap: minted.passphrase_wrap.clone(),
            carried: minted.record.carried.clone(),
            previous_root: minted.record.previous_root.clone()?,
            sig_key: minted.custody.sig_key(),
            kem_key: minted.custody.kem_key(),
        })
    }
}

/// Longest sealed value a generation stores; today's are 77 to 140 bytes.
const MAX_SEALED: usize = 1024;

/// Store the next generation of a user's root. Its KEM key is hybrid: nobody
/// goes back to one a quantum computer can break.
pub fn install_root_generation(
    db_tx: &rusqlite::Transaction<'_>,
    user_id: i32,
    payload: CreateRootGenerationPayload,
    height: u64,
) -> Result<(), DatabaseError> {
    // Of two rotations at once, the second was minted from a root that is
    // no longer the newest.
    let newest = roots::newest_generation(db_tx, user_id)?;
    if newest.checked_add(1) != Some(payload.generation) {
        return Err(DatabaseError::ConflictError);
    }
    let sealed = [
        &payload.passphrase_wrap,
        &payload.carried,
        &payload.previous_root,
    ];
    if sealed.iter().any(|s| s.is_empty() || s.len() > MAX_SEALED)
        || payload.sig_key.suite() != Suite::Ed25519V1
        || payload.kem_key.suite() != Suite::XWing768V1
    {
        return Err(DatabaseError::InvalidPayload);
    }
    for key in [&payload.sig_key, &payload.kem_key] {
        if user_keys::is_taken(db_tx, &key.key_id())? {
            return Err(DatabaseError::ConflictError);
        }
    }

    roots::insert_generation(
        db_tx,
        user_id,
        &payload.passphrase_wrap,
        &RootRecord {
            generation: payload.generation,
            kem: KemSuite::XWing768V1,
            carried: payload.carried,
            previous_root: Some(payload.previous_root),
        },
        &payload.sig_key,
        &payload.kem_key,
        height,
    )
}

pub struct CreateRootGenerationHandler;

impl TransactionHandler for CreateRootGenerationHandler {
    fn name(&self) -> &'static str {
        "create_root_generation"
    }

    fn process(
        &self,
        tx: &TxMeta<'_>,
        _execute: bool,
        ctx: &HandlerCtx<'_>,
        db_tx: &rusqlite::Transaction<'_>,
    ) -> HandlerResult {
        let (payload, _) = bincode::serde::decode_from_slice::<CreateRootGenerationPayload, _>(
            tx.payload,
            bincode::config::standard(),
        )
        .map_err(|_| DatabaseError::InvalidPayload)?;
        let user_id = tx.user_id.ok_or(DatabaseError::AuthorizationError)?;

        install_root_generation(db_tx, user_id, payload, ctx.height)
    }
}

inventory::submit! {
    &CreateRootGenerationHandler as &dyn TransactionHandler
}

/// `retire_root_generation`: nothing is sealed to a superseded generation any
/// more, so its keys end.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct RetireRootGenerationPayload {
    pub generation: u32,
}

/// The user's oldest live generation, if it is superseded and no grant
/// anywhere is sealed to it. Oldest first: a root is reached through the one
/// after it.
pub fn retirable_generation(conn: &Connection, user_id: i32) -> Result<Option<u32>, DatabaseError> {
    let keys = user_keys::kem_keys(conn, user_id)?;
    let Some((_newest, older)) = keys.split_first() else {
        return Ok(None);
    };
    let Some(oldest) = older.iter().rev().find(|key| key.live) else {
        return Ok(None);
    };
    let id = oldest.public_key.key_id();
    for holder in rekey::holders() {
        if holder.count(conn, &id)? > 0 {
            return Ok(None);
        }
    }
    Ok(Some(oldest.generation))
}

pub struct RetireRootGenerationHandler;

impl TransactionHandler for RetireRootGenerationHandler {
    fn name(&self) -> &'static str {
        "retire_root_generation"
    }

    fn process(
        &self,
        tx: &TxMeta<'_>,
        _execute: bool,
        ctx: &HandlerCtx<'_>,
        db_tx: &rusqlite::Transaction<'_>,
    ) -> HandlerResult {
        let (payload, _) = bincode::serde::decode_from_slice::<RetireRootGenerationPayload, _>(
            tx.payload,
            bincode::config::standard(),
        )
        .map_err(|_| DatabaseError::InvalidPayload)?;
        let user_id = tx.user_id.ok_or(DatabaseError::AuthorizationError)?;
        // Counted again here: a grant may have arrived since the worker looked.
        if retirable_generation(db_tx, user_id)? != Some(payload.generation) {
            return Err(DatabaseError::ValidationError);
        }
        roots::retire_generation(db_tx, user_id, payload.generation, ctx.height)
    }
}

inventory::submit! {
    &RetireRootGenerationHandler as &dyn TransactionHandler
}

/// `mesh_rotate_key`: the mesh's next group key (RFC-014), granted to every
/// user.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MeshRotateKeyPayload {
    pub generation: u32,
    pub public_key: PublicKeyBundle,
    pub grants: Vec<Grant>,
}

/// A mesh key that could be of a stronger suite: each user has a key that
/// could open one.
#[derive(Debug, PartialEq)]
pub struct WeakMeshKey {
    pub key: groups::GroupKey,
    /// The newest key of every user.
    pub users: Vec<PublicKeyBundle>,
}

/// The mesh's newest key, if it is one. None = it is as strong as it can be.
pub fn mesh_key_to_replace(conn: &Connection) -> Result<Option<WeakMeshKey>, DatabaseError> {
    let recall = |e| DatabaseError::of_storage(e, DatabaseError::RecallError);
    let mesh = groups::newest_key(conn, &groups::GroupRef::mesh()).map_err(recall)?;
    let Some(key) = mesh else {
        return Ok(None);
    };
    let users = user_keys::newest_kem_keys(conn)?;
    let weakest = KemSuite::weakest(&users);
    Ok((weakest > key.public_key.suite().kem()).then_some(WeakMeshKey { key, users }))
}

/// Any user may bring it, and the first wins. It can happen only where it
/// makes the key stronger, so nobody can keep replacing it.
pub struct MeshRotateKeyHandler;

impl TransactionHandler for MeshRotateKeyHandler {
    fn name(&self) -> &'static str {
        "mesh_rotate_key"
    }

    fn process(
        &self,
        tx: &TxMeta<'_>,
        _execute: bool,
        ctx: &HandlerCtx<'_>,
        db_tx: &rusqlite::Transaction<'_>,
    ) -> HandlerResult {
        let (payload, _) = bincode::serde::decode_from_slice::<MeshRotateKeyPayload, _>(
            tx.payload,
            bincode::config::standard(),
        )
        .map_err(|_| DatabaseError::InvalidPayload)?;
        tx.user_id.ok_or(DatabaseError::AuthorizationError)?;

        let WeakMeshKey { key: old, users } =
            mesh_key_to_replace(db_tx)?.ok_or(DatabaseError::ConflictError)?;
        let suite = KemSuite::weakest(&users);
        if old.generation.checked_add(1) != Some(payload.generation)
            || payload.public_key.suite().kem() != suite
            || payload.grants.len() != users.len()
        {
            return Err(DatabaseError::ConflictError);
        }
        // To each user's newest key: an older one is of a weaker suite, or is
        // about to go.
        for key in &users {
            let id = key.key_id();
            if !payload.grants.iter().any(|grant| grant.recipient() == id) {
                return Err(DatabaseError::ConflictError);
            }
        }
        let failed = |e| DatabaseError::of_storage(e, DatabaseError::InsertError);
        let id = payload.public_key.key_id();
        if user_keys::is_taken(db_tx, &id)? || groups::key(db_tx, &id).map_err(failed)?.is_some() {
            return Err(DatabaseError::ConflictError);
        }

        groups::retire_keys(db_tx, &old.group, ctx.height).map_err(failed)?;
        groups::insert_key(
            db_tx,
            &old.group,
            payload.generation,
            &payload.public_key,
            ctx.height,
        )
        .map_err(failed)?;
        for grant in payload.grants {
            let grant = hopnet_storage::GroupGrant {
                group_key: id,
                grant,
            };
            groups::insert_grant(db_tx, &grant).map_err(failed)?;
        }
        Ok(())
    }
}

inventory::submit! {
    &MeshRotateKeyHandler as &dyn TransactionHandler
}

#[cfg(test)]
mod golden {
    use super::*;

    // Impact: every validator decodes this; a changed shape splits a mesh
    // whose nodes were built apart.
    // Should: encode the holder's name, the two key ids, then each row's
    // name, the digest of the grant it replaces, and the new grant.
    #[test]
    fn grant_rewrap_payload_golden_bytes() {
        let grant = Grant::from_x25519_v1(&[0x44; 32], &[0x55; 32], &[0x66; 48]).unwrap();
        let payload = GrantRewrapPayload {
            holder: "blob".into(),
            from: KeyId::from_bytes([0x11; 32]),
            to: grant.recipient(),
            rows: vec![RewrappedRow {
                row: vec![0x22; 16],
                was: [0x33; 32],
                grant: grant.clone(),
            }],
        };
        let expected = [
            "04626c6f62".to_string(),
            format!("20{}", "11".repeat(32)),
            format!("20{}", hex::encode(grant.recipient().as_bytes())),
            format!("0110{}", "22".repeat(16)),
            "33".repeat(32),
            format!("72{}", hex::encode(grant.to_bytes())),
        ];
        let bytes = bincode::serde::encode_to_vec(&payload, bincode::config::standard()).unwrap();
        assert_eq!(hex::encode(bytes), expected.concat());
    }

    // Impact: as above.
    // Should: encode the generation, its three sealed values, then the
    // signing and the KEM key with their suites; and a retirement as the
    // generation alone.
    #[test]
    fn root_generation_payloads_golden_bytes() {
        let payload = CreateRootGenerationPayload {
            generation: 1,
            passphrase_wrap: vec![0x11; 3],
            carried: vec![0x22; 2],
            previous_root: vec![0x33; 1],
            sig_key: PublicKeyBundle::ed25519_v1([0x44; 32]),
            kem_key: PublicKeyBundle::x25519_v1([0x55; 32]),
        };
        let expected = [
            "01".to_string(),
            "03111111".to_string(),
            "022222".to_string(),
            "0133".to_string(),
            format!("220001{}", "44".repeat(32)),
            format!("220000{}", "55".repeat(32)),
        ];
        let encode = |bytes: Result<Vec<u8>, _>| hex::encode(bytes.unwrap());
        let config = bincode::config::standard();
        assert_eq!(
            encode(bincode::serde::encode_to_vec(&payload, config)),
            expected.concat()
        );
        let retired = RetireRootGenerationPayload { generation: 3 };
        assert_eq!(
            encode(bincode::serde::encode_to_vec(&retired, config)),
            "03"
        );
    }
}
