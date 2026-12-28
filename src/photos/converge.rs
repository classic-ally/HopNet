//! Shared-library access convergence (RFC-011 Phase 3, RFC-028 §Wraps and
//! Recipients): a lane of the re-key worker ([`crate::rekey`]), which every
//! signed-in user has.
//!
//! A library's photos are sealed to its group key, and the group key is
//! granted to those who belong to it: members ∪ pending invitees. Per library
//! the user belongs to, each pass
//!
//! - mints the next group key if there is none to seal to: the library is from
//!   before group keys, or someone who knows the last one has left. Also if
//!   everyone can open a post-quantum one and it is not. Of several
//!   members' workers the first wins;
//! - hands the user's OWN grants over to the library. Another member may have
//!   done so for the same photo already; then the library's grant is opened
//!   and compared first, and the user's own kept if it holds something else;
//! - revokes what users who no longer belong still hold in their own name
//!   (`library_access_revoke`).
//!
//! Grants to an earlier group key are the worker's grants lane's. `poke` just
//! makes the next pass immediate. A rejected transaction means consensus state
//! moved under the pass: log and let the next tick re-derive.

use std::sync::Arc;

use hopnet_common::CustomUUID;
use hopnet_crypto::{Custody, Grant, GroupCustody, GroupKind, KemSuite, KeyRing, PublicKeyBundle};
use hopnet_photos::db::libraries::{self, Held, OwnGrant};
use hopnet_photos::envelopes::{
    HandedOverGrant, LibraryAccessGrantPayload, LibraryAccessRevokePayload, LibraryGroupKey,
    LibraryRotateKeyPayload,
};
use hopnet_photos_core::dispatch::PhotoDispatch;
use hopnet_storage::groups::{self, GroupRef};
use rusqlite::Connection;

use super::dispatch_local::Submitter;

/// Grant batch cap per tx — mirrors the sync batch limit.
const GRANT_BATCH: u32 = 500;
/// Full-pass cap per tick: a pass that still finds work after this many
/// rounds yields to the next tick (drain_sync precedent).
const MAX_ROUNDS: usize = 200;

/// Bring the access rows of the user's libraries in line with who belongs to
/// them.
pub(crate) async fn converge(user_id: i32, ring: &Arc<KeyRing>, app_state: &crate::AppState) {
    let submitter = Submitter::new(Arc::new(app_state.clone()), user_id);
    let mut skip = Skipped::default();
    for round in 0..MAX_ROUNDS {
        let derived = {
            let (pool, ring) = (app_state.db_pool.clone(), ring.clone());
            let mut skip = std::mem::take(&mut skip);
            tokio::task::spawn_blocking(move || {
                let conn = pool.get().map_err(|e| format!("pool: {e}"))?;
                crate::rekey::refresh_groups(&conn, &ring).map_err(|e| format!("{e:?}"))?;
                let next = next_transaction(&conn, user_id, &ring, &mut skip)?;
                Ok::<_, String>((next, skip))
            })
            .await
            .map_err(|e| format!("join: {e}"))
            .and_then(|r| r)
        };
        let submitted = match derived {
            Ok((None, _)) => return, // converged
            Ok((Some((function, payload)), skipped)) => {
                skip = skipped;
                submitter
                    .submit_transaction(function, payload)
                    .await
                    .map_err(|e| format!("{function} refused (state moved?): {e}"))
            }
            Err(e) => Err(e),
        };
        if let Err(e) = submitted {
            // State moved (kick/leave race) or transient DB trouble:
            // the next tick re-derives from scratch.
            tracing::debug!(%user_id, round, "photos converge pass: {e}");
            return;
        }
    }
}

/// How many of the user's own grants a pass has found it cannot hand over, by
/// library and kind. They stay where they are, and are passed over.
#[derive(Default)]
pub(crate) struct Skipped(std::collections::HashMap<(CustomUUID, Held), u32>);

fn encode(payload: &impl serde::Serialize) -> Result<Vec<u8>, String> {
    bincode::serde::encode_to_vec(payload, bincode::config::standard())
        .map_err(|e| format!("encode: {e}"))
}

/// The next transaction towards convergence. None = there is nothing to do.
/// Synchronous (rusqlite): runs under spawn_blocking.
pub(crate) fn next_transaction(
    conn: &Connection,
    user_id: i32,
    ring: &KeyRing,
    skip: &mut Skipped,
) -> Result<Option<(&'static str, Vec<u8>)>, String> {
    for library_id in
        libraries::libraries_for_member(conn, user_id).map_err(|e| format!("{e:?}"))?
    {
        let current =
            libraries::current_group_key(conn, &library_id).map_err(|e| format!("{e:?}"))?;
        let replace = match &current {
            None => true,
            Some(key) => can_be_stronger(conn, &library_id, &key.public_key)?,
        };
        if replace {
            match mint_group_key(conn, user_id, ring, &library_id, None) {
                Ok(group_key) => {
                    let payload = LibraryRotateKeyPayload {
                        library_id,
                        group_key,
                        operation_id: CustomUUID::new(None),
                    };
                    return Ok(Some(("library_rotate_key", encode(&payload)?)));
                }
                // Without the library's key this member cannot; another may.
                Err(e) => {
                    tracing::warn!(%user_id, library = %library_id, "no group key minted: {e}")
                }
            }
        }
        let Some(group) = current else {
            continue;
        };
        if ring.group(&group.public_key.key_id()).is_some()
            && let Some(payload) =
                handover(conn, user_id, ring, &library_id, &group.public_key, skip)?
        {
            return Ok(Some(("library_access_grant", encode(&payload)?)));
        }
        if let Some(payload) = revocation(conn, &library_id)? {
            return Ok(Some(("library_access_revoke", encode(&payload)?)));
        }
    }
    Ok(None)
}

/// Whether everyone who belongs to the library could open a key of a stronger
/// suite than `key`: the last of them has changed their passphrase.
fn can_be_stronger(
    conn: &Connection,
    library_id: &CustomUUID,
    key: &PublicKeyBundle,
) -> Result<bool, String> {
    let targets = libraries::assertion_targets(conn, library_id).map_err(|e| format!("{e:?}"))?;
    Ok(KemSuite::weakest(targets.iter().map(|(_, key)| key)) > key.suite().kem())
}

/// Mint the library's next group key, granted to everyone who belongs to it
/// but `leaving`.
pub(crate) fn mint_group_key(
    conn: &Connection,
    user_id: i32,
    ring: &KeyRing,
    library_id: &CustomUUID,
    leaving: Option<i32>,
) -> Result<LibraryGroupKey, String> {
    let own = super::query::read_own_library_key(conn, user_id, library_id)?
        .ok_or("the user holds no key of this library")?;
    let library_key = hopnet_photos_core::crypto::unwrap_library_key(library_id, &own, ring)
        .map_err(|e| format!("library key: {e}"))?;
    let newest = groups::newest_key(conn, &GroupRef::photo_library(library_id))
        .map_err(|e| format!("group key: {e:?}"))?;
    let targets = libraries::assertion_targets(conn, library_id).map_err(|e| format!("{e:?}"))?;
    let members: Vec<PublicKeyBundle> = targets
        .into_iter()
        .filter(|(target, _)| Some(*target) != leaving)
        .map(|(_, kem_key)| kem_key)
        .collect();
    new_group_key(
        library_id,
        &library_key,
        newest.map_or(0, |key| key.generation + 1),
        &members,
    )
    .map_err(|e| format!("mint: {e}"))
}

/// A new group key for `members`, with the library's own key sealed to it.
pub(crate) fn new_group_key(
    library_id: &CustomUUID,
    library_key: &hopnet_crypto::SymKey,
    generation: u32,
    members: &[PublicKeyBundle],
) -> Result<LibraryGroupKey, hopnet_photos_core::PhotosCoreError> {
    // Nobody to grant it to: the handler refuses that, whatever the suite.
    let suite = KemSuite::weakest(members).unwrap_or(KemSuite::XWing768V1);
    let group = GroupCustody::generate(GroupKind::PhotoLibrary, suite);
    let public_key = group.public_key();
    let member_grants = members
        .iter()
        .map(|member| group.grant_to(member))
        .collect::<Result<_, _>>()?;
    let library_key =
        hopnet_photos_core::crypto::wrap_library_key(library_id, &public_key, library_key)?;
    Ok(LibraryGroupKey {
        generation,
        public_key,
        member_grants,
        library_key,
    })
}

/// The next batch of the user's own grants to give up for the library's.
fn handover(
    conn: &Connection,
    user_id: i32,
    ring: &KeyRing,
    library_id: &CustomUUID,
    group_key: &PublicKeyBundle,
    skip: &mut Skipped,
) -> Result<Option<LibraryAccessGrantPayload>, String> {
    let mut batch = |held: Held| -> Result<Vec<HandedOverGrant>, String> {
        let skipped = skip.0.entry((library_id.clone(), held)).or_default();
        loop {
            let own = libraries::own_grants(
                conn,
                held,
                library_id,
                user_id,
                &group_key.key_id(),
                GRANT_BATCH,
                *skipped,
            )
            .map_err(|e| format!("{e:?}"))?;
            if own.is_empty() {
                return Ok(Vec::new());
            }
            let looked_at = own.len();
            let mut entries = Vec::with_capacity(looked_at);
            for own in own {
                match library_grant(ring, held, &own, group_key) {
                    Ok(grant) => entries.push(HandedOverGrant {
                        id: own.id,
                        was: own.grant.digest(),
                        grant,
                    }),
                    Err(e) => {
                        tracing::warn!(%user_id, id = %own.id, ?held, "own grant kept: {e}")
                    }
                }
            }
            *skipped += (looked_at - entries.len()) as u32;
            if !entries.is_empty() {
                return Ok(entries);
            }
        }
    };
    let library_keys = batch(Held::LibraryKey)?;
    let photos = batch(Held::PhotoMetadata)?;
    let blobs = batch(Held::Blob)?;
    if library_keys.is_empty() && photos.is_empty() && blobs.is_empty() {
        return Ok(None);
    }
    Ok(Some(LibraryAccessGrantPayload {
        library_id: library_id.clone(),
        photos,
        blobs,
        library_keys,
        operation_id: CustomUUID::new(None),
    }))
}

/// What replaces the user's own grant: the library's, if it opens to the same
/// key, or else a new one if the library has none.
fn library_grant(
    ring: &KeyRing,
    held: Held,
    own: &OwnGrant,
    group_key: &PublicKeyBundle,
) -> Result<Grant, String> {
    let (domain, id) = (held.domain(), own.id.as_bytes());
    let Some(shared) = &own.shared else {
        return ring
            .rewrap(&own.grant, &domain, id, group_key)
            .map_err(|e| format!("it does not open: {e}"));
    };
    let open = |grant| ring.open(grant, &domain, id);
    match (open(&own.grant), open(shared)) {
        (Ok(own), Ok(theirs)) if own == theirs => Ok(shared.clone()),
        (Err(e), _) => Err(format!("it does not open: {e}")),
        _ => Err("the library's does not open to the same key".into()),
    }
}

/// The next batch of grants held by someone who no longer belongs.
fn revocation(
    conn: &Connection,
    library_id: &CustomUUID,
) -> Result<Option<LibraryAccessRevokePayload>, String> {
    for target in libraries::stale_access_users(conn, library_id).map_err(|e| format!("{e:?}"))? {
        let (photo_ids, data_block_ids) =
            libraries::stale_access_rows(conn, library_id, target, GRANT_BATCH)
                .map_err(|e| format!("{e:?}"))?;
        if !photo_ids.is_empty() || !data_block_ids.is_empty() {
            return Ok(Some(LibraryAccessRevokePayload {
                library_id: library_id.clone(),
                user_id: target,
                photo_ids,
                data_block_ids,
                operation_id: CustomUUID::new(None),
            }));
        }
    }
    Ok(None)
}
