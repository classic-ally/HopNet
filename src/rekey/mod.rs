//! Re-keying (RFC-028 §Re-Key): one background worker per signed-in user,
//! moving what they can open to where it should be sealed.
//!
//! Only a session holds the keys, so the worker lives as long as the user has
//! one: it is started with the session, takes its keys from the session store
//! on every pass, and ends when the session is gone. Each pass derives its
//! work from the database, and remembers only how long a generation has been
//! empty, and that its commitment is in. So a crash, a rejected transaction, or
//! the same user signed in on another node costs a repeated batch at most.
//!
//! Lanes:
//! - **Grants** to a key that has a newer generation move to the newest, in
//!   every [`hopnet_projection::rekey::GrantHolder`].
//! - **Retirement** of a generation nothing is sealed to any more.
//! - **Photo library access** follows membership ([`crate::photos::converge`]).
//! - **The mesh key** is replaced once every user could open a stronger one.
//! - **The commitment** to the keys the user will sign with ([`commit`]).

pub mod commit;
pub mod handlers;
pub mod holders;
#[cfg(test)]
mod library_tests;
pub mod passphrase;
pub mod routes;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hopnet_crypto::{Custody, GroupCustody, GroupKind, KemSuite, KeyId, KeyRing, PublicKeyBundle};
use hopnet_photos_core::dispatch::PhotoDispatch;
use hopnet_projection::rekey::{self, GrantHolder};
use hopnet_projection::user_keys;
use hopnet_storage::groups;
use rusqlite::Connection;
use tokio::sync::{Mutex, Notify};

use crate::AppState;
use crate::db::DatabaseError;
use crate::photos::dispatch_local::Submitter;
use handlers::{GrantRewrapPayload, RewrappedRow};

/// Grants per transaction: about 90 KB of X25519 ones, 700 KB of hybrid ones.
const BATCH: u32 = 500;
/// Batches before a pass gives the other lanes a turn.
const MAX_BATCHES: usize = 200;
/// Rest between batches, as a multiple of how long the last one took to
/// commit: a node that is slow to keep up slows the worker down, and other
/// work gets its turn.
const REST: u32 = 2;
const LONGEST_REST: Duration = Duration::from_secs(60);
const TICK: Duration = Duration::from_secs(30);
/// How long an older generation stays empty before it retires: work sealed to it
/// just before the change may still be on its way.
const RETIRE_AFTER: Duration = Duration::from_secs(60);

/// The running workers, by user, each with its wake-up.
#[derive(Default)]
pub struct RekeyHost {
    workers: Mutex<HashMap<i32, Arc<Notify>>>,
    pending: passphrase::PendingRotations,
}

impl RekeyHost {
    /// Run a worker for a user who has just been given a session, or wake the
    /// one they have.
    pub async fn start(&self, app_state: &AppState, user_id: i32) {
        let mut workers = self.workers.lock().await;
        if let Some(wake) = workers.get(&user_id) {
            wake.notify_one();
            return;
        }
        let wake = Arc::new(Notify::new());
        workers.insert(user_id, wake.clone());
        app_state
            .runtime
            .spawn(worker(app_state.clone(), user_id, wake));
    }

    /// Wake the user's worker: there is work, or their session ended.
    pub async fn poke(&self, user_id: i32) {
        if let Some(wake) = self.workers.lock().await.get(&user_id) {
            wake.notify_one();
        }
    }

    /// The keys to work with. None = the session is gone, and with it this
    /// worker's place: both under one lock, so that a session opened meanwhile
    /// starts another.
    async fn custody_or_leave(&self, app_state: &AppState, user_id: i32) -> Option<Arc<KeyRing>> {
        let mut workers = self.workers.lock().await;
        let custody = app_state
            .session_store
            .read()
            .await
            .get(&user_id)
            .filter(|session| session.expires_at > chrono::Utc::now())
            .map(|session| session.custody.clone());
        if custody.is_none() {
            workers.remove(&user_id);
        }
        custody
    }
}

/// What a worker remembers between passes.
#[derive(Default)]
struct Progress {
    /// A generation nothing is sealed to any more, and since when.
    empty: Option<(u32, Instant)>,
    /// The generation whose commitment needs no more looking after.
    committed: Option<u32>,
}

async fn worker(app_state: AppState, user_id: i32, wake: Arc<Notify>) {
    let mut progress = Progress::default();
    while let Some(custody) = app_state.rekey.custody_or_leave(&app_state, user_id).await {
        let newest = blocking(&app_state, move |conn| {
            crate::db::roots::newest_generation(conn, user_id)
        })
        .await;
        if let Ok(newest) = newest
            && custody.user().generation() < newest
        {
            // The passphrase was changed on another node. Only a new session
            // has the keys from here on.
            app_state.drop_stale_session(user_id, newest).await;
            continue;
        }
        let more = match pass(&app_state, user_id, custody, &mut progress).await {
            Ok(more) => more,
            Err(e) => {
                // The state moved under the pass, or the mesh is not taking
                // transactions. The next one starts from what is there then.
                tracing::debug!(%user_id, "re-key pass: {e}");
                false
            }
        };
        if !more {
            // Either way it is time to look again.
            let _ = tokio::time::timeout(TICK, wake.notified()).await;
        }
    }
}

/// Bring the groups on `ring` in line with those granted to the user. Cheap
/// when nothing changed, so every request can ask.
pub fn refresh_groups(conn: &Connection, ring: &KeyRing) -> Result<(), DatabaseError> {
    let recall = |e| DatabaseError::of_storage(e, DatabaseError::RecallError);
    let user = &**ring.user();
    let own = user.key_ids();
    let granted = groups::granted_ids(conn, &own).map_err(recall)?;
    let held = ring.key_ids();
    let is_current = granted.iter().all(|id| held.contains(id))
        && held
            .iter()
            .all(|id| own.contains(id) || granted.contains(id));
    if !is_current {
        ring.set_groups(groups::open_granted(conn, user).map_err(recall)?);
    }
    Ok(())
}

/// One turn of every lane. True = there is more to do right away.
async fn pass(
    app_state: &AppState,
    user_id: i32,
    ring: Arc<KeyRing>,
    progress: &mut Progress,
) -> Result<bool, String> {
    // First: moving grants can take hours.
    if let Err(e) = commit_keys(app_state, user_id, &ring, &mut progress.committed).await {
        tracing::debug!(%user_id, "{e}");
    }
    let moves = {
        let ring = ring.clone();
        blocking(app_state, move |conn| {
            refresh_groups(conn, &ring)?;
            moves(conn, user_id, &ring)
        })
        .await?
    };
    let more = move_grants(app_state, user_id, &ring, moves).await?;
    crate::photos::converge::converge(user_id, &ring, app_state).await;
    if let Err(e) = strengthen_mesh_key(app_state, user_id).await {
        tracing::debug!(%user_id, "{e}");
    }
    if !more {
        retire(app_state, user_id, &mut progress.empty).await?;
    }
    Ok(more)
}

/// Record the commitment to the keys the user's newest generation will sign
/// with, once.
async fn commit_keys(
    app_state: &AppState,
    user_id: i32,
    ring: &KeyRing,
    committed: &mut Option<u32>,
) -> Result<(), String> {
    let user = ring.user().clone();
    let generation = user.generation();
    if *committed == Some(generation) {
        return Ok(());
    }
    let step = blocking(app_state, move |conn| {
        commit::user_step(conn, user_id, &user)
    })
    .await?;
    if let commit::Step::Submit(payload) = step {
        let bytes = bincode::serde::encode_to_vec(&payload, bincode::config::standard())
            .map_err(|e| format!("encode: {e}"))?;
        Submitter::new(Arc::new(app_state.clone()), user_id)
            .submit_transaction(commit::COMMIT_PQ_KEYS, bytes)
            .await
            .map_err(|e| format!("key commitment refused: {e}"))?;
        tracing::info!(%user_id, generation, "committed to post-quantum keys");
    }
    *committed = Some(generation);
    Ok(())
}

/// Give the mesh a stronger key once every user could open one. Of several
/// users' workers the first wins.
async fn strengthen_mesh_key(app_state: &AppState, user_id: i32) -> Result<(), String> {
    let found = blocking(app_state, handlers::mesh_key_to_replace).await?;
    let Some(handlers::WeakMeshKey { key: old, users }) = found else {
        return Ok(());
    };
    let suite = KemSuite::weakest(&users).ok_or("no users")?;
    let mesh = GroupCustody::generate(GroupKind::Mesh, suite);
    let payload = handlers::MeshRotateKeyPayload {
        generation: old.generation + 1,
        public_key: mesh.public_key(),
        grants: users
            .iter()
            .map(|user| mesh.grant_to(user))
            .collect::<Result<_, _>>()
            .map_err(|e| format!("mesh key grant: {e}"))?,
    };
    let bytes = bincode::serde::encode_to_vec(&payload, bincode::config::standard())
        .map_err(|e| format!("encode: {e}"))?;
    Submitter::new(Arc::new(app_state.clone()), user_id)
        .submit_transaction("mesh_rotate_key", bytes)
        .await
        .map_err(|e| format!("mesh key refused: {e}"))?;
    tracing::info!(%user_id, ?suite, "mesh key replaced");
    Ok(())
}

/// Retire the oldest generation once it has been `empty` for long enough. One
/// per call; the next pass looks at the one after it.
async fn retire(
    app_state: &AppState,
    user_id: i32,
    empty: &mut Option<(u32, Instant)>,
) -> Result<(), String> {
    let found = blocking(app_state, move |conn| {
        handlers::retirable_generation(conn, user_id)
    })
    .await?;
    let Some(generation) = found else {
        *empty = None;
        return Ok(());
    };
    let since = match *empty {
        Some((seen, since)) if seen == generation => since,
        _ => {
            *empty = Some((generation, Instant::now()));
            return Ok(());
        }
    };
    if since.elapsed() < RETIRE_AFTER {
        return Ok(());
    }
    let payload = handlers::RetireRootGenerationPayload { generation };
    let bytes = bincode::serde::encode_to_vec(&payload, bincode::config::standard())
        .map_err(|e| format!("encode: {e}"))?;
    Submitter::new(Arc::new(app_state.clone()), user_id)
        .submit_transaction("retire_root_generation", bytes)
        .await
        .map_err(|e| format!("retiring generation {generation} refused: {e}"))?;
    tracing::info!(%user_id, generation, "root generation retired");
    *empty = None;
    Ok(())
}

/// A key to empty, and the newer one its grants go to.
#[derive(Debug, Clone, PartialEq)]
struct Move {
    from: KeyId,
    to: PublicKeyBundle,
}

/// Every older key `ring` can open, of the user and of their groups.
fn moves(conn: &Connection, user_id: i32, ring: &KeyRing) -> Result<Vec<Move>, DatabaseError> {
    let recall = |e| DatabaseError::of_storage(e, DatabaseError::RecallError);
    let held = ring.key_ids();
    let mut moves = Vec::new();

    let keys = user_keys::kem_keys(conn, user_id)?;
    if let Some((newest, older)) = keys.split_first() {
        moves.extend(
            older
                .iter()
                .map(|key| key.public_key.key_id())
                .filter(|id| held.contains(id))
                .map(|from| Move {
                    from,
                    to: newest.public_key.clone(),
                }),
        );
    }

    for from in held {
        let Some(key) = groups::key(conn, &from).map_err(recall)? else {
            continue; // a key of the user's own
        };
        let newest = groups::newest_key(conn, &key.group).map_err(recall)?;
        if let Some(newest) = newest
            && newest.generation > key.generation
            && newest.retired_height.is_none()
            && ring.group(&newest.public_key.key_id()).is_some()
        {
            moves.push(Move {
                from,
                to: newest.public_key,
            });
        }
    }
    Ok(moves)
}

/// The next transaction of one move, and how many of the rows it looked at do
/// not open. None = the holder has nothing more.
fn next_batch(
    conn: &Connection,
    holder: &dyn GrantHolder,
    ring: &KeyRing,
    step: &Move,
    skip: u32,
) -> Result<Option<(GrantRewrapPayload, u32)>, DatabaseError> {
    let held = holder.list(conn, &step.from, BATCH, skip)?;
    if held.is_empty() {
        return Ok(None);
    }
    let looked_at = held.len();
    let mut rows = Vec::with_capacity(looked_at);
    for old in held {
        match ring.rewrap(&old.grant, &old.domain, &old.id, &step.to) {
            Ok(grant) => rows.push(RewrappedRow {
                row: old.row,
                was: old.grant.digest(),
                grant,
            }),
            Err(e) => tracing::warn!(
                "{} grant {} to {:?} does not open: {e}",
                holder.name(),
                hex::encode(&old.row),
                step.from
            ),
        }
    }
    let unreadable = (looked_at - rows.len()) as u32;
    let payload = GrantRewrapPayload {
        holder: holder.name().to_string(),
        from: step.from,
        to: step.to.key_id(),
        rows,
    };
    Ok(Some((payload, unreadable)))
}

async fn move_grants(
    app_state: &AppState,
    user_id: i32,
    ring: &Arc<KeyRing>,
    moves: Vec<Move>,
) -> Result<bool, String> {
    let submitter = Submitter::new(Arc::new(app_state.clone()), user_id);
    let mut batches = 0;
    for step in moves {
        for holder in rekey::holders() {
            // Grants that do not open stay where they are, and stay counted.
            let mut skip = 0;
            loop {
                if batches == MAX_BATCHES {
                    return Ok(true);
                }
                let (ring, step) = (ring.clone(), step.clone());
                let batch = blocking(app_state, move |conn| {
                    next_batch(conn, holder, &ring, &step, skip)
                })
                .await?;
                let Some((payload, unreadable)) = batch else {
                    break;
                };
                skip += unreadable;
                if payload.rows.is_empty() {
                    continue;
                }
                let bytes = bincode::serde::encode_to_vec(&payload, bincode::config::standard())
                    .map_err(|e| format!("encode: {e}"))?;
                let sent = Instant::now();
                submitter
                    .submit_transaction("grant_rewrap", bytes)
                    .await
                    .map_err(|e| format!("{} batch refused: {e}", holder.name()))?;
                batches += 1;
                tokio::time::sleep((sent.elapsed() * REST).min(LONGEST_REST)).await;
            }
        }
    }
    Ok(false)
}

/// Run `work` on a blocking thread with a connection of the pool.
async fn blocking<T: Send + 'static>(
    app_state: &AppState,
    work: impl FnOnce(&Connection) -> Result<T, DatabaseError> + Send + 'static,
) -> Result<T, String> {
    let pool = app_state.db_pool.clone();
    tokio::task::spawn_blocking(move || {
        let conn = pool.get().map_err(|e| format!("pool: {e}"))?;
        work(&conn).map_err(|e| format!("{e:?}"))
    })
    .await
    .map_err(|e| format!("join: {e}"))?
}
