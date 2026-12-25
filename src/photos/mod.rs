pub mod converge;
pub mod dispatch_local;
pub mod query;
pub mod routes;

use std::collections::HashMap;
use std::sync::Arc;

use hopnet_photos_core::sidecar::SidecarDb;

pub(crate) fn sidecar_db_path(user_id: i32) -> std::path::PathBuf {
    crate::paths::data_dir().join(format!("photos_sidecar_{}.sqlite", user_id))
}

pub struct UserSidecarState {
    pub db: Arc<tokio::sync::Mutex<SidecarDb>>,
    shutdown: tokio::sync::oneshot::Sender<()>,
    handle: tokio::task::JoinHandle<()>,
    /// Of the root its keys come from.
    generation: u32,
}

pub struct PhotosHost {
    states: tokio::sync::RwLock<HashMap<i32, UserSidecarState>>,
    lifecycle: tokio::sync::Mutex<()>,
}

impl Default for PhotosHost {
    fn default() -> Self {
        Self::new()
    }
}

impl PhotosHost {
    pub fn new() -> Self {
        Self {
            states: tokio::sync::RwLock::new(HashMap::new()),
            lifecycle: tokio::sync::Mutex::new(()),
        }
    }

    pub async fn is_enabled(&self, user_id: i32) -> bool {
        self.states.read().await.contains_key(&user_id)
    }

    pub async fn enable(
        &self,
        user_id: i32,
        ring: Arc<hopnet_crypto::KeyRing>,
        app_state: crate::AppState,
    ) -> Result<(), String> {
        let _lifecycle = self.lifecycle.lock().await;
        let mut states = self.states.write().await;
        if states.contains_key(&user_id) {
            return Ok(());
        }
        let state = open_sidecar_state(user_id, ring, app_state)?;
        states.insert(user_id, state);
        Ok(())
    }

    pub async fn disable(&self, user_id: i32) {
        let _lifecycle = self.lifecycle.lock().await;
        let state = self.states.write().await.remove(&user_id);
        if let Some(state) = state {
            stop_sidecar_state(state).await;
        }
        let path = sidecar_db_path(user_id);
        if let Err(e) = std::fs::remove_file(&path)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(%user_id, "sidecar unlink on disable failed: {e}");
        }
    }

    /// Stop the sync worker and drop the in-memory key, but preserve the
    /// on-disk sidecar file. Used by sign-out — next enable resumes from
    /// the persisted cursor without full re-hydration.
    pub async fn shutdown(&self, user_id: i32) {
        let _lifecycle = self.lifecycle.lock().await;
        let state = self.states.write().await.remove(&user_id);
        if let Some(state) = state {
            stop_sidecar_state(state).await;
        }
    }

    /// Give a running sync worker the keys of a session opened since. The
    /// sidecar carries on from its cursor; a user without one still has none.
    pub async fn renew(
        &self,
        user_id: i32,
        ring: Arc<hopnet_crypto::KeyRing>,
        app_state: crate::AppState,
    ) -> Result<(), String> {
        let _lifecycle = self.lifecycle.lock().await;
        let newest = ring.user().generation();
        if self.stop_older(user_id, newest).await {
            let state = open_sidecar_state(user_id, ring, app_state)?;
            self.states.write().await.insert(user_id, state);
        }
        Ok(())
    }

    /// Stop the sync worker if its keys are from before generation `newest`.
    pub async fn shutdown_older(&self, user_id: i32, newest: u32) {
        let _lifecycle = self.lifecycle.lock().await;
        self.stop_older(user_id, newest).await;
    }

    /// Under the lifecycle lock. Whether there was one to stop.
    async fn stop_older(&self, user_id: i32, newest: u32) -> bool {
        let older = {
            let mut states = self.states.write().await;
            match states.get(&user_id) {
                Some(state) if state.generation < newest => states.remove(&user_id),
                _ => None,
            }
        };
        let Some(state) = older else {
            return false;
        };
        stop_sidecar_state(state).await;
        true
    }

    pub async fn get_db(&self, user_id: i32) -> Option<Arc<tokio::sync::Mutex<SidecarDb>>> {
        self.states.read().await.get(&user_id).map(|s| s.db.clone())
    }

    pub async fn reinit(
        &self,
        user_id: i32,
        ring: Arc<hopnet_crypto::KeyRing>,
        app_state: crate::AppState,
    ) -> Result<(), String> {
        let _lifecycle = self.lifecycle.lock().await;
        let state = self.states.write().await.remove(&user_id);
        if let Some(state) = state {
            stop_sidecar_state(state).await;
        }
        let path = sidecar_db_path(user_id);
        if path.exists() {
            std::fs::remove_file(&path).map_err(|e| format!("remove: {e}"))?;
        }
        let state = open_sidecar_state(user_id, ring, app_state)?;
        self.states.write().await.insert(user_id, state);
        Ok(())
    }
}

fn open_sidecar_state(
    user_id: i32,
    ring: Arc<hopnet_crypto::KeyRing>,
    app_state: crate::AppState,
) -> Result<UserSidecarState, String> {
    let path = sidecar_db_path(user_id);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir: {e}"))?;
    }

    let db = SidecarDb::open(&path, ring.clone()).map_err(|e| format!("sidecar open: {e}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Err(e) = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)) {
            tracing::warn!(%user_id, "sidecar chmod 0600 failed: {e}");
        }
    }

    let db_pool = app_state.db_pool.clone();
    let db = Arc::new(tokio::sync::Mutex::new(db));
    let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel();
    let generation = ring.user().generation();
    let handle = tokio::spawn(sync_worker(user_id, ring, db.clone(), db_pool, shutdown_rx));
    Ok(UserSidecarState {
        db,
        shutdown,
        handle,
        generation,
    })
}

/// Hold the group keys the rows just read may be sealed to, or refuse if the
/// user has changed their passphrase since: rows may be sealed to keys only a
/// new session has. After reading them: a photo that does not open is not tried
/// again until it changes.
fn refresh_ring(
    db_pool: &r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>,
    user_id: i32,
    ring: &hopnet_crypto::KeyRing,
) -> Result<(), String> {
    let conn = db_pool.get().map_err(|e| format!("pool: {e}"))?;
    let newest = crate::db::roots::newest_generation(&conn, user_id)
        .map_err(|e| format!("root generation: {e:?}"))?;
    if ring.user().generation() < newest {
        return Err("the passphrase was changed; waiting for a new session".to_string());
    }
    crate::rekey::refresh_groups(&conn, ring).map_err(|e| format!("group keys: {e:?}"))
}

async fn stop_sidecar_state(state: UserSidecarState) {
    let UserSidecarState {
        db: _,
        shutdown,
        handle,
        generation: _,
    } = state;
    let _ = shutdown.send(());
    let _ = handle.await;
}

async fn sync_worker(
    user_id: i32,
    ring: Arc<hopnet_crypto::KeyRing>,
    db: Arc<tokio::sync::Mutex<SidecarDb>>,
    db_pool: r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>,
    mut shutdown: tokio::sync::oneshot::Receiver<()>,
) {
    // First sync: immediate — don't make the user wait 30 s after enable.
    membership_sync(user_id, &ring, &db, &db_pool).await;
    if drain_sync(user_id, &ring, &db, &db_pool, &mut shutdown).await {
        return;
    }

    let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(30));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.tick().await;

    loop {
        tokio::select! {
            _ = &mut shutdown => return,
            _ = interval.tick() => {
                membership_sync(user_id, &ring, &db, &db_pool).await;
                if do_sync(user_id, &ring, &db, &db_pool, &mut shutdown).await {
                    return;
                }
            }
        }
    }
}

/// Membership-diff pre-phase: rematerialize shared libraries whose view
/// changed. Joining a library (or receiving late grants after joining)
/// does NOT bump the photo_changes cursor — the photos didn't change, the
/// user's view did — so this phase reconciles the sidecar against the
/// membership set + per-user `photo_view_changes` signals instead:
/// new/stale library → paged backfill; departed library → local purge
/// (the client half of kick; the mesh read gate already closed).
async fn membership_sync(
    user_id: i32,
    ring: &Arc<hopnet_crypto::KeyRing>,
    db: &Arc<tokio::sync::Mutex<SidecarDb>>,
    db_pool: &r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>,
) {
    let node_state = tokio::task::spawn_blocking({
        let db_pool = db_pool.clone();
        move || query::read_membership_state(&db_pool, user_id)
    })
    .await;
    let (memberships, signals) = match node_state {
        Ok(Ok(state)) => state,
        Ok(Err(e)) => {
            tracing::warn!(%user_id, "photos membership state read failed: {e}");
            return;
        }
        Err(e) => {
            tracing::warn!(%user_id, "photos membership state join error: {e}");
            return;
        }
    };

    let local_states = {
        let db = db.clone();
        match tokio::task::spawn_blocking(move || db.blocking_lock().library_states()).await {
            Ok(Ok(states)) => states,
            Ok(Err(e)) => {
                tracing::warn!(%user_id, "sidecar library states read failed: {e}");
                return;
            }
            Err(e) => {
                tracing::warn!(%user_id, "sidecar library states join error: {e}");
                return;
            }
        }
    };

    // Purge libraries the user no longer belongs to.
    for (lib, _) in &local_states {
        if !memberships.contains(lib) {
            let db = db.clone();
            let lib = lib.clone();
            let purged = tokio::task::spawn_blocking(move || {
                let result = db.blocking_lock().purge_library(&lib);
                (lib, result)
            })
            .await;
            match purged {
                Ok((lib, Ok(()))) => {
                    tracing::info!(%user_id, %lib, "photos sidecar purged departed library")
                }
                Ok((lib, Err(e))) => {
                    tracing::warn!(%user_id, %lib, "sidecar library purge failed: {e}")
                }
                Err(e) => tracing::warn!(%user_id, "sidecar purge join error: {e}"),
            }
        }
    }

    // Backfill new libraries and re-backfill on a moved view signal.
    for lib in &memberships {
        let stored = local_states.iter().find(|(l, _)| l == lib).map(|(_, h)| *h);
        let signal = signals
            .iter()
            .find(|(l, _)| l == lib)
            .map(|(_, h)| *h)
            .unwrap_or(0);
        if stored.is_some_and(|h| h >= signal) {
            continue;
        }
        let mut after: Option<hopnet_common::CustomUUID> = None;
        for _ in 0..200 {
            let page = tokio::task::spawn_blocking({
                let db_pool = db_pool.clone();
                let ring = ring.clone();
                let lib = lib.clone();
                let after = after.clone();
                move || {
                    let page =
                        query::read_library_backfill(&db_pool, user_id, &lib, after.as_ref())?;
                    refresh_ring(&db_pool, user_id, &ring)?;
                    Ok::<_, String>(page)
                }
            })
            .await;
            let (changes, last) = match page {
                Ok(Ok(page)) => page,
                Ok(Err(e)) => {
                    tracing::warn!(%user_id, %lib, "library backfill read failed: {e}");
                    return;
                }
                Err(e) => {
                    tracing::warn!(%user_id, "library backfill join error: {e}");
                    return;
                }
            };
            let page_len = changes.len();
            if page_len > 0 {
                let db = db.clone();
                let applied = tokio::task::spawn_blocking(move || {
                    db.blocking_lock().apply_backfill(&changes)
                })
                .await;
                match applied {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        tracing::warn!(%user_id, %lib, "library backfill apply failed: {e}");
                        return;
                    }
                    Err(e) => {
                        tracing::warn!(%user_id, "library backfill apply join error: {e}");
                        return;
                    }
                }
            }
            if page_len < query::SYNC_BATCH_LIMIT as usize {
                break;
            }
            after = last;
        }
        let db = db.clone();
        let lib_c = lib.clone();
        let stamped = tokio::task::spawn_blocking(move || {
            db.blocking_lock().set_library_state(&lib_c, signal)
        })
        .await;
        match stamped {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!(%user_id, %lib, "library state stamp failed: {e}"),
            Err(e) => tracing::warn!(%user_id, "library state stamp join error: {e}"),
        }
    }
}

/// Drain all backlogged changes in a loop (500 per batch). Called at
/// enable time so the gallery is fully populated before the first 30 s tick.
async fn drain_sync(
    user_id: i32,
    ring: &Arc<hopnet_crypto::KeyRing>,
    db: &Arc<tokio::sync::Mutex<SidecarDb>>,
    db_pool: &r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>,
    shutdown: &mut tokio::sync::oneshot::Receiver<()>,
) -> bool {
    for _ in 0..200 {
        match shutdown.try_recv() {
            Ok(()) | Err(tokio::sync::oneshot::error::TryRecvError::Closed) => return true,
            Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {}
        }
        let cursor = {
            let db = db.clone();
            tokio::task::spawn_blocking(move || db.blocking_lock().cursor().unwrap_or(0))
                .await
                .unwrap_or(0)
        };
        match run_one_sync(user_id, ring, db, db_pool, cursor).await {
            Ok(false) => return false, // batch was empty or sub-capacity — done
            Ok(true) => continue,      // batch was full — more backlog
            Err(()) => return false,   // error logged inside
        }
    }
    tracing::warn!(%user_id, "photos drain_sync hit 200-round cap");
    false
}

/// Single sync tick: read cursor, fetch batch, apply. Returns `Ok(true)`
/// if the batch was non-empty and may have more (truncated), `Ok(false)`
/// if it was empty or under the cap, `Err(())` on any error.
async fn do_sync(
    user_id: i32,
    ring: &Arc<hopnet_crypto::KeyRing>,
    db: &Arc<tokio::sync::Mutex<SidecarDb>>,
    db_pool: &r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>,
    shutdown: &mut tokio::sync::oneshot::Receiver<()>,
) -> bool {
    let cursor = {
        let db = db.clone();
        tokio::task::spawn_blocking(move || db.blocking_lock().cursor().unwrap_or(0))
            .await
            .unwrap_or(0)
    };
    match run_one_sync(user_id, ring, db, db_pool, cursor).await {
        Ok(true) => {
            // Batch was truncated — more backlog pending. Don't wait 30 s;
            // drain the remaining backlog in the same wakeup.
            return drain_sync(user_id, ring, db, db_pool, shutdown).await;
        }
        _ => false,
    }
}

async fn run_one_sync(
    user_id: i32,
    ring: &Arc<hopnet_crypto::KeyRing>,
    db: &Arc<tokio::sync::Mutex<SidecarDb>>,
    db_pool: &r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>,
    cursor: u64,
) -> Result<bool, ()> {
    let batch = match tokio::task::spawn_blocking({
        let db_pool = db_pool.clone();
        let ring = ring.clone();
        move || {
            let batch = query::read_photo_changes(&db_pool, user_id, cursor)?;
            refresh_ring(&db_pool, user_id, &ring)?;
            Ok::<_, String>(batch)
        }
    })
    .await
    {
        Ok(Ok(batch)) => batch,
        Ok(Err(e)) => {
            tracing::warn!(%user_id, cursor, "photos read_changes error: {e}");
            return Err(());
        }
        Err(e) => {
            tracing::warn!(%user_id, "photos read_changes join error: {e}");
            return Err(());
        }
    };

    if batch.changes.is_empty() {
        return Ok(false);
    }

    let truncated = batch.changes.len() >= query::SYNC_BATCH_LIMIT as usize;

    let db = db.clone();
    let result =
        tokio::task::spawn_blocking(move || db.blocking_lock().sync_from_batch(batch)).await;
    match result {
        Err(e) => {
            tracing::warn!(%user_id, "photos sync join error: {e}");
            Err(())
        }
        Ok(Err(e)) => {
            tracing::warn!(%user_id, "photos sync error, retrying: {e}");
            Err(())
        }
        Ok(Ok(())) => Ok(truncated),
    }
}

#[cfg(test)]
mod tests {
    use hopnet_common::CustomUUID;
    use hopnet_crypto::{Custody, KeyRing, SymKey, UserCustody, WrapDomain, seal};
    use rusqlite::params;

    use super::*;
    use crate::consensus::tests::create_test_app_state;
    use crate::db::roots::tests::{IDENTITY, insert_user, rotate, rotated_custody};

    fn ring(custody: UserCustody) -> Arc<KeyRing> {
        Arc::new(KeyRing::new(Arc::new(custody)))
    }

    // Impact: signing in again on another node after a passphrase change used
    // to leave that node's sidecar on the old keys, so it showed no photo added
    // since until the next sign-out (found by `key-rotation`, 2026-12-25).
    // Should: hand a running sidecar the keys of a newer session.
    // Should not: start one for a user who has none, or stop one for an outdated
    // session that ends after the newer one began.
    #[test]
    fn a_new_session_renews_the_sidecar_it_finds() {
        let state = create_test_app_state();
        let dir = tempfile::tempdir().unwrap();
        let guard = crate::test_env::lock_env();
        crate::test_env::set(&guard, "HOPNET_DATA_DIR", dir.path());
        let user = insert_user(
            &mut state.db_pool.get().unwrap(),
            &UserCustody::from_keychain(&IDENTITY),
        );
        let open = async |custody| {
            let expires_at = chrono::Utc::now() + chrono::Duration::hours(1);
            let session = crate::auth::SessionEntry::new(custody, expires_at).unwrap();
            state.open_session(user, session).await;
        };
        let photos = &state.photos_host;
        let generation = async || photos.states.read().await.get(&user).map(|s| s.generation);
        state.runtime.block_on(async {
            open(UserCustody::from_keychain(&IDENTITY)).await;
            assert_eq!(generation().await, None);
            let old = ring(UserCustody::from_keychain(&IDENTITY));
            photos.enable(user, old, state.clone()).await.unwrap();
            assert_eq!(generation().await, Some(0));

            rotate(&mut state.db_pool.get().unwrap(), user);
            open(rotated_custody()).await;
            assert_eq!(generation().await, Some(1));
            photos.shutdown_older(user, 1).await;
            assert_eq!(generation().await, Some(1));
            photos.shutdown(user).await;
        });
    }

    // Impact: a sidecar tries each change once. One still running on another
    // node when its user changed their passphrase met a photo sealed to the new
    // key, wrote it off, and that node's gallery never showed it again (found
    // by `release-crossing`, 2026-12-25).
    // Should: leave changes for the next session once the passphrase changed.
    // Should not: record a photo as unreadable, or move past it, with old keys.
    #[test]
    fn a_sidecar_with_outdated_keys_leaves_photos_for_the_next_session() {
        let state = create_test_app_state();
        let mut conn = state.db_pool.get().unwrap();
        let user = insert_user(&mut conn, &UserCustody::from_keychain(&IDENTITY));
        let stale = ring(UserCustody::from_keychain(&IDENTITY));
        rotate(&mut conn, user);
        let fresh = ring(rotated_custody());

        let (id, key) = (CustomUUID::new(None), SymKey::generate());
        let json = br#"{"date_taken":"2026-12-25T00:00:00Z","media_type":0}"#;
        let (nonce, metadata) = key.encrypt(json).unwrap();
        let grant = seal(
            &WrapDomain::PHOTO_METADATA,
            id.as_bytes(),
            &key,
            &fresh.kem_key(),
        )
        .unwrap();
        conn.execute(
            "INSERT INTO photos (id, uploaded_by, encrypted_metadata, metadata_nonce)
             VALUES (?1, ?2, ?3, ?4)",
            params![id, user, metadata, nonce],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO photo_metadata_access (photo_id, recipient_key_id, grant)
             VALUES (?1, ?2, ?3)",
            params![id, grant.recipient(), grant],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO photo_changes (photo_id, changed_at_height) VALUES (?1, 1)",
            [&id],
        )
        .unwrap();
        drop(conn);

        let file = tempfile::tempdir().unwrap();
        let sync = |ring: &Arc<KeyRing>| {
            let db = SidecarDb::open(file.path().join("s.sqlite"), ring.clone()).unwrap();
            let db = Arc::new(tokio::sync::Mutex::new(db));
            let synced = state
                .runtime
                .block_on(run_one_sync(user, ring, &db, &state.db_pool, 0));
            let photo = db.blocking_lock().get_photo(&id).unwrap();
            (synced, photo.map(|p| p.undecryptable))
        };
        assert_eq!(sync(&stale), (Err(()), None));
        assert_eq!(sync(&fresh), (Ok(false), Some(false)));
    }
}
