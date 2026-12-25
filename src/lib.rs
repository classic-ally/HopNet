use jsonwebtoken::{DecodingKey, EncodingKey};
use once_cell::sync::{Lazy, OnceCell};
use std::collections::HashMap;
use std::sync::Arc;

use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;

use crate::db::{PrivKey, PubKey};
use crate::handlers::TransactionHandler;

pub mod admin;
pub mod auth;
pub mod barriers;
pub mod consensus;
pub mod db;
pub mod debug;
pub mod devices;
// Drive-owned (RFC-015, Stage D4): the DocumentProvider routes live in
// hopnet_drive::http::documentprovider; the host mounts them in main.rs.
pub mod capabilities;
pub mod client_compat;
pub mod dev_seed;
pub mod fileprovider;
pub mod first_join;
pub mod handlers;
pub mod launch;
pub mod metrics;
pub mod net;
pub mod nodes;
pub mod passphrase;
pub mod paths;
pub mod photo_ingress;
pub mod photos;
pub mod photos_host;
pub mod projections;
pub mod reference_providers;
pub mod regenesis;
pub mod rekey;
pub mod seed_guard;
pub mod setup;
pub mod shares;
pub mod storage_host;
pub mod takeout_host;
#[cfg(test)]
pub mod test_env;
pub mod tls;
pub mod types;
pub mod upgrade;
pub mod users;
pub mod version;
pub mod views;

#[derive(Clone)]
pub struct AppState {
    pub db_pool: Pool<SqliteConnectionManager>,
    pub encoding_key: EncodingKey,
    pub decoding_key: DecodingKey,
    pub private_key: PrivKey,
    pub public_key: PubKey,
    /// The chain id of this process's epoch, read once: a crossing restarts
    /// the process. Use [`AppState::chain_id`].
    pub chain_id: Arc<OnceCell<hopnet_consensus::types::Blake3Hash>>,
    pub node_id: Arc<OnceCell<i32>>,
    pub user_id: Arc<OnceCell<i32>>,
    pub fragments_dir: String,
    pub port: u16,
    pub test_mode: bool,
    /// The last disk-truth sweep's report (RFC-STORAGE-003 S5) — the
    /// operator route's payload. Process state.
    pub last_sweep: Arc<std::sync::Mutex<Option<hopnet_storage::sweep::SweepReport>>>,
    /// The rolling walker's rotation in progress, with its running step
    /// timings — the operator route's `in_progress`. Process state.
    pub sweep_progress: Arc<std::sync::Mutex<Option<hopnet_storage::sweep::SweepProgress>>>,
    /// The seal artifact's hash at this node's latest tip, computed outside the
    /// consensus round (`regenesis::artifact_cache`). Process state.
    pub artifact_cache: Arc<crate::regenesis::artifact_cache::ArtifactCache>,
    /// The last policy tick's tally (RFC-STORAGE-003 S7) — the pane's
    /// re-encode backlog source. Process state.
    pub last_tick: Arc<std::sync::Mutex<Option<storage_host::jobs::PolicyTickReport>>>,
    pub comms: hopnet_comms::IrohComms,
    /// Whether this node has completed setup (genesis or JoinInfo received).
    /// Shared with the comms peer directory — when false, all incoming
    /// connections are allowed (the brief pre-init window).
    pub setup_complete: Arc<std::sync::atomic::AtomicBool>,
    /// The operator-entered mesh code (RFC-025 S5) — transient, never
    /// persisted (the installed anchor is the truth after join; a
    /// restart clears it). Set once via HOPNET_JOIN_CODE at boot or the
    /// pre-setup join-code endpoint; the join pre-flight and the
    /// install-time anchor check compare against it.
    pub entered_join_code: Arc<std::sync::OnceLock<[u8; 4]>>,
    pub consensus_barriers: Arc<barriers::Barriers>,
    pub session_store: Arc<auth::SessionStore>,
    /// Module-owned takeout/import runtime state (resume registry +
    /// barriers), crate-owned since RFC-015 Stage D5b. Single Arc shared by
    /// every on-the-fly `takeout_host::takeout_state` construction.
    pub takeout_runtime: Arc<hopnet_takeout::TakeoutRuntime>,
    pub consensus_queue: consensus::queue::ConsensusQueue,
    /// Upgrade-provider runtime state (RFC-019 S3): last poll result,
    /// feeding the upgrade-readiness advisory.
    pub upgrade: Arc<upgrade::UpgradeState>,
    pub write_gate: Arc<db::write_gate::WriteGate>,
    pub local_state_tx: tokio::sync::mpsc::Sender<db::write_gate::LocalStateUpdate>,
    /// Malachite engine handle — set by `spawn_engine` (startup restart path,
    /// genesis setup, or join bootstrap). Empty until the node is initialized;
    /// consensus dispatch answers "not active" meanwhile.
    pub malachite: Arc<OnceCell<consensus::malachite::EngineHandle>>,
    /// Storage distribution engine handle (RFC-014) — set by
    /// `storage_host::substrate_host::spawn_storage_engine` at consensus engine
    /// start (mirrors `.malachite`). HopNetApplication::on_decided kicks it
    /// with decided blob ids (non-blocking); the engine's workers and
    /// placement batcher run behind the host seams.
    pub storage: Arc<OnceCell<hopnet_storage::engine::EngineHandle>>,
    /// Per-peer liveness evidence (RFC-CONSENSUS-002 S3). One writer lock
    /// per authenticated exchange; classification is pure over snapshots.
    pub evidence: Arc<consensus::evidence::EvidenceMap>,
    /// TTL cache for the resilience view's full-table storage scan, shared
    /// by the pane, mount statfs and the admin baseline route (issue #68).
    /// Single-flight: the cost is one scan per TTL for the whole node, not
    /// one per reader.
    pub resilience: Arc<views::resilience::ResilienceCache>,
    /// Restart request (RFC-019 S6): fired by the seal work when the
    /// epoch is sealed and this binary already runs the target version.
    /// The BINARY (main.rs) listens and exits with the documented
    /// restart code; library code only ever notifies — never exits —
    /// so in-process tests observe the signal instead of dying.
    pub restart_signal: Arc<tokio::sync::Notify>,
    /// This database's epoch (RFC-019 S6), loaded from consensus_meta
    /// at startup (1 when absent). Carried in the peer handshake.
    pub epoch: Arc<std::sync::atomic::AtomicU64>,
    /// One epoch join at a time (RFC-019 S7). Per-AppState rather than a
    /// static: several in-process nodes share one process in tests, and
    /// each must be able to rejoin independently.
    pub epoch_join_inflight: Arc<std::sync::atomic::AtomicBool>,
    /// How far this node's first join has got; empty when it has none.
    pub first_join: Arc<first_join::FirstJoin>,
    pub photos_host: Arc<photos::PhotosHost>,
    /// The per-user re-key workers (RFC-028 Phase 3).
    pub rekey: Arc<rekey::RekeyHost>,
    /// The MAIN multi-thread runtime's handle, captured at startup.
    /// Host-side background work scheduled from consensus apply
    /// (`HostWorkScheduler`) spawns here — apply runs on the consensus
    /// shell's dedicated `current_thread` runtime (no IO driver, and any
    /// blocking work there stalls consensus), so `tokio::spawn` from apply
    /// must not land on the ambient runtime.
    pub runtime: tokio::runtime::Handle,
    /// Change-poke broadcast (RFC-018 S4). HostNotifier is constructed
    /// per-transaction, so the one channel every notifier sends into and
    /// every /watch subscriber listens on must live here. Content-free;
    /// send() is sync and never blocks (lagged subscribers coalesce).
    pub change_tx: tokio::sync::broadcast::Sender<()>,
}

impl AppState {
    /// The chain id transactions are signed for: this epoch's genesis hash.
    /// An error until the node has a genesis.
    pub fn chain_id(&self) -> Result<hopnet_consensus::types::Blake3Hash, String> {
        self.chain_id
            .get_or_try_init(|| {
                let conn = self.db_pool.get().map_err(|e| format!("pool: {e}"))?;
                hopnet_consensus::store::chain_id(&conn)
                    .map_err(|e| format!("chain id: {e}"))?
                    .ok_or_else(|| "no consensus genesis installed".to_string())
            })
            .copied()
    }

    pub fn get_node_id(&self) -> Result<i32, axum::http::StatusCode> {
        self.node_id
            .get()
            .copied()
            .ok_or(axum::http::StatusCode::PRECONDITION_REQUIRED)
    }

    pub fn get_user_id(&self) -> Result<i32, axum::http::StatusCode> {
        self.user_id
            .get()
            .copied()
            .ok_or(axum::http::StatusCode::PRECONDITION_REQUIRED)
    }

    /// The user's session. One from before their passphrase last changed is
    /// dropped: it could still read, but not what is sealed to them now.
    /// Its groups are those granted to the user as of now.
    pub async fn get_session(
        &self,
        user_id: i32,
    ) -> Result<auth::SessionEntry, axum::http::StatusCode> {
        let entry = match self.session_store.read().await.get(&user_id) {
            Some(entry) if entry.expires_at > chrono::Utc::now() => entry.clone(),
            Some(_) => return Err(axum::http::StatusCode::UNAUTHORIZED),
            None => return Err(axum::http::StatusCode::PRECONDITION_REQUIRED),
        };
        let conn = self
            .db_pool
            .get()
            .map_err(|_| axum::http::StatusCode::INTERNAL_SERVER_ERROR)?;
        let newest = db::roots::newest_generation(&conn, user_id)
            .map_err(|_| axum::http::StatusCode::INTERNAL_SERVER_ERROR)?;
        if entry.custody.user().generation() < newest {
            drop(conn);
            self.drop_stale_session(user_id, newest).await;
            return Err(axum::http::StatusCode::UNAUTHORIZED);
        }
        rekey::refresh_groups(&conn, &entry.custody)
            .map_err(|_| axum::http::StatusCode::INTERNAL_SERVER_ERROR)?;
        Ok(entry)
    }

    /// Give a user a session.
    pub async fn open_session(&self, user_id: i32, session: auth::SessionEntry) {
        let custody = session.custody.clone();
        self.session_store.write().await.insert(user_id, session);
        self.session_opened(user_id, custody).await;
    }

    /// After a session is stored: start the re-key worker it feeds, and hand its
    /// keys to a photo sync still running on those of an older one.
    pub(crate) async fn session_opened(&self, user_id: i32, custody: Arc<hopnet_crypto::KeyRing>) {
        let photos = &self.photos_host;
        if let Err(e) = photos.renew(user_id, custody, self.clone()).await {
            tracing::warn!(%user_id, "photos did not restart: {e}");
        }
        self.rekey.start(self, user_id).await;
    }

    /// Drop a user's session, and the photos workers holding its keys, unless
    /// a session of generation `newest` replaced it meanwhile.
    pub(crate) async fn drop_stale_session(&self, user_id: i32, newest: u32) {
        let mut store = self.session_store.write().await;
        let stale = store
            .get(&user_id)
            .is_some_and(|entry| entry.custody.user().generation() < newest);
        if stale {
            store.remove(&user_id);
            drop(store);
            self.photos_host.shutdown_older(user_id, newest).await;
            self.rekey.poke(user_id).await;
        }
    }
}

pub static DISPATCH_TABLE: Lazy<HashMap<&'static str, &'static dyn TransactionHandler>> =
    Lazy::new(|| {
        tracing::debug!("Building dispatch table from registered handlers");
        let mut table = HashMap::new();
        for handler in inventory::iter::<&'static dyn TransactionHandler> {
            tracing::debug!("Registering handler: {}", handler.name());
            table.insert(handler.name(), *handler);
        }
        table
    });

/// RFC-015/016 boot tripwire: cross-crate inventory registrations are a
/// link-time property — a silently dropped registration would make every
/// node reject the projection's transactions (fail-stop outage). Loops
/// the projection registry, plus the host's own storage-substrate
/// handlers (below the projection seam, so not in a manifest).
/// Call at startup, after DISPATCH_TABLE is built.
pub fn assert_projection_registrations() {
    for projection in crate::projections::manifests() {
        for f in projection.tx_functions() {
            assert!(
                DISPATCH_TABLE.contains_key(f),
                "{} handler '{f}' missing from dispatch table — inventory registration dropped at link time",
                projection.name()
            );
        }
    }
    for f in crate::storage_host::handlers::TX_FUNCTIONS
        .iter()
        .chain(crate::rekey::handlers::TX_FUNCTIONS)
    {
        assert!(
            DISPATCH_TABLE.contains_key(f),
            "host handler '{f}' missing from dispatch table — inventory registration dropped at link time"
        );
    }
    let grant_holders = crate::projections::manifests()
        .iter()
        .flat_map(|p| p.grant_holders())
        .chain(crate::rekey::holders::GRANT_HOLDERS);
    for holder in grant_holders {
        assert!(
            hopnet_projection::rekey::holder(holder).is_some(),
            "grant holder '{holder}' missing: a key could retire while its grants still need it"
        );
    }
    let providers =
        inventory::iter::<&'static dyn crate::reference_providers::DataBlockReferenceProvider>
            .into_iter()
            .count();
    assert!(
        providers >= 1,
        "no DataBlockReferenceProvider registered — GC would collect referenced blobs"
    );
}
