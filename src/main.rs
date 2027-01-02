use apalis::prelude::*;
use axum::{
    Router,
    body::Body,
    extract::{DefaultBodyLimit, Request},
    http::{HeaderValue, Method, StatusCode, header},
    middleware,
    response::Response,
    routing::{get, post},
    serve,
};
use include_dir::{Dir, include_dir};

/// Maximum concurrently-executing HTTP requests before the load-shed layer
/// starts refusing with 503 + Retry-After. Sized so a burst cannot pile
/// hundreds of handlers onto the DB pool (32 conns, 2s checkout timeout) —
/// beyond this, executing more requests only converts them into slow 500s.
const API_CONCURRENCY_LIMIT: usize = 128;

/// The DB-capacity gate sheds new API requests while the pool has fewer than
/// this many idle connections, keeping a trickle available for background
/// tasks that aren't behind the gate (settler retries, metrics, peer refresh).
const DB_GATE_IDLE_HEADROOM: u32 = 2;
use bytes::Bytes;
use hopnet::db::{PrivKey, PubKey};
use hopnet::*;
use once_cell::sync::{Lazy, OnceCell};
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use std::str::FromStr;
use std::sync::Arc;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

/// jemalloc on the Linux node: glibc's per-thread arenas stranded gigabytes
/// of freed memory under tokio's churning blocking pool, and jemalloc can
/// profile what is still live (owner-only `/api/debug/heap/*`). macOS keeps
/// the system allocator.
#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Built-in jemalloc options (see `debug::heap::MALLOC_CONF`), read through
/// the unprefixed `malloc_conf` symbol before `main`. `MALLOC_CONF` in the
/// environment overrides it.
#[cfg(target_os = "linux")]
#[unsafe(export_name = "malloc_conf")]
static JEMALLOC_CONF: Option<&'static std::ffi::c_char> =
    // SAFETY: points at the first byte of a 'static NUL-terminated string.
    Some(unsafe { &*hopnet::debug::heap::MALLOC_CONF.as_ptr() });

static ASSETS_DIR: Dir<'static> = include_dir!("$CARGO_MANIFEST_DIR/frontend/dist");

/// Default port for the pinned-HTTPS listener — the node's ONLY network
/// surface (docs/specs/pinned-https.md). Plaintext HTTP is loopback-only
/// on a kernel-assigned port in both headless and GUI modes.
///
/// Env overrides:
/// - `HOPNET_HTTPS_PORT`: TLS port (default 34632).
/// - `HOPNET_HTTP_PORT`: pin the loopback plaintext port instead of
///   kernel-assigned — dev tooling (vite proxy, tauri devUrl) and
///   in-container tests need a fixed local port. Must differ from the
///   TLS port.
/// - `HOPNET_DISABLE_TLS` (presence): skip the TLS listener entirely,
///   leaving only loopback plaintext (dev runs, or deployments fronted
///   by something that proxies to loopback, e.g. `tailscale serve`).
///   Dev convention: `HOPNET_DISABLE_TLS=1 HOPNET_HTTP_PORT=34632`.
const DEFAULT_HTTPS_PORT: u16 = 34632;

/// Exit code requesting a process restart (BSD EX_TEMPFAIL): the epoch
/// sealed and this binary already runs the required version, so a fresh
/// boot crosses the boundary (RFC-019 S6). Service managers should
/// restart on it — systemd: `RestartForceExitStatus=75` (or plain
/// `Restart=always`); the test orchestrator restarts containers
/// explicitly after observing this code.
const EXIT_CODE_RESTART: i32 = 75;

/// How long a node whose boot could not reconcile its fragment flags
/// stays up with the engine held before it exits for a retry
/// (consensus-bugs 22): long enough that a persistent failure does not
/// spin the supervisor, and that the error is visible in the logs and on
/// the status surface meanwhile.
const ENGINE_HELD_RESTART_DELAY: std::time::Duration = std::time::Duration::from_secs(60);

/// Actual bound port. Populated by `run_server` after `TcpListener::bind`
/// returns — needed in GUI mode because we bind `127.0.0.1:0` and let the
/// kernel pick a free port, so two HopNet processes never clash.
static ACTUAL_BACKEND_PORT: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(0);

/// Global AppState accessible to Tauri IPC commands (GUI mode only).
/// Set by run_server() after AppState creation; read by Tauri commands.
#[cfg(feature = "gui")]
static GUI_APP_STATE: Lazy<tokio::sync::RwLock<Option<AppState>>> =
    Lazy::new(|| tokio::sync::RwLock::new(None));

/// SPA-aware static file server. Serves files from the embedded
/// frontend/dist/ directory when they exist, falling back to index.html for
/// any unknown path so client-side routing works (e.g. /browse, /settings).
async fn serve_spa(request: Request) -> Response<Body> {
    let path = request.uri().path().trim_start_matches('/');
    let path = if path.is_empty() { "index.html" } else { path };

    if let Some(file) = ASSETS_DIR.get_file(path) {
        let mime = mime_guess::from_path(path)
            .first_raw()
            .unwrap_or("application/octet-stream");
        return Response::builder()
            .header(header::CONTENT_TYPE, HeaderValue::from_static(mime))
            .body(Body::from(Bytes::copy_from_slice(file.contents())))
            .unwrap();
    }

    let index = ASSETS_DIR.get_file("index.html").unwrap();
    Response::builder()
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        )
        .body(Body::from(Bytes::copy_from_slice(index.contents())))
        .unwrap()
}

/// Run the axum server.
///
/// `bind_addr` is the loopback plaintext address to bind — `127.0.0.1:0`
/// (kernel-assigned) in both headless and GUI modes unless pinned via
/// `HOPNET_HTTP_PORT`. The network surface is the pinned-HTTPS listener
/// on `0.0.0.0:{DEFAULT_HTTPS_PORT}`, bound here too.
async fn run_server(bind_addr: &str) -> Result<(), Box<dyn std::error::Error>> {
    // tracing — RUST_LOG as the operator set it, with the consensus
    // engine's per-vote chatter held at WARN unless they ask for it.
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(log_filter(
            std::env::var("RUST_LOG").ok().as_deref(),
        )))
        .init();

    // The hoisted effective-code seam (hopnet_common::version) ignores a
    // malformed override silently; validate once here so the operator
    // still hears about it.
    if version::test_mode()
        && let Ok(v) = std::env::var("HOPNET_UPGRADE_VERSION_OVERRIDE")
        && version::parse_code(&v).is_none()
    {
        tracing::warn!(
            override_value = %v,
            "ignoring malformed HOPNET_UPGRADE_VERSION_OVERRIDE"
        );
    }

    // RFC-015 boot tripwire: fail-stop immediately if the linker dropped a
    // projection's cross-crate inventory registrations.
    assert_projection_registrations();

    // Resolve where this node's state lives BEFORE anything reads a path.
    // The TLS block below is the first reader, and it used to run ~80 lines
    // ahead of the ephemeral decision — which is how an "ephemeral" node came
    // to leave cert material in the real data directory.
    //
    // The guard removes the tree on clean shutdown; held until run_server
    // returns.
    let _ephemeral = if paths::ephemeral_requested() {
        let guard = paths::init_ephemeral().expect("create ephemeral data directory");
        tracing::info!(root = %guard.root().display(), "ephemeral node: disposable state tree");
        Some(guard)
    } else {
        None
    };
    tracing::info!(
        data_dir = %paths::data_dir().display(),
        tls_dir = %paths::tls_dir().display(),
        fragments_dir = %storage_host::functions::get_fragments_dir().unwrap_or_default(),
        ephemeral = _ephemeral.is_some(),
        "node storage locations resolved"
    );
    let ingest_floor = storage_host::functions::configure_ingest_floor();
    tracing::info!(
        min_free_bytes = ingest_floor,
        "ingest admission: new blobs refused below this free space"
    );
    let pull_floor = hopnet_storage::admission::PullFloor::from_env();
    hopnet_storage::admission::configure_pull_floor(pull_floor);
    tracing::info!(
        min_free_bytes = pull_floor.min_free_bytes,
        min_free_basis_points = pull_floor.min_free_basis_points,
        enabled = pull_floor.enabled(),
        "pull floor: replica writes held back below max(bytes, share of the volume)"
    );
    if std::env::var("HOPNET_TEST_MODE").is_ok()
        && let Some(ceiling) = std::env::var("HOPNET_PULL_TEST_FREE_BYTES")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
    {
        hopnet_storage::admission::set_test_free_ceiling(ceiling);
        tracing::warn!(
            ceiling,
            "test mode: the pull floor sees at most this much free space"
        );
    }
    if let Ok(dir) = storage_host::functions::get_fragments_dir() {
        hopnet_storage::admission::log_pull_floor_marks(&dir);
    }

    // Pinned-HTTPS listener: the node's only network surface. Bound BEFORE
    // the plaintext listener so a kernel-assigned loopback port can never
    // land on the TLS port and shadow it (the wildcard bind wins first).
    // Cert material is data-dir-only, so this needs no DB.
    let tls_bound = if std::env::var("HOPNET_DISABLE_TLS").is_ok() {
        tracing::info!("TLS listener disabled (HOPNET_DISABLE_TLS); loopback plaintext only");
        None
    } else {
        let https_port = std::env::var("HOPNET_HTTPS_PORT")
            .ok()
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or(DEFAULT_HTTPS_PORT);
        if bind_addr.ends_with(&format!(":{https_port}")) {
            return Err(format!(
                "HOPNET_HTTP_PORT collides with the TLS port ({https_port}); \
                 the loopback plaintext port must differ"
            )
            .into());
        }
        let init = (|| {
            let identity = hopnet::tls::load_or_generate(&hopnet::tls::default_tls_dir())?;
            let config = hopnet::tls::server_config(&identity)?;
            let listener = std::net::TcpListener::bind(("0.0.0.0", https_port))
                .map_err(|e| format!("tls bind 0.0.0.0:{https_port}: {e}"))?;
            listener
                .set_nonblocking(true)
                .map_err(|e| format!("tls listener nonblocking: {e}"))?;
            Ok::<_, String>((listener, config, identity.spki_sha256))
        })();
        match init {
            Ok((listener, config, spki_sha256)) => {
                tracing::info!(https_port, spki = %spki_sha256, "TLS listening on 0.0.0.0");
                hopnet::tls::publish_runtime_info(hopnet::tls::TlsRuntimeInfo {
                    https_port,
                    spki_sha256,
                });
                Some((listener, config))
            }
            // GUI: the loopback webview is the desktop app's core — losing
            // the pairing surface (say, a port clash with another local
            // process) must not brick it. Headless: TLS is the only network
            // surface, so starting without it would leave the server dark
            // behind a single warn line — refuse instead.
            Err(e) if cfg!(feature = "gui") => {
                tracing::warn!(error = %e, "TLS listener unavailable; continuing loopback-only");
                None
            }
            Err(e) => return Err(format!("TLS listener init failed: {e}").into()),
        }
    };

    // Bind the loopback plaintext listener. With `127.0.0.1:0` the kernel
    // assigns a free port; we need to capture the result and thread it into
    // AppState so things like the FileProvider keychain config point at the
    // correct loopback URL.
    let listener = tokio::net::TcpListener::bind(bind_addr).await?;
    let port = listener.local_addr()?.port();
    ACTUAL_BACKEND_PORT.store(port, std::sync::atomic::Ordering::SeqCst);
    tracing::info!("Server listening on {} (port {})", bind_addr, port);

    // GUI release builds: refresh the FileProvider keychain entry with the
    // freshly-bound loopback URL. The extension reads `base_url` from the
    // keychain to find this process, and the port changes every launch.
    #[cfg(all(target_os = "macos", feature = "gui", not(debug_assertions)))]
    {
        use fileprovider::keychain::{self, KeychainEnvironment};
        if keychain::load_config(KeychainEnvironment::Production).is_ok() {
            let url = format!("http://127.0.0.1:{}", port);
            if let Err(e) = keychain::update_base_url(&url, KeychainEnvironment::Production) {
                tracing::warn!("FileProvider keychain base_url refresh failed: {:?}", e);
            }
        }
        // Same refresh for the photo-ingress daemon's credentials.
        if keychain::load_photo_ingress_config().is_ok() {
            let url = format!("http://127.0.0.1:{}", port);
            if let Err(e) = keychain::update_photo_ingress_base_url(&url) {
                tracing::warn!("photo-ingress keychain base_url refresh failed: {:?}", e);
            }
        }
    }

    // Linux arm of the same discovery problem (RFC-018 S8): hopnet-mount
    // finds a same-user node through $XDG_RUNTIME_DIR/hopnet/endpoint.
    // Written for fixed and ephemeral ports alike (harmless when fixed);
    // skipped in test mode — stack tests boot nodes as the real user and
    // must not clobber the session's live endpoint file.
    #[cfg(target_os = "linux")]
    if std::env::var("HOPNET_TEST_MODE").is_err()
        && let Some(runtime_dir) = std::env::var_os("XDG_RUNTIME_DIR")
    {
        let dir = std::path::Path::new(&runtime_dir).join("hopnet");
        let write = std::fs::create_dir_all(&dir).and_then(|_| {
            std::fs::write(dir.join("endpoint"), format!("http://127.0.0.1:{port}\n"))
        });
        if let Err(e) = write {
            tracing::warn!("mount endpoint file write failed: {e}");
        }
    }

    let (encodingkey, decodingkey) = auth::generate_jwt_key();

    // Set by a boundary gate refusal below; consumed once comms exist.
    let mut rebuild_from_peers = false;
    // RFC-020 S3: a parked node keeps its sealed old-epoch database at
    // the OLD ordinals by construction — schema validation must not
    // install, fast-forward, or refuse over it.
    let mut schema_parked = false;
    // Set when the boot could not reconcile this database's fragment
    // flags (consensus-bugs 22): the database is live and current, but
    // the engine must not start on partial flags. Retried next boot.
    let mut engine_held = false;
    // Set when the launcher ran the seed because of a fault in the data
    // directory (RFC-029): the engine stays down, and unlike a held
    // engine no restart is scheduled — restarting can't fix a volume.
    let mut launch_faulted = false;
    let pool = {
        // One code path for durable and disposable nodes alike — an ephemeral
        // node is a real SQLite file inside a throwaway directory, not a
        // `file::memory:?cache=shared` pool. Shared-cache has no WAL and falls
        // back to table-level locking, so the in-memory variant was the more
        // lock-prone of the two while claiming to be the light one.
        let db_path = db::shared::get_database_path();
        let db_file_exists = db::shared::database_exists(&db_path);

        if !db_file_exists {
            tracing::info!("Creating new database at {}", db_path);
            db::shared::ensure_database_dir(&db_path).expect("Failed to create database directory");
        } else {
            tracing::info!("Found existing database file at {}", db_path);
        }

        // Epoch boot transition (RFC-019 S6): must run BEFORE the pool
        // opens — it may swap the database file. Parked outcomes continue
        // booting on the old sealed database (HTTP + status up, engine
        // parked by the sealed marker); Fatal means continuing would
        // destroy a mesh member's state.
        // A gate refusal is remembered: once comms exist, the node tries
        // to rebuild from peers rather than fail the same local gate on
        // every boot (RFC-019 S7).
        match regenesis::boot::boot_transition(&db_path, version::effective_running_code()) {
            regenesis::boot::BootOutcome::NoBoundary => {}
            regenesis::boot::BootOutcome::Transitioned { epoch } => {
                tracing::info!(epoch, "epoch boundary crossed at boot");
            }
            regenesis::boot::BootOutcome::RolledBack { epoch } => {
                tracing::warn!(
                    epoch,
                    "epoch boundary ABANDONED on operator request: running on the \
                     retained database; the newer epoch's database is gone"
                );
            }
            regenesis::boot::BootOutcome::Parked(reason) => {
                tracing::warn!(?reason, "epoch boundary parked — engine will not start");
                rebuild_from_peers =
                    matches!(reason, regenesis::boot::ParkReason::GateFailed { .. });
                match reason {
                    regenesis::boot::ParkReason::FragmentReconcile { .. } => engine_held = true,
                    // The database is untouched and current: validate it
                    // as usual, only keep the engine down.
                    regenesis::boot::ParkReason::LaunchFault { .. } => launch_faulted = true,
                    _ => schema_parked = true,
                }
            }
            regenesis::boot::BootOutcome::RestartIntoStaged { required } => {
                // RFC-021: the nix provider flipped the profile to the
                // epoch's required version — exit with the restart code so
                // the supervisor re-execs through it. No grace needed:
                // nothing is serving yet.
                tracing::info!(
                    required = %version::format_code(required),
                    "restarting into the activated staged generation"
                );
                std::process::exit(EXIT_CODE_RESTART);
            }
            regenesis::boot::BootOutcome::Fatal(detail) => {
                panic!("epoch boot transition: {detail}");
            }
        }

        let manager = SqliteConnectionManager::file(&db_path);
        let pool = Pool::builder()
            .max_size(db::DB_POOL_MAX_SIZE)
            // Checkout waits are sub-ms in normal operation; r2d2's 30s
            // default turns burst overload into a runtime livelock (a blocking
            // get() parks a tokio worker — enough concurrent waiters park ALL
            // workers, and each freed conn goes to another parked waiter).
            // Fail fast instead so overload sheds as 500s and the runtime
            // keeps polling accept loops and the consensus queue.
            .connection_timeout(std::time::Duration::from_secs(2))
            .connection_customizer(Box::new(db::shared::SqliteInitializer))
            .build(manager)
            .unwrap();

        tracing::info!("Database connection pool established (WAL mode)");
        pool
    };

    // Check if database schema is initialized. An ephemeral node needs no
    // special case: its directory is new, so this is false on its own.
    let mut conn = pool.get().unwrap();

    // RFC-020 S3 boot dispatch: Fresh → install; Stamped →
    // fast-forward (validates stamps + fingerprint); LegacyUnstamped →
    // adopt at baseline iff the fingerprint agrees, then fast-forward.
    // Errors PROPAGATE — a corrupt database must never read as fresh.
    let init_result: Result<(), db::chains::SchemaError> = if schema_parked {
        tracing::warn!("schema validation skipped: parked at an epoch boundary");
        Ok(())
    } else {
        db::chains::assess(&conn)
            .map_err(db::chains::SchemaError::Db)
            .and_then(|state| match state {
                db::chains::SchemaState::Fresh => {
                    tracing::info!("Installing new database schema (chain replay)");
                    db::chains::install(&conn)
                }
                db::chains::SchemaState::Stamped => Ok(()),
                db::chains::SchemaState::LegacyUnstamped => {
                    tracing::info!("pre-stamp database: adopting at baseline (RFC-020 S3)");
                    db::chains::adopt_legacy(&conn)
                }
            })
            .and_then(|()| {
                let applied = db::chains::fast_forward(&mut conn)?;
                if applied > 0 {
                    tracing::info!(applied, "schema fast-forwarded to head");
                }
                Ok(())
            })
    };

    match init_result {
        Ok(()) => {
            // Load who this node is, or generate new keys if this is a new node
            let mut startup_state_opt = None;
            let mut resume_join = None;
            let db_path = db::shared::get_database_path();
            let (privatekey, publickey) = match setup::startup_identity(&conn, &db_path)
                .unwrap_or_else(|e| panic!("Failed to check for existing state: {e:?}"))
            {
                setup::StartupIdentity::Member(state) => {
                    tracing::info!(
                        "Loaded existing state from database (node_id: {}, user_id: {})",
                        state.node_id,
                        state.user_id
                    );
                    let key = state.node_privkey.0.clone();
                    startup_state_opt = Some(state);
                    (key.clone(), key.verifying_key())
                }
                setup::StartupIdentity::Joining {
                    node_privkey,
                    join_info,
                } => {
                    tracing::info!(
                        "Node {} has not finished joining: carrying on",
                        join_info.node_id
                    );
                    resume_join = Some(join_info);
                    let key = node_privkey.0;
                    (key.clone(), key.verifying_key())
                }
                setup::StartupIdentity::Rejoin {
                    node_id,
                    node_privkey,
                } => {
                    tracing::warn!(
                        "Node {node_id} never finished joining and must be added again: enter \
                         the mesh code here, then add this node from the mesh (it keeps its \
                         key and node id)"
                    );
                    let key = node_privkey.0;
                    (key.clone(), key.verifying_key())
                }
                setup::StartupIdentity::Fresh => {
                    tracing::info!("No existing state found, generating new Ed25519 key pairs");
                    consensus::dispatch::generate_ed25519_key()
                }
            };

            // Initialize fragments directory
            let fragments_dir = storage_host::functions::get_fragments_dir().unwrap_or_else(|_| {
                eprintln!("Failed to get fragments directory, using current directory");
                "./hopnet/fragments".to_string()
            });
            // BEFORE create_dir_all: creating the directory is exactly the
            // damage this guards against when the store's filesystem is not
            // mounted yet.
            if let Err(detail) = storage_host::functions::check_fragment_store_present(
                &conn,
                &fragments_dir,
                &paths::data_dir(),
            ) {
                return Err(detail.into());
            }
            std::fs::create_dir_all(&fragments_dir).expect("Failed to create fragments directory");

            // Create the comms transport: host-injected peer directory (the
            // nodes table + setup-mode bypass) over the node's Ed25519 key.
            let setup_complete = Arc::new(std::sync::atomic::AtomicBool::new(
                startup_state_opt.is_some() || resume_join.is_some(),
            ));
            let directory = Arc::new(net::directory::HostPeerDirectory::new(
                pool.clone(),
                setup_complete.clone(),
            ));
            // RFC-025: the mesh magic — the anchor (epoch-1) chain id
            // truncation, settled before bind so every ALPN is known
            // without committed-state reads later. A set-up node that
            // cannot derive its own mesh identity must not bind: a wrong
            // or absent magic on a live member is a silent TLS partition,
            // so derivation failure fail-stops. A node still joining may
            // have no committed identity to derive one from, and takes it
            // from the JoinInfo it saved. Parked nodes
            // derive normally from the sealed old-epoch DB and stay
            // dialable.
            //
            // A fresh node binds DEFERRED (empty ALPN list — TLS-dead)
            // until the operator enters the mesh code, which adopts the
            // real families BEFORE any JoinDeliver can arrive: a drive-by
            // delivery cannot complete TLS against a code-less node. (The
            // S2-era transient gap — locked setup dials unable to reach a
            // fresh node — is CLOSED by this ceremony.)
            let magic = if startup_state_opt.is_some() {
                match regenesis::genesis::mesh_magic(&conn, &paths::data_dir()) {
                    Ok(magic) => Some(magic),
                    Err(detail) => panic!("mesh magic derivation: {detail}"),
                }
            } else {
                resume_join.as_ref().map(types::JoinInfo::anchor_code)
            };
            let comms = hopnet_comms::IrohComms::bind(
                privatekey.to_bytes(),
                directory,
                hopnet_comms::BindOptions {
                    relay_url: std::env::var("HOPNET_RELAY_URL").ok(),
                    magic,
                },
            )
            .await
            .expect("Failed to create iroh comms");
            tracing::info!(
                "iroh endpoint ready, node_id: {}",
                hex::encode(comms.local_pubkey())
            );

            // The headless join channel (RFC-025 §Settled Questions #2):
            // read ONLY in the pre-anchor state — a set-up node never
            // looks, so a stale env value is inert. A malformed code can
            // never succeed and fail-stops; a WRONG well-formed code
            // adopts and then fails visibly (ceremony timeout).
            let entered_join_code = Arc::new(std::sync::OnceLock::new());
            if let Some(ref join_info) = resume_join {
                // The code entered before the restart: the anchor was
                // checked against it then, and the install check needs it.
                let _ = entered_join_code.set(join_info.anchor_code());
            } else if startup_state_opt.is_none()
                && let Ok(raw) = std::env::var("HOPNET_JOIN_CODE")
            {
                let Some(code) = hopnet_comms::alpn::parse_mesh_code(&raw) else {
                    panic!("HOPNET_JOIN_CODE {raw:?} is not a mesh code (8 hex digits)");
                };
                entered_join_code
                    .set(code)
                    .expect("join code cell is fresh at boot");
                comms
                    .adopt_magic(code)
                    .await
                    .expect("adopting the boot join code on a fresh endpoint");
                tracing::info!(
                    code = %hopnet_comms::alpn::format_mesh_code(&code),
                    "mesh code adopted from HOPNET_JOIN_CODE"
                );
            }

            // Create consensus queue (channel + submit handle)
            let (consensus_queue, consensus_queue_rx) =
                consensus::queue::ConsensusQueue::new(pool.clone(), 300);

            // Create write gate + local-state channel
            let write_gate = Arc::new(db::write_gate::WriteGate::new());
            let (local_state_tx, local_state_rx) = tokio::sync::mpsc::channel(1024);

            let app_state = AppState {
                db_pool: pool,
                encoding_key: encodingkey,
                decoding_key: decodingkey,
                private_key: PrivKey(privatekey),
                public_key: PubKey(publickey),
                chain_id: Arc::new(OnceCell::new()),
                node_id: Arc::new(OnceCell::new()),
                user_id: Arc::new(OnceCell::new()),
                fragments_dir,
                port,
                test_mode: cfg!(debug_assertions) || std::env::var("HOPNET_TEST_MODE").is_ok(),
                last_sweep: Arc::new(std::sync::Mutex::new(None)),
                sweep_progress: Arc::new(std::sync::Mutex::new(None)),
                artifact_cache: Arc::default(),
                last_tick: Arc::new(std::sync::Mutex::new(None)),
                comms,
                setup_complete,
                entered_join_code,
                consensus_barriers: Arc::new(consensus::barriers::new()),
                session_store: Arc::new(auth::SessionStore::default()),
                takeout_runtime: Arc::new(hopnet_takeout::TakeoutRuntime::default()),
                consensus_queue,
                upgrade: Arc::new(upgrade::UpgradeState::default()),
                write_gate: write_gate.clone(),
                local_state_tx,
                malachite: Arc::new(OnceCell::new()),
                evidence: std::sync::Arc::new(consensus::evidence::EvidenceMap::new()),
                resilience: std::sync::Arc::new(Default::default()),
                storage: Arc::new(OnceCell::new()),
                restart_signal: Arc::new(tokio::sync::Notify::new()),
                epoch: Arc::new(std::sync::atomic::AtomicU64::new(1)),
                epoch_join_inflight: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                first_join: Arc::default(),
                runtime: tokio::runtime::Handle::current(),
                change_tx: tokio::sync::broadcast::channel(16).0,
                photos_host: Arc::new(photos::PhotosHost::new()),
                rekey: Arc::default(),
            };

            // Epoch identity + restart listener (RFC-019 S6). The pool
            // already points at the post-transition database, so this is
            // the new epoch on a freshly crossed boundary.
            if let Ok(conn) = app_state.db_pool.get() {
                let epoch = regenesis::genesis::current_epoch(&conn);
                app_state
                    .epoch
                    .store(epoch, std::sync::atomic::Ordering::Relaxed);
                // Rollout: nodes that crossed before the agreed-version
                // marker existed pick one up from committed lineage.
                regenesis::boot::backfill_agreed_version(
                    &db::shared::get_database_path(),
                    &paths::data_dir(),
                    epoch,
                );
            }
            let restart_signal = app_state.restart_signal.clone();

            // A node parked by a boot gate (a diverged replica, a
            // corrupted boundary) has no engine, so neither the tip poll
            // nor the probe scheduler will ever run — this retry loop is
            // its only path back to the mesh (RFC-019 S7).
            if rebuild_from_peers {
                tracing::warn!(
                    "boundary gate refused from local state: attempting to rebuild from peers"
                );
                regenesis::join::spawn_parked_epoch_join(&app_state);
            }

            // Resuming a join: the identity the mesh gave this node.
            if let Some(ref join_info) = resume_join {
                app_state
                    .node_id
                    .set(join_info.node_id)
                    .expect("Failed to set node_id in AppState");
                app_state
                    .user_id
                    .set(join_info.user_id)
                    .expect("Failed to set user_id in AppState");
            }

            // If we loaded state from database, populate the OnceCell fields
            if let Some(state) = startup_state_opt {
                app_state
                    .node_id
                    .set(state.node_id)
                    .expect("Failed to set node_id in AppState");
                app_state
                    .user_id
                    .set(state.user_id)
                    .expect("Failed to set user_id in AppState");

                tracing::info!(
                    "AppState initialized from persisted database (user keys require login)"
                );

                let takeout_state = takeout_host::takeout_state(&app_state);

                // Drop work tables whose cleanup was lost to a restart, before
                // the engine can start any new pipeline.
                match hopnet_takeout::jobs::sweep_at_startup(&takeout_state).await {
                    Ok(0) => {}
                    Ok(n) => tracing::info!("Dropped {} orphaned takeout/import work table(s)", n),
                    Err(e) => tracing::warn!("Work table sweep failed: {:?}", e),
                }

                // Scan for stranded imports owned by this node so that on the
                // next user authentication event the resume hook can finish them.
                match hopnet_takeout::jobs::scan_at_startup(&takeout_state).await {
                    Ok(0) => {}
                    Ok(n) => tracing::info!("Import resume registry: {} stranded import(s)", n),
                    Err(e) => tracing::warn!("Import resume scan failed: {:?}", e),
                }

                // GUI auto-login: load owner session from keychain if available
                #[cfg(all(target_os = "macos", feature = "gui", not(debug_assertions)))]
                {
                    use fileprovider::keychain;
                    let env = keychain::KeychainEnvironment::Production;
                    if let Ok((kc_user_id, generation, secret)) = keychain::load_session_key(env) {
                        let root = hopnet_crypto::Root::from_keychain(generation, &secret);
                        let kept = app_state
                            .db_pool
                            .get()
                            .map_err(|_| db::DatabaseError::LockError)
                            .and_then(|conn| db::roots::unlock_kept_root(&conn, kc_user_id, root));
                        let session = match kept {
                            Ok(Some(custody)) => auth::SessionEntry::new(
                                custody,
                                chrono::Utc::now() + chrono::Duration::hours(876000),
                            )
                            .ok(),
                            Ok(None) => {
                                tracing::info!(
                                    "The passphrase was changed on another node; the owner has to sign in again"
                                );
                                let _ = keychain::remove_session_key(env);
                                None
                            }
                            Err(e) => {
                                tracing::warn!("Owner session from keychain failed: {e:?}");
                                None
                            }
                        };
                        if let Some(session) = session {
                            app_state.open_session(kc_user_id, session).await;
                            tracing::info!("Loaded owner session from keychain (auto-login ready)");
                            tokio::spawn(hopnet_takeout::jobs::maybe_resume_for_user(
                                takeout_host::takeout_state(&app_state),
                                kc_user_id,
                            ));
                        }
                    }
                }
            }

            // Publish AppState for Tauri IPC commands (GUI mode)
            #[cfg(feature = "gui")]
            {
                *GUI_APP_STATE.write().await = Some(app_state.clone());
            }

            // Warn about test mode being enabled
            if cfg!(debug_assertions) {
                tracing::warn!(
                    "⚠️  TEST MODE ENABLED: Test endpoints are exposed and will return API credentials"
                );
                tracing::warn!(
                    "⚠️  This is a SECURITY RISK in production - test mode is automatically disabled in release builds"
                );
            }

            // Initialize FileProvider on startup - only cleans up if app is uninitialized (release builds only)
            #[cfg(all(target_os = "macos", not(debug_assertions)))]
            {
                if let Err(e) =
                    fileprovider::domain::initialize_fileprovider_on_startup(&app_state).await
                {
                    tracing::warn!("Failed to initialize FileProvider on startup: {}", e);
                } else {
                    tracing::info!("FileProvider startup initialization completed");
                }
            }

            #[cfg(all(target_os = "macos", debug_assertions))]
            {
                tracing::info!(
                    "Skipping FileProvider domain initialization in debug build - testing API endpoints only"
                );
            }

            // Start metrics collection worker with randomized 10-minute schedule
            use rand::RngExt;
            let random_second = rand::rng().random_range(5..55);
            let random_minute = rand::rng().random_range(0..10); // 0-9 minutes offset within each 10-minute window
            let metrics_cron_expression = format!("{} {}/10 * * * *", random_second, random_minute);
            let metrics_schedule =
                apalis_cron::Schedule::from_str(&metrics_cron_expression).unwrap();
            let metrics_cron_stream = apalis_cron::CronStream::new(metrics_schedule);

            let metrics_worker = WorkerBuilder::new("metrics-collection")
                .data(app_state.clone())
                .backend(metrics_cron_stream)
                .build_fn(metrics::jobs::handle_metrics_collection);

            tokio::spawn(async move {
                metrics_worker.run().await;
            });

            // Start takeout maintenance worker with randomized 4-6 hour schedule
            let random_second = rand::rng().random_range(5..55);
            let random_minute = rand::rng().random_range(0..60);
            let random_hour_offset = rand::rng().random_range(4..7); // 4-6 hours
            let takeout_cron_expression = format!(
                "{} {} */{} * * *",
                random_second, random_minute, random_hour_offset
            );
            let takeout_schedule =
                apalis_cron::Schedule::from_str(&takeout_cron_expression).unwrap();
            let takeout_cron_stream = apalis_cron::CronStream::new(takeout_schedule);

            let takeout_worker = WorkerBuilder::new("takeout-maintenance")
                .data(app_state.clone())
                .backend(takeout_cron_stream)
                .build_fn(takeout_host::handle_takeout_maintenance);

            tokio::spawn(async move {
                takeout_worker.run().await;
            });

            // The rolling disk-truth sweep: one shard at a time for the
            // node's lifetime, a full rotation per hour, resuming from its
            // saved cursor after a restart.
            tokio::spawn(storage_host::jobs::run_rolling_sweep(app_state.clone()));

            // Storage policy tick (RFC-STORAGE-002 S6): view sync, repair
            // scan (urgent + one lazy re-encode), one migration pull,
            // eviction check, daily scrub slice. Randomized ~5 min cadence.
            let random_second = rand::rng().random_range(5..55);
            let random_minute = rand::rng().random_range(0..5);
            let policy_tick_cron_expression =
                format!("{} {}/5 * * * *", random_second, random_minute);
            let policy_tick_schedule =
                apalis_cron::Schedule::from_str(&policy_tick_cron_expression).unwrap();
            let policy_tick_cron_stream = apalis_cron::CronStream::new(policy_tick_schedule);

            let policy_tick_worker = WorkerBuilder::new("storage-policy-tick")
                .data(app_state.clone())
                .backend(policy_tick_cron_stream)
                .build_fn(storage_host::jobs::handle_storage_policy_tick);

            tokio::spawn(async move {
                policy_tick_worker.run().await;
            });

            // Upgrade tick (RFC-019 S3): provider poll + version
            // attestation reconcile, ~6-hourly with randomization. The
            // boot task below covers the first attestation.
            let random_second = rand::rng().random_range(5..55);
            let random_minute = rand::rng().random_range(0..60);
            let upgrade_cron_expression = format!("{} {} */6 * * *", random_second, random_minute);
            let upgrade_schedule =
                apalis_cron::Schedule::from_str(&upgrade_cron_expression).unwrap();
            let upgrade_cron_stream = apalis_cron::CronStream::new(upgrade_schedule);

            let upgrade_worker = WorkerBuilder::new("upgrade-tick")
                .data(app_state.clone())
                .backend(upgrade_cron_stream)
                .build_fn(upgrade::jobs::handle_upgrade_tick);

            tokio::spawn(async move {
                upgrade_worker.run().await;
            });

            // Orphaned data-block cleanup (RFC-STORAGE-003 S6, absorbing
            // RFC-007's schedule): randomized daily, per node. Deletion
            // policy on a slow cron — the retention window inside the job
            // is the recovery window; a collision between nodes costs one
            // rejected duplicate transaction.
            let random_second = rand::rng().random_range(5..55);
            let random_minute = rand::rng().random_range(0..60);
            let random_hour = rand::rng().random_range(0..24);
            let orphan_cleanup_cron_expression =
                format!("{} {} {} * * *", random_second, random_minute, random_hour);
            let orphan_cleanup_schedule =
                apalis_cron::Schedule::from_str(&orphan_cleanup_cron_expression).unwrap();
            let orphan_cleanup_cron_stream = apalis_cron::CronStream::new(orphan_cleanup_schedule);

            let orphan_cleanup_worker = WorkerBuilder::new("orphaned-data-block-cleanup")
                .data(app_state.clone())
                .backend(orphan_cleanup_cron_stream)
                .build_fn(storage_host::jobs::handle_orphaned_data_block_cleanup);

            tokio::spawn(async move {
                orphan_cleanup_worker.run().await;
            });

            // Boot attestation: converge the committed version claim as
            // soon as the node is set up and the engine is live.
            tokio::spawn(upgrade::jobs::attest_until_converged(app_state.clone()));
            // Photo tombstone cleanup — randomized daily scan, 30-day
            // recovery window. Every node runs independently.
            photos_host::spawn_tombstone_cleanup_worker(app_state.clone());

            // Spawn consensus queue batch processor — on the dedicated queue
            // runtime (see consensus::queue::queue_rt) so consensus keeps
            // draining when API load starves the main runtime.
            {
                let app_state_clone = app_state.clone();
                consensus::queue::queue_rt().spawn(async move {
                    consensus::queue::batch_processor(consensus_queue_rx, app_state_clone).await;
                });
            }

            // Spawn local-state drain task (batches background fragment DB writes)
            {
                let db_pool_clone = app_state.db_pool.clone();
                let write_gate_clone = write_gate;
                tokio::spawn(async move {
                    db::write_gate::drain_local_state_queue(
                        local_state_rx,
                        db_pool_clone,
                        write_gate_clone,
                    )
                    .await;
                });
            }

            // Install the scope handlers and start the comms accept loop —
            // comms spawns it on its dedicated net runtime (see
            // hopnet_comms::net_rt); each scope handler hops DB-touching work
            // to its own runtime. Mesh liveness must not depend on API load.
            app_state
                .comms
                .start(net::scopes::build_registry(&app_state));

            // Restart path: an initialized node starts the consensus engine
            // now — AFTER the accept loop (QUIC handshakes only complete under
            // a polled accept; consensus participation must not precede it).
            // Fresh nodes spawn the engine from the setup/join flows instead.
            if engine_held {
                // Same rule as a failed engine spawn below: a node without
                // its engine must not keep serving as if healthy. The
                // pending marker survives, so the next boot retries the
                // walk before its engine starts.
                tracing::error!(
                    delay_s = ENGINE_HELD_RESTART_DELAY.as_secs(),
                    "consensus engine held: the fragment reconcile did not complete; \
                     restarting to retry after the delay (see the boot log)"
                );
                tokio::spawn(async {
                    tokio::time::sleep(ENGINE_HELD_RESTART_DELAY).await;
                    std::process::exit(EXIT_CODE_RESTART);
                });
            } else if launch_faulted {
                // Parked on the seed's bytes until a human fixes the data
                // directory; RPC stays up to report the reason.
                tracing::error!(
                    "consensus engine not started: the launcher reported a fault \
                     (see regenesis-status boundary_error)"
                );
            } else if let Some(join_info) = resume_join {
                // Its engine starts at the end of the join: there may be no
                // genesis to start it on yet.
                setup::spawn_join_bootstrap(&app_state, join_info);
            } else if app_state.node_id.get().is_some()
                && let Err(e) = consensus::malachite::engine::spawn_engine(&app_state)
            {
                // A node without its engine must not keep serving as if it
                // were healthy — leave with the restart code so supervision
                // re-execs it (the 2026-08-17 zombie shape, at boot).
                tracing::error!("failed to start consensus engine — restarting: {e}");
                std::process::exit(EXIT_CODE_RESTART);
            }

            // Host capabilities (RFC-016): one seam bundle handed to every
            // projection's mounts()/exporter(); built once, cheap clones.
            let host_caps = capabilities::build_capabilities(&app_state);

            // RFC-023 coverage tripwire (post-caps sibling of the RFC-015
            // one at boot): fail-stop if any DeviceToken surface ships
            // without a resolved minimum client version.
            projections::assert_client_compat_coverage(&host_caps);

            // Takeout service state (RFC-015 Stage D5b): registered
            // projection translators (drive today; photos registers here
            // later) + host hooks, over the same DriveHost seam impls.
            let takeout_state = takeout_host::takeout_state(&app_state);

            // Protected routes that require authentication
            let protected_routes = Router::new()
                .nest("/users", users::routes::router())
                .route("/nodes", get(nodes::routes::get_nodes))
                .route("/nodes", post(nodes::routes::post_nodes))
                .route("/fragments", get(storage_host::routes::get_fragments_count))
                .route(
                    "/maintenance/cleanup-orphaned",
                    post(storage_host::routes::post_cleanup_orphaned_data_blocks),
                )
                .route(
                    "/maintenance/rebalance",
                    post(storage_host::routes::post_rebalance_network),
                )
                .merge(hopnet_takeout::routes::maintenance_router(
                    takeout_state.clone(),
                ))
                .route(
                    "/maintenance/fragment-inventory-self-check",
                    post(storage_host::routes::post_fragment_inventory_self_check),
                )
                .route(
                    "/maintenance/orphaned-fragments",
                    get(storage_host::routes::get_orphaned_fragments_scan),
                )
                .route(
                    "/maintenance/orphaned-fragments/purge-held",
                    post(storage_host::routes::post_purge_held_uploads),
                )
                .route(
                    "/maintenance/watermark-eviction",
                    post(storage_host::routes::post_watermark_eviction),
                )
                .route(
                    "/maintenance/surplus-release",
                    post(storage_host::routes::post_surplus_release),
                )
                .route(
                    "/maintenance/policy-tick",
                    post(storage_host::routes::post_policy_tick),
                )
                .route(
                    "/maintenance/drain-unplaced",
                    post(storage_host::routes::post_drain_unplaced),
                )
                .route(
                    "/maintenance/upgrade-tick",
                    post(upgrade::routes::post_upgrade_tick),
                )
                .route(
                    "/diagnostics/fragment-inventory-differential",
                    get(storage_host::routes::get_fragment_inventory_differential),
                )
                .route(
                    "/diagnostics/file-fragments",
                    get(storage_host::routes::get_file_fragment_distribution),
                )
                .route("/debug/iroh-ping", get(net::routes::debug_iroh_ping))
                .route("/debug/db-stats", get(consensus::routes::get_db_stats))
                // Owner-only (checked in the handlers); 501 off Linux.
                .route("/debug/heap/stats", get(debug::heap::get_heap_stats))
                .route(
                    "/debug/heap/profiling",
                    post(debug::heap::post_heap_profiling),
                )
                .route("/debug/heap/profile", get(debug::heap::get_heap_profile))
                // Owner-only (checked in the handler).
                .route(
                    "/debug/ingest/timings",
                    get(debug::ingest::get_ingest_timings),
                )
                // Owner-only (checked in the handler).
                .route("/debug/tls", get(debug::tls::get_tls_kx))
                // Owner-only (checked in the handler).
                .route("/debug/suites", get(debug::suites::get_suites))
                .route("/storage/view", get(storage_host::routes::get_storage_view))
                .route("/validators", get(consensus::routes::get_validators))
                .route("/metrics", get(metrics::routes::get_metrics))
                .route(
                    "/metrics/trigger",
                    get(metrics::routes::get_metrics_trigger),
                )
                .route(
                    "/metrics/scores",
                    get(metrics::routes::get_placement_scores),
                )
                .nest(
                    "/takeout",
                    hopnet_takeout::routes::router(takeout_state.clone()),
                )
                .merge(photos::routes::router(app_state.clone()))
                .nest("/admin", admin::routes::admin_routes())
                .nest("/views", views::routes::router())
                .nest("/rekey", hopnet::rekey::routes::router())
                .route("/logout", post(auth::sign_out))
                // Registered BEFORE the auth layer on purpose: axum's
                // `Router::layer` only wraps routes added before the call,
                // so appending this after the layer (as it was) left the
                // whole per-table state manifest unauthenticated on every
                // headless node — which binds 0.0.0.0. Pre-existing rather
                // than introduced here, but the variable is called
                // `protected_routes` and this is where it becomes true.
                .route("/debug/state", get(consensus::routes::get_state_snapshot))
                .layer(middleware::from_fn_with_state(
                    app_state.clone(),
                    auth::auth_middleware,
                ));

            // Routes that accept either JWT (users) or RPC (nodes) authentication
            let jwt_or_rpc_routes = Router::new()
                .route("/consensus", get(consensus::routes::get_consensus))
                .route(
                    "/consensus/history",
                    get(consensus::routes::get_consensus_history),
                )
                .route("/consensus/view", post(consensus::routes::debug_view_state))
                .route(
                    "/consensus/blocks",
                    get(consensus::routes::get_decided_functions),
                )
                .route("/consensus/leave", post(consensus::routes::post_leave))
                .route(
                    "/consensus/regenesis/start",
                    post(regenesis::routes::post_regenesis_start),
                )
                .route(
                    "/consensus/regenesis/abort",
                    post(regenesis::routes::post_regenesis_abort),
                )
                .route(
                    "/consensus/regenesis/retrust",
                    post(regenesis::routes::post_regenesis_retrust),
                )
                .route(
                    "/consensus/regenesis/rollback",
                    post(regenesis::routes::post_regenesis_rollback),
                )
                .route(
                    "/consensus/evidence",
                    get(consensus::evidence::get_evidence),
                )
                .layer(middleware::from_fn_with_state(
                    app_state.clone(),
                    consensus::routes::jwt_auth_middleware,
                ));

            // Test routes - only available in test mode
            let test_routes = if app_state.test_mode {
                Router::new()
                    .route(
                        "/integrations/fileprovider/test",
                        get(fileprovider::routes::get_test),
                    )
                    .route(
                        "/integrations/fileprovider/test/signals",
                        get(fileprovider::routes::get_test_signals),
                    )
                    .route(
                        "/test/fragment-health-check/{fragment_hash}",
                        get(storage_host::test_routes::get_fragment_health_check),
                    )
                    .nest("/test/barriers", barriers::test_routes())
            } else {
                Router::new() // Empty router when not in test mode
            };

            let api_routes = Router::new()
                .merge(protected_routes)
                .merge(jwt_or_rpc_routes)
                .nest(
                    "/integrations",
                    fileprovider::routes::health_router(&host_caps),
                )
                // Host-owned mount statfs (RFC-018 S8): the capacity math
                // lives host-side (views::resilience), so this one route
                // can't ride the drive-owned projection mount — but it
                // wears the same device-token auth. A literal route, not a
                // second nest at the projection's prefix: two nests at one
                // path conflict, a static route beside a nest does not.
                // Version gate outermost (RFC-023 S3): a stale client gets
                // 426 before any auth/DB work.
                .route(
                    "/integrations/mount/statfs",
                    get(fileprovider::routes::get_mount_statfs)
                        .layer(middleware::from_fn_with_state(
                            app_state.clone(),
                            devices::auth::device_token_auth_middleware,
                        ))
                        .layer(middleware::from_fn_with_state(
                            client_compat::SurfaceCompat {
                                surface: "/api/integrations/mount/statfs",
                                min_client: client_compat::host_min(
                                    "/api/integrations/mount/statfs",
                                ),
                            },
                            client_compat::client_version_gate,
                        )),
                )
                .nest("/devices", devices::routes::router(app_state.clone()))
                // Thin-client photos dispatch surface (photo-ingress daemon):
                // device-token auth class, host-mounted because the handlers
                // close over AppState (photos declares no projection mounts).
                // Its version-gated probe is the literal route below (the
                // statfs precedent: a static route beside a nest).
                .nest(
                    "/photos/client",
                    photos::routes::device_router(app_state.clone())
                        .layer(middleware::from_fn_with_state(
                            app_state.clone(),
                            devices::auth::device_token_auth_middleware,
                        ))
                        .layer(middleware::from_fn_with_state(
                            client_compat::SurfaceCompat {
                                surface: "/api/photos/client",
                                min_client: client_compat::host_min("/api/photos/client"),
                            },
                            client_compat::client_version_gate,
                        )),
                )
                .route(
                    "/photos/client/health",
                    get(fileprovider::routes::get_health).layer(middleware::from_fn_with_state(
                        client_compat::SurfaceCompat {
                            surface: "/api/photos/client",
                            min_client: client_compat::host_min("/api/photos/client"),
                        },
                        client_compat::client_version_gate,
                    )),
                )
                .merge(test_routes)
                .route("/health", get(hopnet::launch::health::get_health))
                .route("/setup", get(setup::get_setup))
                .route("/setup", post(setup::post_setup))
                .route("/setup/join-code", post(setup::post_setup_join_code))
                .route("/login", post(auth::sign_in));

            // Photo-ingress enablement plumbing (owner-only, JWT): the
            // future settings pane's backing routes. macOS GUI process only —
            // SMAppService and the keychain are per-user-session concerns of
            // the machine the daemon runs on.
            #[cfg(all(target_os = "macos", feature = "gui"))]
            let api_routes = api_routes.nest(
                "/photo-ingress",
                photo_ingress::routes::router(app_state.clone()),
            );

            // RFC-026: heal a stale SMAppService registration left behind by
            // a bundle move (an upgraded app's old store path still exists,
            // so the stale registration keeps running old daemon bytes).
            #[cfg(all(target_os = "macos", feature = "gui"))]
            tokio::spawn(photo_ingress::routes::reregister_if_moved_at_startup(
                app_state.clone(),
            ));

            // Projection mounts (RFC-016 Stage 4). Host routes close over
            // AppState first; each projection's routers are Router<()> and
            // get nested under their declared auth class. Everything —
            // host and projection alike — then goes under the /api nest
            // below.
            let mut api_routes: Router<()> = api_routes.with_state(app_state.clone());
            for m in projections::manifests() {
                for mount in m.mounts(&host_caps) {
                    let routed = match mount.auth {
                        hopnet_projection::AuthClass::UserJwt => {
                            mount.router.layer(middleware::from_fn_with_state(
                                app_state.clone(),
                                auth::auth_middleware,
                            ))
                        }
                        hopnet_projection::AuthClass::DeviceToken => {
                            // RFC-023 S3: version gate outermost — a stale
                            // client is told to upgrade (426) before any
                            // auth/DB work. Resolution per S2; the coverage
                            // assertion above guarantees it succeeds.
                            let min_client = mount
                                .min_client
                                .or(m.min_client())
                                .expect("coverage asserted after build_capabilities");
                            mount
                                .router
                                .layer(middleware::from_fn_with_state(
                                    app_state.clone(),
                                    devices::auth::device_token_auth_middleware,
                                ))
                                .layer(middleware::from_fn_with_state(
                                    client_compat::SurfaceCompat {
                                        surface: mount.prefix,
                                        min_client,
                                    },
                                    client_compat::client_version_gate,
                                ))
                        }
                    };
                    api_routes = api_routes.nest(mount.prefix, routed);
                }
            }

            // Overload shedding, two gates, both answering 503 + Retry-After
            // so CLIENTS own the retry and the server never converts overload
            // into slow 500s:
            //  1. DB-capacity gate (precise): refuse on entry when the pool
            //     has (almost) no idle connections — the actual scarce
            //     resource. Snapshot-based: occasionally wrong in both
            //     directions, which retries absorb; the headroom keeps
            //     non-gated paths (settler, metrics, peer refresh) supplied.
            //  2. Concurrency limit (coarse): catastrophic upper bound on
            //     in-flight requests, far above the DB gate's trip point.
            // Applied inside the /api nest so the SPA fallback (index.html)
            // is never shed — a 503 on the bootstrap HTML would brick the app.
            let api_routes = api_routes.layer(middleware::from_fn_with_state(
                app_state.clone(),
                |axum::extract::State(state): axum::extract::State<AppState>,
                 req: axum::extract::Request,
                 next: middleware::Next| async move {
                    use axum::response::IntoResponse;
                    let pool_state = state.db_pool.state();
                    if pool_state.idle_connections < DB_GATE_IDLE_HEADROOM {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            [(axum::http::header::RETRY_AFTER, "1")],
                            "db capacity exhausted, retry shortly",
                        )
                            .into_response();
                    }
                    next.run(req).await
                },
            ));
            let api_routes = api_routes.layer(
                tower::ServiceBuilder::new()
                    .layer(axum::error_handling::HandleErrorLayer::new(
                        |_e: tower::BoxError| async {
                            (
                                StatusCode::SERVICE_UNAVAILABLE,
                                [(axum::http::header::RETRY_AFTER, "1")],
                                "server overloaded, retry shortly",
                            )
                        },
                    ))
                    .load_shed()
                    .concurrency_limit(API_CONCURRENCY_LIMIT),
            );

            // Create trace layer with request IDs. Failure logging: a 503 is
            // deliberate load shedding (the DB-capacity gate / concurrency
            // limit doing their job) and a 507 is the admission floor
            // refusing an ingest on a low disk — logging each at ERROR
            // floods the logs exactly when the system is busiest (46,000
            // lines in a day from one ingress agent against a full disk),
            // so both log at DEBUG; genuine 5xx failures stay ERROR.
            let trace_layer = TraceLayer::new_for_http()
                .make_span_with(|request: &axum::http::Request<_>| {
                    let id = hopnet_common::CustomUUID::new(None);
                    tracing::info_span!(
                        "api_req",
                        id = &id.to_string()[28..],
                        method = %request.method(),
                        uri = %request.uri(),
                    )
                })
                .on_failure(
                    |class: tower_http::classify::ServerErrorsFailureClass,
                     latency: std::time::Duration,
                     _span: &tracing::Span| {
                        use tower_http::classify::ServerErrorsFailureClass as C;
                        match class {
                            C::StatusCode(StatusCode::SERVICE_UNAVAILABLE) => {
                                tracing::debug!(
                                    latency_ms = latency.as_millis() as u64,
                                    "request shed (503)"
                                );
                            }
                            C::StatusCode(StatusCode::INSUFFICIENT_STORAGE) => {
                                tracing::debug!(
                                    latency_ms = latency.as_millis() as u64,
                                    "admission refused (507)"
                                );
                            }
                            other => {
                                tracing::error!(
                                    classification = %other,
                                    latency_ms = latency.as_millis() as u64,
                                    "response failed"
                                );
                            }
                        }
                    },
                );

            // Root router: /api for all endpoints, SPA fallback serves
            // index.html for any remaining path so client-side routing works.
            let app = Router::new().nest("/api", api_routes).fallback(serve_spa);

            let app = if cfg!(debug_assertions) {
                let cors = CorsLayer::new()
                    .allow_origin("http://localhost:5173".parse::<HeaderValue>().unwrap()) // allow vite dev
                    .allow_methods([Method::GET, Method::POST, Method::PUT, Method::DELETE])
                    .allow_headers([
                        axum::http::header::CONTENT_TYPE,
                        axum::http::header::AUTHORIZATION,
                    ])
                    .max_age(std::time::Duration::from_secs(3600))
                    .allow_credentials(false);

                app.layer(cors).layer(trace_layer)
            } else {
                app // no CORS in prod
                    .layer(trace_layer)
            };

            // Serve until either the server dies or the seal work
            // requests a restart (RFC-019 S6). The exit belongs to the
            // BINARY: library code only fires the Notify, so in-process
            // tests observe the signal instead of dying. The grace delay
            // lets final-block gossip and in-flight serves settle before
            // the whole mesh drops at once.
            let restart_requested = restart_signal.notified();
            // TLS serves the same router. In GUI mode a dying TLS accept
            // loop must not take the loopback webview down with it, so the
            // future logs and pends instead of resolving; headless
            // propagates (fail-fast — TLS is the only network surface).
            let tls_app = app.clone();
            let tls_serve = async move {
                let Some((std_listener, config)) = tls_bound else {
                    return std::future::pending::<Result<(), std::io::Error>>().await;
                };
                let rustls_config =
                    axum_server::tls_rustls::RustlsConfig::from_config(Arc::new(config));
                let acceptor = hopnet::tls::KxRecordingAcceptor(
                    axum_server::tls_rustls::RustlsAcceptor::new(rustls_config),
                );
                let result = axum_server::from_tcp(std_listener)
                    .acceptor(acceptor)
                    .serve(tls_app.into_make_service())
                    .await;
                if cfg!(feature = "gui") {
                    if let Err(e) = &result {
                        tracing::warn!(error = %e, "TLS listener exited; continuing loopback-only");
                    }
                    std::future::pending::<Result<(), std::io::Error>>().await
                } else {
                    result
                }
            };
            tokio::select! {
                r = serve(listener, app) => { r?; }
                r = tls_serve => { r.map_err(|e| format!("TLS server error: {e}"))?; }
                _ = restart_requested => {
                    let grace_ms = std::env::var("HOPNET_RESTART_GRACE_MS")
                        .ok()
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(3000);
                    tracing::info!(
                        grace_ms,
                        code = EXIT_CODE_RESTART,
                        "restart requested (epoch sealed at target version): exiting for the service manager"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(grace_ms)).await;
                    std::process::exit(EXIT_CODE_RESTART);
                }
            }
        }
        Err(error) => return Err(error.into()),
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // `hopnet --version` prints the COMPILE-TIME version and exits: this is
    // how the RFC-021 upgrade machinery verifies BYTES (a staged binary, the
    // profile's current generation), so it must never reflect the test-mode
    // override env vars — those exist to lie about a running process, not
    // about an artifact.
    if let Some(arg) = std::env::args().nth(1)
        && (arg == "--version" || arg == "-V")
    {
        println!("{}", hopnet::version::running_version_str());
        return Ok(());
    }

    // `hopnet --suites` prints the weakest suites this build works with, as
    // JSON, and exits: the release before it asks, to tell who the upgrade
    // would cut off (RFC-028 §Suite Floor). Like --version, about the bytes.
    if std::env::args().nth(1).as_deref() == Some("--suites") {
        let floors = hopnet_crypto::SuiteFloors::CURRENT;
        println!("{}", serde_json::to_string(&floors)?);
        return Ok(());
    }

    // `hopnet seed-guard --candidate <ver>`: the NixOS module's seeding
    // clamp (RFC-025) — may the profile advance to <ver>? Read-only,
    // exits before the instance lock (ExecStartPre runs with the daemon
    // down, but a concurrent daemon is harmless to a file read).
    if std::env::args().nth(1).as_deref() == Some("seed-guard") {
        let candidate = match (std::env::args().nth(2).as_deref(), std::env::args().nth(3)) {
            (Some("--candidate"), Some(v)) => v,
            _ => {
                eprintln!("usage: hopnet seed-guard --candidate <CalVer>");
                std::process::exit(2);
            }
        };
        std::process::exit(hopnet::seed_guard::run(&candidate));
    }

    // `hopnet launch` (RFC-029): the seed's parent mode for container and
    // bare-binary nodes. Before the instance lock: the node it runs as a
    // child takes that lock itself.
    if std::env::args().nth(1).as_deref() == Some("launch") {
        #[cfg(target_os = "linux")]
        std::process::exit(hopnet::launch::process::main_launch().await);
        #[cfg(not(target_os = "linux"))]
        {
            eprintln!("hopnet launch: Linux only");
            std::process::exit(2);
        }
    }

    // `hopnet health`: is the node on this data directory answering?
    if std::env::args().nth(1).as_deref() == Some("health") {
        std::process::exit(hopnet::launch::health::main_health().await);
    }

    // Single-instance guard: a second node on the same data dir shares the
    // WAL database and silently loses the network bind. The loser exits 0
    // on purpose — a supervised launchd agent losing this race to a
    // Finder-launched copy must not restart-loop (`SuccessfulExit = false`
    // only restarts non-zero exits). Held for the process lifetime.
    // Ephemeral nodes are exempt: their per-pid tree is claimed by
    // EphemeralGuard inside run_server, and data_dir() at this point would
    // resolve to the durable directory they are precisely not using.
    let _instance_lock = if hopnet::paths::ephemeral_requested() {
        None
    } else {
        let data_dir = hopnet::paths::data_dir();
        match hopnet::paths::try_claim_instance(&data_dir)? {
            Some(lock) => Some(lock),
            None => {
                eprintln!(
                    "hopnet: another instance already owns {}; exiting",
                    data_dir.display()
                );
                return Ok(());
            }
        }
    };

    #[cfg(feature = "gui")]
    {
        run_with_gui().await
    }

    #[cfg(not(feature = "gui"))]
    {
        // Loopback-only plaintext, kernel-assigned by default so a dev copy
        // and a real node never clash (pair with XDG_DATA_HOME for storage
        // isolation). HOPNET_HTTP_PORT pins it for tooling that needs a
        // fixed local port; the network surface is the TLS listener bound
        // inside run_server.
        let port = std::env::var("HOPNET_HTTP_PORT")
            .ok()
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or(0);
        run_server(&format!("127.0.0.1:{}", port)).await
    }
}

/// Tauri IPC command for GUI auto-login.
/// Only callable from the Tauri webview — not exposed over HTTP.
/// Issues a JWT if the node owner has a pre-loaded session (from keychain).
#[cfg(feature = "gui")]
#[tauri::command]
async fn auto_login() -> Result<auth::SignInResponse, String> {
    let state_guard = GUI_APP_STATE.read().await;
    let app_state = state_guard.as_ref().ok_or("Server not ready")?;

    let node_id = app_state
        .get_node_id()
        .map_err(|_| "Node not initialized".to_string())?;
    let user_id = app_state
        .get_user_id()
        .map_err(|_| "Node not initialized".to_string())?;

    // Verify owner session exists (pre-loaded from keychain at startup)
    let session = app_state
        .get_session(user_id)
        .await
        .map_err(|_| "No owner session available".to_string())?;

    let token = auth::encode_jwt_with_duration(
        node_id.to_string(),
        user_id.to_string(),
        session.custody.user().generation(),
        app_state.encoding_key.clone(),
        24,
    )
    .map_err(|_| "JWT encoding failed".to_string())?;

    Ok(auth::SignInResponse { token })
}

#[cfg(feature = "gui")]
async fn run_with_gui() -> Result<(), Box<dyn std::error::Error>> {
    use tauri::{
        Manager, TitleBarStyle, WebviewWindowBuilder,
        menu::{Menu, MenuItem, PredefinedMenuItem},
        tray::TrayIconBuilder,
    };

    // Helper function to create and configure the main window
    fn create_main_window(
        app: &tauri::AppHandle,
        port: u16,
    ) -> Result<tauri::WebviewWindow, Box<dyn std::error::Error>> {
        let win_builder = WebviewWindowBuilder::new(app, "main", tauri::WebviewUrl::default())
            .title("HopNet")
            .inner_size(1200.0, 800.0);

        // Set transparent title bar only when building for macOS
        #[cfg(target_os = "macos")]
        let win_builder = win_builder.title_bar_style(TitleBarStyle::Transparent);

        let window = win_builder.build()?;

        // Set background color only when building for macOS
        #[cfg(target_os = "macos")]
        {
            use cocoa::appkit::{NSColor, NSWindow};
            use cocoa::base::{id, nil};

            let ns_window = window.ns_window().unwrap() as id;
            unsafe {
                let bg_color = NSColor::colorWithRed_green_blue_alpha_(
                    nil,
                    17.0 / 255.0, // #11111b red component (crust)
                    17.0 / 255.0, // #11111b green component (crust)
                    27.0 / 255.0, // #11111b blue component (crust)
                    1.0,
                );
                ns_window.setBackgroundColor_(bg_color);
            }
        }

        // Load the local server
        let url = format!("http://localhost:{}", port);
        window.navigate(url.parse()?)?;

        Ok(window)
    }

    // Start the server in a background task. Bind loopback only with an
    // ephemeral port so multiple HopNet processes can coexist (e.g. dev
    // `cargo run` alongside the installed .app).
    let server_handle = tokio::spawn(async {
        if let Err(e) = run_server("127.0.0.1:0").await {
            tracing::error!("Server error: {}", e);
        }
    });

    // Wait for the listener to publish its kernel-assigned port before
    // navigating the webview, otherwise the load races the bind and fails.
    let port = {
        let mut waited_ms = 0;
        loop {
            let p = ACTUAL_BACKEND_PORT.load(std::sync::atomic::Ordering::SeqCst);
            if p != 0 {
                break p;
            }
            if waited_ms >= 5_000 {
                return Err("server failed to bind within 5s".into());
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
            waited_ms += 20;
        }
    };
    tracing::info!("Tauri webview loading backend on port {}", port);

    // Create Tauri app
    let context = tauri::generate_context!();
    let app = tauri::Builder::default()
        .invoke_handler(tauri::generate_handler![auto_login])
        .setup(move |app| {
            // Use Accessory policy to never show in dock
            #[cfg(target_os = "macos")]
            app.set_activation_policy(tauri::ActivationPolicy::Accessory);
            // Create tray menu with toggle item (text will be updated dynamically)
            let toggle_item =
                MenuItem::with_id(app, "toggle", "Toggle window", true, None::<&str>)?;
            let separator = PredefinedMenuItem::separator(app)?;
            let quit_item = MenuItem::with_id(app, "quit", "Quit", true, None::<&str>)?;

            let menu = Menu::with_items(app, &[&toggle_item, &separator, &quit_item])?;

            // Create tray icon with proper error handling
            let mut tray_builder = TrayIconBuilder::with_id("main_tray").menu(&menu);

            // Load tray icon from icon.png (different from app icon)
            if let Some(resource_path) = app.path().resource_dir().ok() {
                let tray_icon_path = resource_path.join("icons/icon.png");
                if let Ok(icon) = tauri::image::Image::from_path(&tray_icon_path) {
                    // Template mode is what makes the glyph visible on
                    // macOS: the menu bar renders the icon's alpha channel
                    // as a proper light/dark-adaptive template. Without it
                    // a light logo on the light bar is an invisible blank
                    // item — which macOS 26's overflow manager then happily
                    // hides under the notch.
                    tray_builder = tray_builder.icon(icon).icon_as_template(true);
                }
            }

            let toggle_item_ref = toggle_item.clone();
            let port_for_toggle = port;
            let _tray = tray_builder
                .on_menu_event(move |app, event| {
                    match event.id.0.as_str() {
                        "toggle" => {
                            if let Some(window) = app.get_webview_window("main") {
                                // Window exists, close it to free resources
                                if let Err(e) = window.close() {
                                    tracing::error!("Failed to close window: {}", e);
                                }
                            } else {
                                // Window doesn't exist, create it
                                match create_main_window(app, port_for_toggle) {
                                    Ok(window) => {
                                        // Show and focus
                                        if let Err(e) = window.show() {
                                            tracing::error!("Failed to show window: {}", e);
                                        }
                                        if let Err(e) = window.set_focus() {
                                            tracing::error!("Failed to focus window: {}", e);
                                        }
                                    }
                                    Err(e) => {
                                        tracing::error!("Failed to create window: {}", e);
                                    }
                                }
                            }
                        }
                        "quit" => {
                            app.exit(0);
                        }
                        _ => {}
                    }
                })
                .on_tray_icon_event({
                    let app_handle = app.handle().clone();
                    move |_tray, event| {
                        // Update menu text when tray is right-clicked (before menu shows)
                        if let tauri::tray::TrayIconEvent::Click {
                            button: tauri::tray::MouseButton::Right,
                            ..
                        } = event
                        {
                            let text = if app_handle.get_webview_window("main").is_some() {
                                "Close window"
                            } else {
                                "Open window"
                            };
                            if let Err(e) = toggle_item_ref.set_text(text) {
                                tracing::error!("Failed to update menu text: {}", e);
                            }
                        }
                    }
                })
                .build(app)?;

            // Supervised launches (HOPNET_AUTOSTART, set by the launchd
            // agent) start tray-only — the agent runs at every login and a
            // window there would greet the user on each boot. The tray
            // toggle creates the window on demand either way.
            if std::env::var_os("HOPNET_AUTOSTART").is_none() {
                let window = create_main_window(&app.handle(), port)?;

                // Start visible (no dock icon due to Accessory policy)
                window.show()?;
                window.set_focus()?;
            }

            Ok(())
        })
        .build(context)?;

    // Run the Tauri app (this blocks until the app is closed)
    app.run(|app_handle, event| {
        match event {
            tauri::RunEvent::ExitRequested { api, code, .. } => {
                // Only allow exit if explicitly requested (e.g., from tray menu)
                if code != Some(0) {
                    api.prevent_exit();
                }
            }
            tauri::RunEvent::WindowEvent {
                label,
                event: tauri::WindowEvent::CloseRequested { .. },
                ..
            } => {
                // Window close requested - let it close but don't exit app
                if label == "main" {
                    // Window will be destroyed, app continues running
                }
            }
            tauri::RunEvent::MainEventsCleared => {
                // Check if we should exit (no windows and user chose quit)
                // App will keep running as long as tray is active
            }
            _ => {}
        }
    });

    // If we get here, the GUI was closed, so stop the server
    server_handle.abort();

    Ok(())
}

/// The consensus engine's per-vote INFO lines (proposal, each vote,
/// each timeout, ~20 per height at 25 heights a minute) are held at WARN
/// unless the operator names the crate.
const CHATTY_CONSENSUS_CRATES: &[&str] =
    &["arc_malachitebft_core_consensus", "arc_malachitebft_engine"];

/// The tracing filter for this process: `RUST_LOG` as given (default
/// `info`), plus a WARN directive for each chatty consensus crate the
/// operator did not mention. A more specific directive always wins in
/// `EnvFilter`, so `RUST_LOG=info` still shows every hopnet line.
fn log_filter(rust_log: Option<&str>) -> String {
    let base = rust_log
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("info");
    let mut filter = base.to_string();
    for crate_name in CHATTY_CONSENSUS_CRATES {
        if !base.contains(crate_name) {
            filter.push_str(&format!(",{crate_name}=warn"));
        }
    }
    filter
}

#[cfg(test)]
mod log_filter_tests {
    use super::log_filter;

    // Impact: every node logged ~20 consensus INFO lines per height at 25
    // heights a minute, most of what journald stored; operators keep
    // control, the default just stops the chatter.
    // Should: default to info and quieten the consensus crates when
    // RUST_LOG is unset or empty, and keep the operator's filter verbatim
    // in front of the directives.
    // Should not: add a directive for a crate the operator already named.
    #[test]
    fn quiets_consensus_chatter_unless_asked_for() {
        assert_eq!(
            log_filter(None),
            "info,arc_malachitebft_core_consensus=warn,arc_malachitebft_engine=warn"
        );
        assert_eq!(log_filter(Some("  ")), log_filter(None));
        assert_eq!(
            log_filter(Some("warn,hopnet=debug")),
            "warn,hopnet=debug,arc_malachitebft_core_consensus=warn,arc_malachitebft_engine=warn"
        );
        assert_eq!(
            log_filter(Some("info,arc_malachitebft_core_consensus=info")),
            "info,arc_malachitebft_core_consensus=info,arc_malachitebft_engine=warn"
        );
    }
}
