use axum::{Json, extract::State, http::StatusCode, response::IntoResponse};
use serde::{Deserialize, Serialize};

use crate::AppState;
use crate::types::{Node, PrivKey};
use crate::{db::User, db::setup};

// Re-export from common crate for API consistency
pub use hopnet_common::setup::InitialSetupPayload;

// ============================================================================
// "setup" scope wire types (coordinator → joining node over the mesh). This
// module owns the payload codec; the server side lives in
// `net::scopes::SetupScope`.
// ============================================================================

#[derive(Serialize, Deserialize, Debug)]
pub struct JoinDeliverRequest {
    pub join_info: crate::types::JoinInfo,
}

/// Wire request for the "setup" scope.
#[derive(Serialize, Deserialize, Debug)]
pub enum SetupRequest {
    /// Deliver JoinInfo to a joining node (coordinator → new node)
    JoinDeliver(JoinDeliverRequest),
}

/// Wire response for the "setup" scope.
#[derive(Serialize, Deserialize, Debug)]
pub enum SetupResponse {
    /// Ack for JoinDeliver
    JoinAck {
        success: bool,
    },
    Error {
        message: String,
    },
}

/// 200 once this node belongs to a mesh, 404 while it can still be set up;
/// the pubkey either way, as `POST /api/nodes` on a mesh member takes it. Asks the flag, not `this_node`: a node whose join
/// must be started over keeps its row, and needs the setup screens.
pub async fn get_setup(State(app_state): State<AppState>) -> impl IntoResponse {
    let status = if app_state
        .setup_complete
        .load(std::sync::atomic::Ordering::Relaxed)
    {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    (status, Json(app_state.public_key.bundle()))
}

/// Who this node is at boot, from what a previous run left behind.
pub enum StartupIdentity {
    /// Never had an identity: mint a key.
    Fresh,
    /// A mesh member.
    Member(crate::db::consensus::StartupState),
    /// Registered, but its first join has not finished: carry on with it.
    Joining {
        node_privkey: PrivKey,
        join_info: crate::types::JoinInfo,
    },
    /// Registered, its join unfinished and its JoinInfo gone (releases up
    /// to 2026.12.1 never saved it): ask for the mesh code again, under the
    /// SAME key, so that adding it again finds the node the mesh knows.
    Rejoin { node_id: i32, node_privkey: PrivKey },
}

/// A join is over once the database holds this node's own `nodes` row; the
/// engine's ordinary catch-up does the rest.
pub fn startup_identity(
    conn: &rusqlite::Connection,
    db_path: &str,
) -> Result<StartupIdentity, crate::db::DatabaseError> {
    let Some((node_id, node_privkey)) = crate::db::consensus::get_this_node(conn)? else {
        clear_pending_join(db_path);
        return Ok(StartupIdentity::Fresh);
    };
    if let Some(user_id) = crate::db::consensus::get_node_owner(conn, node_id)? {
        clear_pending_join(db_path);
        return Ok(StartupIdentity::Member(
            crate::db::consensus::StartupState {
                node_id,
                user_id,
                node_privkey,
            },
        ));
    }
    Ok(match read_pending_join(db_path) {
        Some(join_info) if join_info.node_id == node_id => StartupIdentity::Joining {
            node_privkey,
            join_info,
        },
        _ => StartupIdentity::Rejoin {
            node_id,
            node_privkey,
        },
    })
}

/// The JoinInfo of a join that has not finished, beside the database.
/// Node-local, and holds nothing secret.
const PENDING_JOIN_FILENAME: &str = "join-pending.bin";
/// 1: 2026.12.2, whose JoinInfo held raw keys. Not read: the node is added again.
const PENDING_JOIN_FORMAT: u16 = 2;

fn pending_join_path(db_path: &str) -> std::path::PathBuf {
    std::path::Path::new(db_path).with_file_name(PENDING_JOIN_FILENAME)
}

fn write_pending_join(db_path: &str, join_info: &crate::types::JoinInfo) -> Result<(), String> {
    use std::io::Write as _;
    let path = pending_join_path(db_path);
    let bytes = bincode::serde::encode_to_vec(
        (PENDING_JOIN_FORMAT, join_info),
        bincode::config::standard(),
    )
    .map_err(|e| format!("pending join encode: {e}"))?;
    let tmp = path.with_extension("tmp");
    std::fs::File::create(&tmp)
        .and_then(|mut f| {
            f.write_all(&bytes)?;
            f.sync_all()
        })
        .and_then(|()| std::fs::rename(&tmp, &path))
        .map_err(|e| format!("pending join {}: {e}", path.display()))
}

/// `None` when there is no file, or none this binary can read.
fn read_pending_join(db_path: &str) -> Option<crate::types::JoinInfo> {
    let path = pending_join_path(db_path);
    let bytes = std::fs::read(&path).ok()?;
    let decoded: Result<((u16, crate::types::JoinInfo), usize), _> =
        bincode::serde::decode_from_slice(&bytes, bincode::config::standard());
    match decoded {
        Ok(((PENDING_JOIN_FORMAT, join_info), _)) => Some(join_info),
        _ => {
            tracing::warn!(path = %path.display(), "unreadable pending join: ignoring it");
            None
        }
    }
}

fn clear_pending_join(db_path: &str) {
    let path = pending_join_path(db_path);
    match std::fs::remove_file(&path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => tracing::warn!(path = %path.display(), "pending join removal failed: {e}"),
    }
}

/// Why a join-code entry was refused.
#[derive(Debug)]
pub enum JoinCodeError {
    /// The node is already set up — set-up nodes bind their magic at
    /// boot and never take this path.
    AlreadySetUp,
    /// A DIFFERENT code was already adopted this process lifetime;
    /// restart to re-enter.
    Conflict,
    /// The comms adoption failed (mirrors Conflict at the transport).
    Comms(String),
}

/// The join-code entry seam (RFC-025 S5, §Settled Questions #2): the
/// interactive endpoint and HOPNET_JOIN_CODE both land here. Fresh
/// nodes only; idempotent for the SAME code (the orchestrator may
/// re-POST).
pub async fn adopt_join_code(app_state: &AppState, code: [u8; 4]) -> Result<(), JoinCodeError> {
    if app_state
        .setup_complete
        .load(std::sync::atomic::Ordering::Relaxed)
    {
        return Err(JoinCodeError::AlreadySetUp);
    }
    if app_state.entered_join_code.set(code).is_err()
        && app_state.entered_join_code.get() != Some(&code)
    {
        return Err(JoinCodeError::Conflict);
    }
    app_state
        .comms
        .adopt_magic(code)
        .await
        .map_err(|e| JoinCodeError::Comms(e.to_string()))?;
    tracing::info!(
        code = %hopnet_comms::alpn::format_mesh_code(&code),
        "mesh code adopted — endpoint now serves the mesh's ALPN families"
    );
    Ok(())
}

#[derive(Deserialize)]
pub struct JoinCodeBody {
    pub code: String,
}

/// POST /api/setup/join-code — the interactive (and orchestrator) join
/// seam. Open pre-setup exactly like POST /api/setup: an attacker with
/// HTTP access to a fresh node could feed it a code, but that is the
/// operator's device surface, and it is STRICTLY better than pre-S5,
/// where any JoinDeliver completed with no code at all. Join
/// authorization proper stays with the JoinInfo trust layers (RFC-025
/// §Non-Goals).
pub async fn post_setup_join_code(
    State(app_state): State<AppState>,
    Json(body): Json<JoinCodeBody>,
) -> axum::response::Response {
    let Some(code) = hopnet_comms::alpn::parse_mesh_code(&body.code) else {
        return (
            StatusCode::BAD_REQUEST,
            "not a mesh code (need 8 hex digits, e.g. 9F3A-01CC)",
        )
            .into_response();
    };
    match adopt_join_code(&app_state, code).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(JoinCodeError::AlreadySetUp) => {
            (StatusCode::CONFLICT, "node is already set up").into_response()
        }
        Err(JoinCodeError::Conflict) => (
            StatusCode::CONFLICT,
            "a different mesh code was already entered — restart this node to re-enter",
        )
            .into_response(),
        Err(JoinCodeError::Comms(e)) => (
            StatusCode::CONFLICT,
            format!("mesh identity already settled: {e} — restart this node to re-enter"),
        )
            .into_response(),
    }
}

/// Process JoinInfo received from the coordinator (called from iroh handler).
/// Initializes app state, database, marks setup complete, and spawns catch-up.
pub async fn process_join_info(
    app_state: &AppState,
    join_info: crate::types::JoinInfo,
) -> Result<(), String> {
    tracing::info!(
        "Processing JoinInfo - joining as node_id={}, user_id={}",
        join_info.node_id,
        join_info.user_id
    );

    // Pre-flight (RFC-025 S5): the delivered anchor must match the code
    // the operator entered, BEFORE anything is written. By ALPN
    // construction the coordinator's dial already proved magic
    // agreement, so a mismatch here means a lying or buggy coordinator
    // — the cheap, structured refusal while no state exists (the
    // coordinator's delivery loop gives up on a refusal).
    let Some(entered) = app_state.entered_join_code.get() else {
        return Err(
            "no mesh code entered — a JoinDeliver should be impossible before code entry"
                .to_string(),
        );
    };
    if join_info.anchor[..4] != entered[..] {
        return Err(format!(
            "delivered anchor {} does not match the entered mesh code {}",
            hopnet_comms::alpn::format_mesh_code(
                join_info.anchor[..4].try_into().expect("4-byte truncation")
            ),
            hopnet_comms::alpn::format_mesh_code(entered),
        ));
    }

    // Set user_id and node_id in app state
    app_state
        .user_id
        .set(join_info.user_id)
        .map_err(|_| "Failed to set user_id - already initialized".to_string())?;

    app_state
        .node_id
        .set(join_info.node_id)
        .map_err(|_| "Failed to set node_id - already initialized".to_string())?;

    // Saved BEFORE the identity row: a restart that finds the row must also
    // find what it needs to carry on.
    let db_path = crate::db::shared::get_database_path();
    write_pending_join(&db_path, &join_info)?;

    // Initialize this_node table with identity and keys
    // Sequences, users, nodes, validators will come from genesis replay
    if let Err(e) = setup::initialize_joining_node(
        app_state.db_pool.get(),
        &join_info,
        app_state.private_key.clone(),
    ) {
        clear_pending_join(&db_path);
        return Err(format!("Failed to initialize joining node database: {e:?}"));
    }

    // Before setup reads as complete, or the page would offer a login that
    // can't work yet.
    app_state.first_join.start();

    // Mark setup complete — the peer directory switches to strict mode
    app_state
        .setup_complete
        .store(true, std::sync::atomic::Ordering::Relaxed);

    let node_id = join_info.node_id;
    spawn_join_bootstrap(app_state, join_info);

    tracing::info!("Node {node_id} setup initiated, catch-up running in background");

    Ok(())
}

fn is_member(app_state: &AppState, node_id: i32) -> bool {
    app_state.db_pool.get().is_ok_and(|conn| {
        crate::db::consensus::get_node_owner(&conn, node_id).is_ok_and(|owner| owner.is_some())
    })
}

/// Run the malachite join bootstrap in the background: trusted height-0
/// genesis install (or the epoch join) → engine spawn → decided-value sync
/// to tip. From `process_join_info`, and from the boot of a node whose join
/// had not finished.
///
/// Retries until it succeeds: every step picks up where the last attempt
/// stopped, and nothing else would ever start the join again. Only a mesh
/// that is not the one whose code was entered ends it.
pub fn spawn_join_bootstrap(app_state: &AppState, join_info: crate::types::JoinInfo) {
    const RETRY_FIRST: std::time::Duration = std::time::Duration::from_secs(5);
    const RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(60);
    use crate::consensus::malachite::engine::{JoinError, bootstrap_join};

    // Here too for a join resumed at boot, before its page is served.
    app_state.first_join.start();
    let app_state = app_state.clone();
    tokio::spawn(async move {
        let db_path = crate::db::shared::get_database_path();
        let node_id = join_info.node_id;
        tracing::info!(
            "Starting join bootstrap using {} bootstrap validators",
            join_info.bootstrap_validators.len()
        );

        let mut retry = RETRY_FIRST;
        let reached = loop {
            match bootstrap_join(&app_state, &join_info).await {
                Ok(height) => break height,
                // The install-time anchor check fired (RFC-025 S5): the
                // FETCHED state does not match the entered code — a lying
                // coordinator. Roll the join back so a restart returns this
                // node to fresh (the OnceCells and the adopted magic wedge
                // THIS process; the DB row and the pending file are the only
                // persistent writes).
                Err(e @ JoinError::AnchorMismatch { installed, entered }) => {
                    app_state.first_join.attempt_failed(&e);
                    if let Err(e) = setup::rollback_joining_node(app_state.db_pool.get()) {
                        tracing::error!("join rollback failed: {e:?} — wipe the data dir manually");
                    }
                    clear_pending_join(&db_path);
                    // Back to never-joined: the agreement (if any write
                    // raced ahead) leaves with the membership.
                    crate::regenesis::boot::remove_agreed_version(&db_path);
                    app_state
                        .setup_complete
                        .store(false, std::sync::atomic::Ordering::Relaxed);
                    tracing::error!(
                        installed_anchor = %hopnet_comms::alpn::format_mesh_code(
                            installed[..4].try_into().expect("4-byte truncation")),
                        entered_code = %hopnet_comms::alpn::format_mesh_code(&entered),
                        "join ABORTED: the fetched mesh identity does not match the entered \
                         code (RFC-025). RESTART this node before joining again."
                    );
                    return;
                }
                Err(e) => {
                    tracing::warn!(
                        retry_s = retry.as_secs(),
                        "Join bootstrap attempt failed for node {node_id} (retrying): {e}"
                    );
                    crate::regenesis::join::record_join_failure(&e.to_string());
                    app_state.first_join.attempt_failed(&e);
                    // Its own row is what says a join is over
                    // (`startup_identity`): the accounts are there too, and
                    // the final sync must not keep people out.
                    if is_member(&app_state, node_id) {
                        app_state.first_join.finish();
                    }
                    tokio::time::sleep(retry).await;
                    retry = (retry * 2).min(RETRY_MAX);
                }
            }
        };

        // Joining IS accepting the agreement. An epoch-1 join has no
        // committed version to cite, so the joiner's binary stamps
        // (delivery rode the locked class — both ends provably run the
        // same release); an epoch>=2 join already stamped the record's
        // required version, and this rewrite is byte-identical (the
        // join version gate enforces equality).
        crate::regenesis::boot::write_agreed_version(
            &db_path,
            crate::version::effective_running_code(),
        );
        clear_pending_join(&db_path);
        app_state.first_join.finish();

        // Mesh-initiated seating (RFC-CONSENSUS-002 S5): the joining node
        // never requests a seat — it registers, syncs, answers probes, and
        // waits to be noticed by the seat-proposal scan on the validators.
        tracing::info!(
            "Join bootstrap complete for node {node_id} (height {reached}); pooled, awaiting mesh seating"
        );
    });
}

// full setup from scratch (genesis node)
pub async fn post_setup(
    State(app_state): State<AppState>,
    Json(payload): Json<InitialSetupPayload>,
) -> Result<(StatusCode, Json<hopnet_common::setup::PassphraseResponse>), StatusCode> {
    let passphrase = crate::passphrase::generate_passphrase();

    // Wrap the new identity key with the passphrase (3-5s Argon2id)
    let passphrase_clone = passphrase.clone();
    let wrap_result = tokio::task::spawn_blocking(move || {
        let custody = hopnet_crypto::UserCustody::generate();
        let wrap = custody.wrap_for_passphrase(&passphrase_clone)?;
        Ok::<_, hopnet_crypto::CryptoError>((custody, wrap))
    })
    .await;

    let (custody, wrap) = match wrap_result {
        Ok(Ok(result)) => result,
        _ => return Err(StatusCode::INTERNAL_SERVER_ERROR),
    };
    let (pubkey, x25519_pubkey) =
        crate::auth::user_public_keys(&custody).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // Capture username before moving payload fields
    #[cfg(target_os = "macos")]
    let username_for_fileprovider = payload.username.clone();

    let user = User::new(
        0, // Will be generated by the database
        payload.username,
        pubkey,
        x25519_pubkey,
        wrap.encrypted,
        wrap.salt,
    );

    let node = Node {
        node_id: 0, // Will be generated by the database
        name: payload.node_name,
        owner: 0, // Will be set to the generated user_id
        pubkey: app_state.public_key.bundle(),
    };

    match setup::post_initial_setup(&app_state, user, node) {
        Ok((user_id, node_id)) => {
            // Set the generated user_id and node_id in app state
            app_state
                .user_id
                .set(user_id)
                .map_err(|_| StatusCode::CONFLICT)?; // Already initialized
            app_state
                .node_id
                .set(node_id)
                .map_err(|_| StatusCode::CONFLICT)?; // Already initialized

            // Populate session store for genesis session (no expiry)
            let session = crate::auth::SessionEntry::new(
                custody,
                chrono::Utc::now() + chrono::Duration::hours(876000),
            )
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            app_state.open_session(user_id, session).await;

            // Mark setup complete — the peer directory switches to strict mode
            app_state
                .setup_complete
                .store(true, std::sync::atomic::Ordering::Relaxed);

            // Founding a mesh IS the version agreement: epoch 1 records
            // no version in committed state, so the coordinator's own
            // binary stamps the agreed-version marker.
            crate::regenesis::boot::write_agreed_version(
                &crate::db::shared::get_database_path(),
                crate::version::effective_running_code(),
            );

            // The genesis node minted the mesh identity THIS instant —
            // adopt it on the live endpoint (RFC-025 S5). Without this
            // the coordinator stays deferred (TLS-dead, dials erroring)
            // until its next restart, and no node could ever be added.
            {
                let magic = app_state
                    .db_pool
                    .get()
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
                    .and_then(|conn| {
                        crate::regenesis::genesis::mesh_magic(&conn, &crate::paths::data_dir())
                            .map_err(|e| {
                                tracing::error!("mesh magic after genesis: {e}");
                                StatusCode::INTERNAL_SERVER_ERROR
                            })
                    })?;
                app_state.comms.adopt_magic(magic).await.map_err(|e| {
                    tracing::error!("adopting the genesis mesh magic: {e}");
                    StatusCode::INTERNAL_SERVER_ERROR
                })?;
                tracing::info!(
                    code = %hopnet_comms::alpn::format_mesh_code(&magic),
                    "mesh identity minted and adopted at genesis"
                );
            }

            // Genesis is installed and identity set — start the consensus
            // engine (paused on-demand at height 1 until work arrives).
            if let Err(e) = crate::consensus::malachite::engine::spawn_engine(&app_state) {
                tracing::error!("failed to start consensus engine after genesis: {e}");
                return Err(StatusCode::INTERNAL_SERVER_ERROR);
            }

            // Register FileProvider domain with macOS using the setup username
            // Skip registration in test mode since we test FileProvider functionality directly
            #[cfg(target_os = "macos")]
            {
                if !app_state.test_mode {
                    let username = username_for_fileprovider;
                    tokio::spawn(async move {
                        if let Err(e) =
                            crate::fileprovider::domain::register_fileprovider_domain(&username)
                                .await
                        {
                            tracing::warn!("Failed to register FileProvider domain: {}", e);
                        } else {
                            tracing::info!("FileProvider domain registration completed");
                        }
                    });
                } else {
                    tracing::info!("Skipping FileProvider domain registration in test mode");
                }
            }

            // Register a FileProvider device token so the extension can authenticate
            #[cfg(all(target_os = "macos", not(debug_assertions)))]
            {
                if !app_state.test_mode {
                    let app_state_clone = app_state.clone();
                    tokio::spawn(async move {
                        if let Err(e) = crate::devices::routes::ensure_fileprovider_device_token(
                            &app_state_clone,
                            user_id,
                        )
                        .await
                        {
                            tracing::warn!(
                                "Failed to register FileProvider device token at setup: {:?}",
                                e
                            );
                        }
                        // Photo ingress deliberately NOT provisioned here:
                        // minting is enablement-gated behind the
                        // /photo-ingress/enable route (a fresh node cannot
                        // already be enabled).
                    });
                }
            }

            Ok((
                StatusCode::CREATED,
                Json(hopnet_common::setup::PassphraseResponse { passphrase }),
            ))
        }
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::tests::{MockNode, TEST_MESH_MAGIC};

    fn join_info(node: &MockNode) -> crate::types::JoinInfo {
        let mut anchor = [7u8; 32];
        anchor[..4].copy_from_slice(&TEST_MESH_MAGIC);
        crate::types::JoinInfo {
            node_id: node.node_id,
            user_id: 0,
            bootstrap_validators: vec![Node {
                node_id: 0,
                name: "laptop".to_string(),
                owner: 0,
                pubkey: node.verifying_key.bundle(),
            }],
            quorum_profile: "majority".to_string(),
            epoch: 21,
            anchor,
        }
    }

    fn save_identity(node: &MockNode) {
        setup::initialize_joining_node(
            node.app_state.db_pool.get(),
            &join_info(node),
            node.signing_key.clone(),
        )
        .unwrap();
    }

    fn identity(node: &MockNode, db_path: &str) -> StartupIdentity {
        startup_identity(&node.app_state.db_pool.get().unwrap(), db_path).unwrap()
    }

    // Impact: a node registered on 2026.12.1 whose first join failed came
    // back from a restart with a new key, which the mesh had never seen.
    // Should: read as fresh with no saved identity, and drop a stale
    // pending join.
    // Should: ask to be added again, under the saved key, when the JoinInfo
    // is gone.
    // Should: carry on with the saved JoinInfo and key when it is there.
    // Should: read as a member once its own node row arrives.
    #[test]
    fn a_restart_picks_up_what_the_join_left_behind() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir
            .path()
            .join("database.db")
            .to_string_lossy()
            .into_owned();
        let node = MockNode::new(4);
        let saved_key = node.signing_key.0.to_bytes();

        write_pending_join(&db_path, &join_info(&node)).unwrap();
        assert!(matches!(identity(&node, &db_path), StartupIdentity::Fresh));
        assert!(read_pending_join(&db_path).is_none(), "stale file dropped");

        save_identity(&node);
        match identity(&node, &db_path) {
            StartupIdentity::Rejoin {
                node_id,
                node_privkey,
            } => {
                assert_eq!(node_id, 4);
                assert_eq!(node_privkey.0.to_bytes(), saved_key);
            }
            _ => panic!("expected Rejoin"),
        }

        write_pending_join(&db_path, &join_info(&node)).unwrap();
        match identity(&node, &db_path) {
            StartupIdentity::Joining {
                node_privkey,
                join_info,
            } => {
                assert_eq!(node_privkey.0.to_bytes(), saved_key);
                assert_eq!((join_info.node_id, join_info.epoch), (4, 21));
                assert_eq!(join_info.anchor_code(), TEST_MESH_MAGIC);
            }
            _ => panic!("expected Joining"),
        }

        {
            let conn = node.app_state.db_pool.get().unwrap();
            conn.execute_batch("PRAGMA foreign_keys = OFF;").unwrap();
            conn.execute(
                "INSERT INTO nodes (node_id, name, owner, pubkey) VALUES (4, 'nas', 3, ?)",
                [&node.verifying_key],
            )
            .unwrap();
        }
        match identity(&node, &db_path) {
            StartupIdentity::Member(state) => {
                assert_eq!((state.node_id, state.user_id), (4, 3));
                assert_eq!(state.node_privkey.0.to_bytes(), saved_key);
            }
            _ => panic!("expected Member"),
        }
        assert!(read_pending_join(&db_path).is_none(), "the join is over");
    }

    // Should: fall back to being added again when the saved join is damaged,
    // written by a release that spelled it differently, or for another node id.
    #[test]
    fn an_unusable_pending_join_is_not_resumed() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir
            .path()
            .join("database.db")
            .to_string_lossy()
            .into_owned();
        let node = MockNode::new(4);
        save_identity(&node);

        std::fs::write(pending_join_path(&db_path), b"\x01").unwrap();
        assert!(matches!(
            identity(&node, &db_path),
            StartupIdentity::Rejoin { .. }
        ));

        // As 2026.12.2 left it, whose nodes had raw keys.
        let join =
            bincode::serde::encode_to_vec((1u16, join_info(&node)), bincode::config::standard());
        std::fs::write(pending_join_path(&db_path), join.unwrap()).unwrap();
        assert!(matches!(
            identity(&node, &db_path),
            StartupIdentity::Rejoin { .. }
        ));

        let mut other = join_info(&node);
        other.node_id = 9;
        write_pending_join(&db_path, &other).unwrap();
        assert!(matches!(
            identity(&node, &db_path),
            StartupIdentity::Rejoin { .. }
        ));
    }

    // Impact: the saved key IS the node; overwriting it loses the identity
    // the mesh knows.
    // Should: accept being added again with the same key.
    // Should not: let another key replace the saved one.
    #[test]
    fn rejoining_keeps_the_saved_key() {
        let node = MockNode::new(4);
        let stranger = MockNode::new(4);
        save_identity(&node);
        save_identity(&node);

        assert!(
            setup::initialize_joining_node(
                node.app_state.db_pool.get(),
                &join_info(&node),
                stranger.signing_key.clone(),
            )
            .is_err()
        );
        let conn = node.app_state.db_pool.get().unwrap();
        let (_, key) = crate::db::consensus::get_this_node(&conn).unwrap().unwrap();
        assert_eq!(key.0.to_bytes(), node.signing_key.0.to_bytes());
    }
}
