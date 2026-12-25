use std::time::Duration;

use axum::{Extension, Json, extract::State, http::StatusCode, response::IntoResponse};
use bincode::config;
use serde::Deserialize;

use hopnet_comms::Rpc;

use crate::AppState;
use crate::setup::{JoinDeliverRequest, SetupRequest, SetupResponse};
use crate::{consensus::types::Transaction, db::nodes, types::Node};

/// API payload for adding a new node (no ip/port needed — iroh uses pubkey-based addressing)
#[derive(Deserialize)]
pub struct NodeRegistration {
    pub name: String,
    pub owner: i32,
    /// As the joining node shows it: suite-tagged, hex.
    pub pubkey: hopnet_crypto::PublicKeyBundle,
}

pub async fn get_nodes(State(app_state): State<AppState>) -> impl IntoResponse {
    match nodes::get_nodes(app_state.db_pool.get()) {
        Ok(nodes) => (StatusCode::OK, Json(nodes)),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(Vec::<Node>::new())),
    }
}

// route to add a new node
pub async fn post_nodes(
    State(app_state): State<AppState>,
    Extension(uid): Extension<i32>,
    Json(payload): Json<NodeRegistration>,
) -> impl IntoResponse {
    // check if uid matches requester
    if uid != payload.owner {
        return StatusCode::FORBIDDEN;
    }

    // check if the session has user keys (our node needs to be set up)
    let session = match app_state.get_session(uid).await {
        Ok(s) => s,
        Err(_) => return StatusCode::NOT_ACCEPTABLE,
    };

    ///////////////
    // 1. Verify new node is reachable via iroh (replaces HTTP ping check).
    //    The iroh connection proves reachability AND pubkey ownership via
    //    TLS handshake — and, over the LOCKED family (RFC-025 S5),
    //    same-mesh membership: completing TLS on the locked ALPN proves
    //    the joiner adopted OUR mesh code at OUR exact release. A
    //    wrong-code or code-less node fails HERE with 504 — the RFC's
    //    visible timeout — before any node row is committed (a compat
    //    ping proves the mesh but not the release: a node one release
    //    behind still answers it, and would become a zombie
    //    registration).
    ///////////////
    let Some(peer_pubkey) =
        crate::types::PubKey::from_bundle(&payload.pubkey).map(|key| key.0.to_bytes())
    else {
        tracing::warn!(
            "Rejecting node registration: unusable key {:?}",
            payload.pubkey
        );
        return StatusCode::UNPROCESSABLE_ENTITY;
    };
    let ping_peer = hopnet_comms::PeerRef {
        node_id: -1,
        pubkey: peer_pubkey,
    };

    // Retry ping with backoff — iroh discovery (pkarr DNS) can take time for new nodes
    let mut ping_ok = false;
    for attempt in 0..6 {
        match app_state.comms.ping_locked(&ping_peer).await {
            Ok(_rtt) => {
                tracing::info!("Successfully pinged new node via iroh (pubkey verified by TLS)");
                ping_ok = true;
                break;
            }
            Err(e) => {
                if attempt < 5 {
                    tracing::warn!("Ping attempt {} failed (retrying): {}", attempt + 1, e);
                    tokio::time::sleep(Duration::from_secs(2)).await;
                } else {
                    tracing::error!(
                        "Failed to reach new node via iroh after {} attempts: {}",
                        attempt + 1,
                        e
                    );
                }
            }
        }
    }
    if !ping_ok {
        return StatusCode::GATEWAY_TIMEOUT;
    }

    ///////////////
    // 2. A key the mesh already knows is a node whose join never finished:
    //    redeliver to its owner. Otherwise pick the next node ID. One
    //    connection checkout for both, to avoid pool contention.
    ///////////////
    let (registered, next_id) = {
        let conn = match app_state.db_pool.get() {
            Ok(c) => c,
            Err(_) => return StatusCode::TOO_MANY_REQUESTS,
        };
        let registered = match registered_node(&conn, &peer_pubkey, uid) {
            Ok(node) => node,
            Err(status) => return status,
        };
        match nodes::get_next_node_id_conn(&conn) {
            Ok(id) => (registered, id),
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR,
        }
    };
    if let Some(node) = registered {
        return redeliver_join_info(&app_state, &node, peer_pubkey).await;
    }
    let complete_node = Node {
        node_id: next_id,
        name: payload.name.clone(),
        owner: payload.owner,
        pubkey: payload.pubkey,
    };

    ///////////////
    // 3. Submit node addition to consensus
    ///////////////

    // Encode the complete node for consensus transaction
    match bincode::serde::encode_to_vec(&complete_node, config::standard()) {
        Ok(encoded_node) => {
            let transaction = match crate::consensus::dispatch::create_signed_user_transaction(
                &app_state,
                "insert_node".to_string(),
                encoded_node,
                uid,
            )
            .await
            {
                Ok(tx) => tx,
                Err(_) => return StatusCode::INTERNAL_SERVER_ERROR,
            };
            // Submit to consensus queue
            match app_state.consensus_queue.submit(transaction).await {
                Ok(()) => {
                    tracing::info!(
                        "Consensus succeeded for node {}, waiting for database commit",
                        complete_node.node_id
                    );

                    // Poll database to confirm node was committed before proceeding to sync
                    let mut attempts = 0;
                    const MAX_ATTEMPTS: u32 = 50; // 5 seconds max wait
                    const POLL_INTERVAL_MS: u64 = 100;

                    loop {
                        match nodes::node_exists(app_state.db_pool.get(), complete_node.node_id) {
                            Ok(true) => {
                                tracing::info!(
                                    "Node {} confirmed in database after {} attempts",
                                    complete_node.node_id,
                                    attempts
                                );
                                break;
                            }
                            Ok(false) => {
                                attempts += 1;
                                if attempts >= MAX_ATTEMPTS {
                                    tracing::error!(
                                        "Node {} was not committed to database after {} attempts",
                                        complete_node.node_id,
                                        MAX_ATTEMPTS
                                    );
                                    return StatusCode::INTERNAL_SERVER_ERROR;
                                }
                                tokio::time::sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
                            }
                            Err(e) => {
                                tracing::error!("Database error checking node existence: {:?}", e);
                                return StatusCode::INTERNAL_SERVER_ERROR;
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::error!(
                        "Consensus failed for node {}: {:?}",
                        complete_node.node_id,
                        e
                    );
                    return StatusCode::INTERNAL_SERVER_ERROR;
                }
            }
        }
        Err(_) => {
            return StatusCode::INTERNAL_SERVER_ERROR;
        }
    }

    ///////////////
    // 4. Post-consensus: Create JoinInfo and send to joining node via iroh
    ///////////////
    let join_info = match join_info_for(&app_state, &complete_node) {
        Ok(info) => info,
        Err(status) => return status,
    };

    ///////////////
    // 5. Deliver JoinInfo to the joining node via iroh — ASYNC with retries.
    // The node row is already committed through consensus; transient transport
    // failures (relay warm-up, holepunching) must not fail the registration.
    // The joining node stays passive until JoinInfo arrives, so retrying for
    // a few minutes is safe and idempotent (initialize_joining_node conflicts
    // are handled on its side by the setup-complete check).
    ///////////////
    tracing::info!(
        "Registering node {} complete; delivering JoinInfo in background ({} bootstrap validators)",
        complete_node.node_id,
        join_info.bootstrap_validators.len()
    );

    let comms = app_state.comms.clone();
    let node_id = complete_node.node_id;
    let deliver_peer = hopnet_comms::PeerRef {
        node_id,
        pubkey: peer_pubkey,
    };
    tokio::spawn(async move {
        const ATTEMPTS: u32 = 10;
        const RETRY_DELAY: Duration = Duration::from_secs(15);
        for attempt in 1..=ATTEMPTS {
            match deliver_join_info(&comms, &deliver_peer, &join_info).await {
                Ok(SetupResponse::JoinAck { success: true }) => {
                    tracing::info!(
                        "Node {node_id} accepted JoinInfo (attempt {attempt}), bootstrap running"
                    );
                    return;
                }
                Ok(SetupResponse::Error { message }) => {
                    // The node answered and refused — retrying won't help.
                    tracing::error!("Node {node_id} rejected JoinInfo: {message}");
                    return;
                }
                Ok(other) => {
                    tracing::warn!(
                        "Unexpected JoinInfo response from node {node_id} (attempt {attempt}): {other:?}"
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        "JoinInfo delivery to node {node_id} failed (attempt {attempt}/{ATTEMPTS}): {e}"
                    );
                    comms.remove_connection(node_id).await;
                }
            }
            tokio::time::sleep(RETRY_DELAY).await;
        }
        tracing::error!(
            "JoinInfo delivery to node {node_id} gave up after {ATTEMPTS} attempts — add the node again to redeliver"
        );
    });

    StatusCode::CREATED
}

/// The node already registered with this key, for its owner alone: anyone
/// else adding it is refused.
fn registered_node(
    conn: &rusqlite::Connection,
    endpoint: &[u8; 32],
    uid: i32,
) -> Result<Option<Node>, StatusCode> {
    match nodes::get_node_by_endpoint(conn, endpoint) {
        Ok(Some(node)) if node.owner != uid => {
            tracing::warn!(
                "Rejecting node registration: key of node {} is registered to another user",
                node.node_id
            );
            Err(StatusCode::CONFLICT)
        }
        Ok(node) => Ok(node),
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

/// Adding a node the mesh already knows: its first join never finished
/// (or its JoinInfo never arrived), so hand it the identity it already
/// has. Nothing is written here — same node id, no transaction.
///
/// The caller has pinged it on the locked class, which proves it holds
/// this key and entered our mesh code. The answer is awaited, unlike a new
/// registration's: a working member refuses, and the user should see that.
async fn redeliver_join_info(app_state: &AppState, node: &Node, endpoint: [u8; 32]) -> StatusCode {
    let join_info = match join_info_for(app_state, node) {
        Ok(info) => info,
        Err(status) => return status,
    };
    let node_id = node.node_id;
    let peer = hopnet_comms::PeerRef {
        node_id,
        pubkey: endpoint,
    };
    match deliver_join_info(&app_state.comms, &peer, &join_info).await {
        Ok(SetupResponse::JoinAck { success: true }) => {
            tracing::info!("Node {node_id} was already registered: it accepted its JoinInfo again");
            StatusCode::OK
        }
        Ok(other) => {
            tracing::warn!("Node {node_id} is already registered and refused to rejoin: {other:?}");
            StatusCode::CONFLICT
        }
        Err(e) => {
            tracing::warn!("JoinInfo redelivery to node {node_id} failed: {e}");
            app_state.comms.remove_connection(node_id).await;
            StatusCode::GATEWAY_TIMEOUT
        }
    }
}

async fn deliver_join_info(
    comms: &hopnet_comms::IrohComms,
    peer: &hopnet_comms::PeerRef,
    join_info: &crate::types::JoinInfo,
) -> Result<SetupResponse, hopnet_comms::CommsError> {
    let payload = crate::net::encode_payload(&SetupRequest::JoinDeliver(JoinDeliverRequest {
        join_info: join_info.clone(),
    }));
    comms
        .rpc(peer, "setup", payload, Duration::from_secs(30))
        .await
        .and_then(|bytes| crate::net::decode_payload::<SetupResponse>(&bytes))
}

/// What `node` needs to join the mesh as it stands now, read on a single
/// connection checkout.
fn join_info_for(app_state: &AppState, node: &Node) -> Result<crate::types::JoinInfo, StatusCode> {
    const FAILED: StatusCode = StatusCode::INTERNAL_SERVER_ERROR;
    let conn = app_state.db_pool.get().map_err(|_| FAILED)?;
    // The anchor (epoch-1) chain id rides JoinInfo so the joiner can
    // pre-flight its entered mesh code before writing anything
    // (RFC-025 S5).
    let anchor = crate::regenesis::genesis::anchor_chain_id(&conn, &crate::paths::data_dir())
        .map_err(|e| {
            tracing::error!("anchor chain id for JoinInfo: {e}");
            FAILED
        })?;
    let quorum_profile =
        hopnet_consensus::store::meta_get(&conn, hopnet_consensus::store::META_QUORUM_PROFILE)
            .ok()
            .flatten()
            .and_then(|b| String::from_utf8(b).ok())
            .unwrap_or_else(|| "bft".to_string());
    let height = crate::db::consensus::get_current_consensus_height(&conn).map_err(|e| {
        tracing::error!("Failed to get consensus height: {:?}", e);
        FAILED
    })?;
    let mut bootstrap_validators = crate::db::consensus::get_validators_with_conn(&conn, height)
        .map_err(|e| {
            tracing::error!("Failed to get validators for bootstrap: {:?}", e);
            FAILED
        })?;
    // The joiner dials these before it holds any table to look a transport key
    // up in, so each row carries that key.
    for validator in &mut bootstrap_validators {
        match nodes::transport_endpoint_id(&conn, validator.node_id) {
            Ok(Some(key)) => validator.pubkey = hopnet_crypto::PublicKeyBundle::ed25519_v1(key),
            other => {
                tracing::error!("Transport key of node {}: {other:?}", validator.node_id);
                return Err(FAILED);
            }
        }
    }
    Ok(crate::types::JoinInfo {
        node_id: node.node_id,
        user_id: node.owner,
        bootstrap_validators,
        quorum_profile,
        epoch: crate::regenesis::genesis::current_epoch(&conn),
        anchor,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::tests::MockNode;

    // Impact: re-adding hands out an existing node's identity, so it must
    // stay with the user who registered the node.
    // Should: find a registered node by its key, with the id it already has.
    // Should: refuse a key registered to another user.
    // Should not: claim a key nobody registered.
    #[test]
    fn a_registered_key_is_found_for_its_owner_only() {
        let node = MockNode::new(4);
        let stranger = MockNode::new(5);
        let conn = node.app_state.db_pool.get().unwrap();
        let key = |node: &MockNode| node.verifying_key.0.to_bytes();
        conn.execute_batch("PRAGMA foreign_keys = OFF;").unwrap();
        nodes::insert_node_row(&conn, 4, "nas", 0, &node.verifying_key).unwrap();

        let found = registered_node(&conn, &key(&node), 0)
            .unwrap()
            .expect("registered");
        assert_eq!(found.node_id, 4);
        assert_eq!(
            registered_node(&conn, &key(&node), 1).unwrap_err(),
            StatusCode::CONFLICT
        );
        assert!(
            registered_node(&conn, &key(&stranger), 0)
                .unwrap()
                .is_none()
        );
    }
}

#[cfg(test)]
mod golden {
    use super::*;
    use crate::types::SigningKey;

    // Impact: the key is copied by hand or QR code from `GET /api/setup` on
    // the joining node, so both ends must agree on its spelling.
    // Should: accept the name, the owner and the suite-tagged key as hex.
    #[test]
    fn node_registration_golden_json() {
        let reg: NodeRegistration = serde_json::from_str(
            r#"{"name":"n2","owner":1,"pubkey":"0001ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c"}"#,
        )
        .unwrap();
        assert_eq!(reg.name, "n2");
        assert_eq!(reg.owner, 1);
        assert_eq!(
            reg.pubkey,
            crate::types::PubKey(SigningKey::from_bytes(&[7; 32]).verifying_key()).bundle()
        );
    }
}
