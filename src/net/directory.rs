//! Host implementation of the comms peer directory: peer knowledge is the
//! `transport` keys in `node_keys` (looked up by key id) plus
//! the setup-mode bypass. Injected into `IrohComms` at bind time — the
//! transport's before-registration hook consults it to reject unknown peers
//! before any path registration (no IP disclosure via holepunching), and the
//! accept path uses it to attribute inbound connections to node ids.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use hopnet_comms::{BoxFuture, PeerDirectory};
use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;

pub struct HostPeerDirectory {
    db_pool: Pool<SqliteConnectionManager>,
    /// Whether this node has completed setup (genesis or JoinInfo received).
    /// Shared with the host — when false, all incoming connections are allowed.
    setup_complete: Arc<AtomicBool>,
}

impl HostPeerDirectory {
    pub fn new(db_pool: Pool<SqliteConnectionManager>, setup_complete: Arc<AtomicBool>) -> Self {
        Self {
            db_pool,
            setup_complete,
        }
    }

    /// The registered node whose transport key this endpoint is. Blocking
    /// pool checkout + query: it runs inside iroh's accept machinery on the
    /// net runtime, which must never block (see the PeerDirectory contract /
    /// hopnet_comms::net_rt).
    fn lookup(&self, endpoint: &[u8; 32]) -> BoxFuture<'static, Option<i32>> {
        let endpoint = *endpoint;
        let db_pool = self.db_pool.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || match db_pool.get() {
                Ok(conn) => {
                    crate::db::nodes::node_by_endpoint(&conn, &endpoint).unwrap_or_else(|e| {
                        tracing::error!("peer lookup failed: {e}");
                        None
                    })
                }
                Err(e) => {
                    tracing::error!("failed to get DB connection in peer validator: {}", e);
                    None
                }
            })
            .await
            .unwrap_or(None)
        })
    }
}

impl PeerDirectory for HostPeerDirectory {
    fn is_known(&self, pubkey: &[u8; 32]) -> BoxFuture<'_, bool> {
        // Setup mode: allow all incoming connections before this node has been
        // initialized (received JoinInfo or completed genesis setup). The window
        // is brief and the JoinInfo itself requires the user's private key.
        if !self.setup_complete.load(Ordering::Relaxed) {
            return Box::pin(async { true });
        }

        let node = self.lookup(pubkey);
        Box::pin(async move { node.await.is_some() })
    }

    fn node_id(&self, pubkey: &[u8; 32]) -> BoxFuture<'_, Option<i32>> {
        // The before-registration hook already rejected unknown peers before
        // the connection was established, so this is just for resolving the
        // node_id for logging/routing.
        self.lookup(pubkey)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Impact: this is what admits a peer before iroh registers a path to
    // it; a lookup that misses refuses the whole mesh.
    // Should: name the node an endpoint belongs to.
    // Should not: know an endpoint no node registered.
    #[test]
    fn endpoints_resolve_to_their_node() {
        let state = crate::consensus::tests::create_test_app_state();
        let key = ed25519_dalek::SigningKey::from_bytes(&[5; 32]).verifying_key();
        {
            let conn = state.db_pool.get().unwrap();
            crate::consensus::tests::insert_test_user(&conn, 1);
            crate::db::nodes::insert_node_row(&conn, 7, "n", 1, &crate::types::PubKey(key))
                .unwrap();
        }
        let directory =
            HostPeerDirectory::new(state.db_pool.clone(), Arc::new(AtomicBool::new(true)));
        let rt = crate::consensus::tests::test_iroh_rt();
        rt.block_on(async {
            assert_eq!(directory.node_id(&key.to_bytes()).await, Some(7));
            assert!(directory.is_known(&key.to_bytes()).await);
            assert_eq!(directory.node_id(&[9; 32]).await, None);
            assert!(!directory.is_known(&[9; 32]).await);
        });
    }
}
