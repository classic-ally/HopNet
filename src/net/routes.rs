use axum::{Json, extract::State, http::StatusCode, response::IntoResponse};
use serde::Serialize;

use crate::AppState;
use crate::types::Node;

#[derive(Serialize)]
pub struct IrohPingAllResponse {
    total_nodes: usize,
    successful: usize,
    failed: usize,
    results: Vec<NodePingResult>,
}

#[derive(Serialize)]
pub struct NodePingResult {
    node_id: i32,
    success: bool,
    latency_ms: Option<f64>,
    error: Option<String>,
}

/// Debug endpoint for testing iroh connectivity to all nodes
/// GET /debug/iroh-ping
pub async fn debug_iroh_ping(State(app_state): State<AppState>) -> impl IntoResponse {
    let my_node_id = app_state.get_node_id().unwrap_or(-1);

    // Get all nodes from database
    let other_nodes: Vec<hopnet_comms::PeerRef> = {
        let conn = match app_state.db_pool.get() {
            Ok(c) => c,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(IrohPingAllResponse {
                        total_nodes: 0,
                        successful: 0,
                        failed: 0,
                        results: vec![NodePingResult {
                            node_id: -1,
                            success: false,
                            latency_ms: None,
                            error: Some(format!("database error: {}", e)),
                        }],
                    }),
                );
            }
        };

        match crate::db::nodes::other_nodes(&conn, my_node_id) {
            Ok(peers) => peers,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(IrohPingAllResponse {
                        total_nodes: 0,
                        successful: 0,
                        failed: 0,
                        results: vec![NodePingResult {
                            node_id: -1,
                            success: false,
                            latency_ms: None,
                            error: Some(format!("query error: {}", e)),
                        }],
                    }),
                );
            }
        }
    };

    // Ping all others in parallel
    let total_nodes = other_nodes.len();

    let mut tasks = Vec::new();
    for peer in other_nodes {
        let comms = app_state.comms.clone();
        let node_id = peer.node_id;

        tasks.push(tokio::spawn(async move {
            match comms.ping(&peer).await {
                Ok(latency_ns) => NodePingResult {
                    node_id,
                    success: true,
                    latency_ms: Some(latency_ns as f64 / 1_000_000.0),
                    error: None,
                },
                Err(e) => NodePingResult {
                    node_id,
                    success: false,
                    latency_ms: None,
                    error: Some(e.to_string()),
                },
            }
        }));
    }

    // Collect results
    let mut results = Vec::with_capacity(tasks.len());
    for task in tasks {
        if let Ok(result) = task.await {
            results.push(result);
        }
    }

    let successful = results.iter().filter(|r| r.success).count();
    let failed = results.iter().filter(|r| !r.success).count();

    (
        StatusCode::OK,
        Json(IrohPingAllResponse {
            total_nodes,
            successful,
            failed,
            results,
        }),
    )
}
