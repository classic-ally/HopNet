//! `hopnet health` and `GET /api/health` (RFC-029 §`hopnet health`).
//!
//! The image's healthcheck: is the node answering on its own TLS port?
//! Unauthenticated on purpose (a JWT key is minted per boot, so no
//! outside process could hold one), and therefore says only the version
//! and whether the node is parked, never why (the reason stays behind
//! auth in `regenesis-status`), and how far a first join has got, for the
//! page of a node nobody can log in to yet. A parked node is healthy: parking is a
//! state for a human, and an auto-heal restart would only lose its logs.

use std::time::Duration;

use axum::{Json, extract::State};
use serde::{Deserialize, Serialize};

use crate::first_join::JoinProgress;

/// The node's own TLS port unless `HOPNET_HTTPS_PORT` moves it (as in
/// `main.rs`).
const DEFAULT_HTTPS_PORT: u16 = 34632;
const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Serialize, Deserialize)]
pub struct HealthView {
    pub version: String,
    pub parked: bool,
    /// A node still on its first join, which nobody can log in to yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub joining: Option<JoinProgress>,
}

/// `GET /api/health`.
pub async fn get_health(State(app_state): State<crate::AppState>) -> Json<HealthView> {
    Json(HealthView {
        version: crate::version::running_version_str().to_string(),
        parked: crate::regenesis::boot::boundary_error().is_some(),
        joining: app_state.first_join.progress(),
    })
}

/// `hopnet health`: 0 when the node answers, 1 otherwise.
pub async fn main_health() -> i32 {
    match check().await {
        Ok(line) => {
            println!("hopnet health: {line}");
            0
        }
        Err(e) => {
            eprintln!("hopnet health: {e}");
            1
        }
    }
}

async fn check() -> Result<String, String> {
    let port = std::env::var("HOPNET_HTTPS_PORT")
        .ok()
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(DEFAULT_HTTPS_PORT);
    let pin = crate::tls::stored_spki(&crate::paths::tls_dir())?;
    let client = reqwest::Client::builder()
        .use_preconfigured_tls(crate::tls::pinned_client_config(&pin)?)
        .timeout(TIMEOUT)
        .no_proxy()
        .build()
        .map_err(|e| format!("client: {e}"))?;
    let response = client
        .get(format!("https://127.0.0.1:{port}/api/health"))
        .send()
        .await
        .map_err(|e| format!("no answer on port {port}: {e}"))?;
    match response.status() {
        reqwest::StatusCode::OK => {
            let view: HealthView = response
                .json()
                .await
                .map_err(|e| format!("unreadable answer: {e}"))?;
            Ok(format!(
                "v{} answering{}",
                view.version,
                if view.parked { ", parked" } else { "" }
            ))
        }
        // The load-shed gate: busy, but answering.
        reqwest::StatusCode::SERVICE_UNAVAILABLE => Ok("answering, shedding load".into()),
        status => Err(format!("answered {status}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::tests::MockNode;

    // Impact: anyone who can reach the node reads this, logged in or not.
    // Should: give a joining node's stage and percentage.
    // Should not: say anything else about the join, nor mention one when
    // there is none.
    #[test]
    fn health_says_only_how_far_a_first_join_is() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let node = MockNode::new(4);
        let joining = || {
            let Json(view) = rt.block_on(get_health(State(node.app_state.clone())));
            serde_json::to_value(view).unwrap().get("joining").cloned()
        };
        assert_eq!(joining(), None);

        node.app_state.first_join.start();
        assert_eq!(
            joining(),
            Some(serde_json::json!({ "stage": "connecting" }))
        );
        node.app_state.first_join.downloading(62, 100);
        assert_eq!(
            joining(),
            Some(serde_json::json!({ "stage": "downloading", "percent": 62 }))
        );
        node.app_state.first_join.finish();
        assert_eq!(joining(), None);
    }
}
