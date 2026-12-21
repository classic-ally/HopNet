//! `hopnet health` and `GET /api/health` (RFC-029 §`hopnet health`).
//!
//! The image's healthcheck: is the node answering on its own TLS port?
//! Unauthenticated on purpose (a JWT key is minted per boot, so no
//! outside process could hold one), and therefore says only the version
//! and whether the node is parked, never why: the reason stays behind
//! auth in `regenesis-status`. A parked node is healthy: parking is a
//! state for a human, and an auto-heal restart would only lose its logs.

use std::time::Duration;

use axum::Json;
use serde::{Deserialize, Serialize};

/// The node's own TLS port unless `HOPNET_HTTPS_PORT` moves it (as in
/// `main.rs`).
const DEFAULT_HTTPS_PORT: u16 = 34632;
const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Serialize, Deserialize)]
pub struct HealthView {
    pub version: String,
    pub parked: bool,
}

/// `GET /api/health`.
pub async fn get_health() -> Json<HealthView> {
    Json(HealthView {
        version: crate::version::running_version_str().to_string(),
        parked: crate::regenesis::boot::boundary_error().is_some(),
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
