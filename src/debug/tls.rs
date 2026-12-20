//! Negotiated TLS key exchange groups, node side (RFC-028 §Transport).
//!
//! `GET /api/debug/tls` (owner only) reports, since boot:
//! - `iroh`: node↔node handshakes per direction and negotiated group;
//! - `https`: pinned-HTTPS handshakes per negotiated group;
//! - `devices`: the last group each paired device connected with,
//!   classical first. These are the devices a hybrid-only cut would refuse.
//!
//! Instrumentation only: nothing here changes what any handshake accepts.

use axum::{
    Extension, Json,
    extract::State,
    response::{IntoResponse, Response},
};
use hopnet_comms::kx::KxCount;

use crate::AppState;

#[derive(Debug, serde::Serialize)]
struct KxRow {
    direction: &'static str,
    group: String,
    hybrid: bool,
    count: u64,
}

impl From<KxCount> for KxRow {
    fn from(c: KxCount) -> Self {
        Self {
            direction: c.direction,
            group: c.group,
            hybrid: c.hybrid,
            count: c.count,
        }
    }
}

#[derive(Debug, serde::Serialize)]
struct TlsReport {
    iroh: Vec<KxRow>,
    https: Vec<KxRow>,
    devices: Vec<crate::tls::DeviceKx>,
}

fn report() -> TlsReport {
    TlsReport {
        iroh: hopnet_comms::kx::iroh_kx_snapshot()
            .into_iter()
            .map(KxRow::from)
            .collect(),
        https: crate::tls::HTTPS_KX
            .snapshot()
            .into_iter()
            .map(KxRow::from)
            .collect(),
        devices: crate::tls::device_kx_snapshot(),
    }
}

pub async fn get_tls_kx(
    State(app_state): State<AppState>,
    Extension(uid): Extension<i32>,
) -> Response {
    if let Err(status) = crate::auth::require_owner(&app_state, uid) {
        return status.into_response();
    }
    Json(report()).into_response()
}
