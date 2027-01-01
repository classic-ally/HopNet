//! What is still sealed classically (RFC-028 §Migration).
//!
//! `GET /api/debug/suites` (owner only) reports, from the replicated tables:
//! - `classical_users`: who has yet to change their passphrase;
//! - `uncommitted_users`, `uncommitted_nodes`: who has no commitment to the
//!   keys they will sign with (Phase 4b);
//! - `classical_groups`: how many libraries, or the mesh itself, seal to an
//!   X25519 key;
//! - `grants`: stored grants by holder, those under X25519 and those under
//!   X-Wing.
//!
//! X25519 can only be dropped once nothing here is classical.

use std::collections::BTreeMap;

use axum::{
    Extension, Json,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use hopnet_crypto::{KemSuite, PublicKeyBundle};
use hopnet_projection::{rekey, user_keys};
use hopnet_storage::groups;
use rusqlite::Connection;

use crate::AppState;
use crate::db::{DatabaseError, commitments};

#[derive(Debug, Default, PartialEq, serde::Serialize)]
struct Grants {
    classical: u64,
    hybrid: u64,
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct SuitesReport {
    classical_users: Vec<String>,
    uncommitted_users: Vec<String>,
    uncommitted_nodes: Vec<String>,
    classical_groups: usize,
    grants: BTreeMap<&'static str, Grants>,
}

pub(crate) fn report(conn: &Connection) -> Result<SuitesReport, DatabaseError> {
    let classical = |key: &PublicKeyBundle| key.suite().kem() < Some(KemSuite::XWing768V1);
    let recall = |e: rusqlite::Error| DatabaseError::classified(&e, DatabaseError::RecallError);

    let users: Vec<(i32, String)> = conn
        .prepare("SELECT user_id, username FROM users ORDER BY username")
        .and_then(|mut stmt| {
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect()
        })
        .map_err(recall)?;
    let mut classical_users = Vec::new();
    let mut keys = Vec::new();
    for (user_id, username) in users {
        let own = user_keys::kem_keys(conn, user_id)?;
        if own.first().is_some_and(|key| classical(&key.public_key)) {
            classical_users.push(username);
        }
        keys.extend(own.into_iter().map(|key| key.public_key));
    }

    let group_keys =
        groups::keys(conn).map_err(|e| DatabaseError::of_storage(e, DatabaseError::RecallError))?;
    let classical_groups = group_keys
        .iter()
        .filter(|key| {
            let newest = !group_keys
                .iter()
                .any(|other| other.group == key.group && other.generation > key.generation);
            newest && classical(&key.public_key)
        })
        .count();
    keys.extend(group_keys.into_iter().map(|key| key.public_key));

    let mut grants = BTreeMap::new();
    for holder in rekey::holders() {
        let held: &mut Grants = grants.entry(holder.name()).or_default();
        for key in &keys {
            let count = holder.count(conn, &key.key_id())?;
            if classical(key) {
                held.classical += count;
            } else {
                held.hybrid += count;
            }
        }
    }
    Ok(SuitesReport {
        classical_users,
        uncommitted_users: commitments::uncommitted_users(conn)?,
        uncommitted_nodes: commitments::uncommitted_nodes(conn)?,
        classical_groups,
        grants,
    })
}

pub async fn get_suites(
    State(app_state): State<AppState>,
    Extension(uid): Extension<i32>,
) -> Response {
    if let Err(status) = crate::auth::require_owner(&app_state, uid) {
        return status.into_response();
    }
    let counted = tokio::task::spawn_blocking(move || {
        let conn = app_state
            .db_pool
            .get()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        report(&conn).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    })
    .await
    .unwrap_or(Err(StatusCode::INTERNAL_SERVER_ERROR));
    match counted {
        Ok(report) => Json(report).into_response(),
        Err(status) => status.into_response(),
    }
}
