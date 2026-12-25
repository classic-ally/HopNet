//! `GET /api/rekey/status`: what is still sealed to the caller's older keys.

use std::collections::BTreeMap;

use axum::extract::State;
use axum::http::StatusCode;
use axum::{
    Extension, Json, Router,
    routing::{get, post},
};
use hopnet_projection::{rekey, user_keys};
use rusqlite::Connection;
use serde::Serialize;

use super::passphrase;
use crate::AppState;
use crate::db::DatabaseError;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/status", get(get_status))
        .route("/passphrase", post(passphrase::post_passphrase))
        .route("/passphrase/confirm", post(passphrase::post_confirm))
}

#[derive(Serialize, Debug, PartialEq)]
pub struct RekeyStatus {
    /// The generation everything is moving to.
    generation: u32,
    /// The older ones not yet retired, newest first.
    older: Vec<OlderGeneration>,
}

#[derive(Serialize, Debug, PartialEq)]
pub struct OlderGeneration {
    generation: u32,
    /// Grants left, by the holder they are in; empty ones left out.
    remaining: BTreeMap<&'static str, u64>,
}

pub fn status(conn: &Connection, user_id: i32) -> Result<RekeyStatus, DatabaseError> {
    let mut keys = user_keys::kem_keys(conn, user_id)?.into_iter();
    let newest = keys.next().ok_or(DatabaseError::NotFound)?;
    let mut older = Vec::new();
    for key in keys.filter(|k| k.live) {
        let id = key.public_key.key_id();
        let mut remaining = BTreeMap::new();
        for holder in rekey::holders() {
            let left = holder.count(conn, &id)?;
            if left > 0 {
                remaining.insert(holder.name(), left);
            }
        }
        older.push(OlderGeneration {
            generation: key.generation,
            remaining,
        });
    }
    Ok(RekeyStatus {
        generation: newest.generation,
        older,
    })
}

async fn get_status(
    State(state): State<AppState>,
    Extension(user_id): Extension<i32>,
) -> Result<Json<RekeyStatus>, StatusCode> {
    tokio::task::spawn_blocking(move || {
        let conn = state
            .db_pool
            .get()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        status(&conn, user_id)
            .map(Json)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}
