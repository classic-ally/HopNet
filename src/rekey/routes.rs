//! `GET /api/rekey/status`: what is still sealed to the caller's older keys.

use std::collections::BTreeMap;

use axum::extract::State;
use axum::http::StatusCode;
use axum::{
    Extension, Json, Router,
    routing::{get, post},
};
use hopnet_common::CustomUUID;
use hopnet_crypto::{KemSuite, PublicKeyBundle};
use hopnet_photos::db::libraries;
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
    /// Whether new data is sealed to it post-quantum. If not, the user has to
    /// change their passphrase.
    post_quantum: bool,
    /// The older ones not yet retired, newest first.
    older: Vec<OlderGeneration>,
    /// The user's libraries that stay classical because of someone else.
    waiting_libraries: Vec<WaitingLibrary>,
}

#[derive(Serialize, Debug, PartialEq)]
pub struct OlderGeneration {
    generation: u32,
    /// Grants left, by the holder they are in; empty ones left out.
    remaining: BTreeMap<&'static str, u64>,
}

#[derive(Serialize, Debug, PartialEq)]
pub struct WaitingLibrary {
    library_id: CustomUUID,
    /// Members and invitees who have yet to change their passphrase.
    waiting_for: Vec<String>,
}

fn is_classical(key: &PublicKeyBundle) -> bool {
    key.suite().kem() < Some(KemSuite::XWing768V1)
}

fn waiting_libraries(
    conn: &Connection,
    user_id: i32,
) -> Result<Vec<WaitingLibrary>, DatabaseError> {
    let mut waiting = Vec::new();
    for library_id in libraries::libraries_for_member(conn, user_id)? {
        let waiting_for = libraries::assertion_targets(conn, &library_id)?
            .into_iter()
            .filter(|(target, key)| *target != user_id && is_classical(key))
            .map(|(target, _)| username(conn, target))
            .collect::<Result<Vec<_>, _>>()?;
        if !waiting_for.is_empty() {
            waiting.push(WaitingLibrary {
                library_id,
                waiting_for,
            });
        }
    }
    Ok(waiting)
}

fn username(conn: &Connection, user_id: i32) -> Result<String, DatabaseError> {
    conn.query_row(
        "SELECT username FROM users WHERE user_id = ?1",
        [user_id],
        |r| r.get(0),
    )
    .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))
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
        post_quantum: !is_classical(&newest.public_key),
        older,
        waiting_libraries: waiting_libraries(conn, user_id)?,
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
