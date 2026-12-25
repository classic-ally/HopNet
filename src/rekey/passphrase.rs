//! Changing a passphrase, which always starts a new root generation (RFC-028
//! I5). Two steps, so that nobody ends up behind a passphrase they never wrote
//! down:
//!
//! 1. `POST /api/rekey/passphrase` checks the current passphrase, mints the
//!    next generation, and shows the new passphrase. Nothing is stored: the
//!    generation waits in memory, for [`PENDING_FOR`].
//! 2. `POST /api/rekey/passphrase/confirm` takes the new passphrase back and
//!    submits `create_root_generation`. Every session, token and device of
//!    before it ends; the caller gets a new token.
//!
//! Both carry a passphrase, so both need a connection whose recording a
//! quantum computer cannot open later: hybrid TLS, or loopback.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::StatusCode;
use axum::{Extension, Json};
use hopnet_common::setup::PassphraseResponse;
use hopnet_crypto::{Custody, NewGeneration, UserCustody};
use hopnet_projection::user_keys;
use serde::Deserialize;
use tokio::sync::Mutex;

use super::handlers::CreateRootGenerationPayload;
use crate::AppState;
use crate::auth::{SessionEntry, SignInResponse};
use crate::consensus::queue::ConsensusSubmitError;
use crate::db::{DatabaseError, roots, users};
use crate::passphrase::{generate_passphrase, normalize_passphrase};
use crate::tls::NegotiatedGroup;

/// How long a shown passphrase waits to be typed back.
const PENDING_FOR: Duration = Duration::from_secs(10 * 60);
/// How long to wait for this node to apply a decided generation.
const APPLY_WAIT: Duration = Duration::from_secs(15);

/// Generations shown but not confirmed, by user: the latest of each.
#[derive(Default)]
pub struct PendingRotations(Mutex<HashMap<i32, Pending>>);

struct Pending {
    passphrase: String,
    minted: NewGeneration,
    until: Instant,
}

impl PendingRotations {
    async fn put(&self, user_id: i32, passphrase: String, minted: NewGeneration) {
        let mut pending = self.0.lock().await;
        let now = Instant::now();
        pending.retain(|_, p| p.until > now);
        pending.insert(
            user_id,
            Pending {
                passphrase,
                minted,
                until: now + PENDING_FOR,
            },
        );
    }

    /// Take the user's generation out, if `passphrase` is the one shown.
    async fn take(&self, user_id: i32, passphrase: &str) -> Result<NewGeneration, Refusal> {
        let mut pending = self.0.lock().await;
        let shown = pending
            .get(&user_id)
            .filter(|p| p.until > Instant::now())
            .ok_or(Refusal(
                StatusCode::GONE,
                "This passphrase change has expired. Start again.",
            ))?;
        if shown.passphrase != passphrase {
            return Err(Refusal(
                StatusCode::FORBIDDEN,
                "That is not the new passphrase.",
            ));
        }
        pending.remove(&user_id).map(|p| p.minted).ok_or(INTERNAL)
    }
}

/// A status and what to tell the user. Never 401: a client takes that to mean
/// its session ended.
#[derive(Debug, PartialEq)]
pub struct Refusal(StatusCode, &'static str);

const INTERNAL: Refusal = Refusal(StatusCode::INTERNAL_SERVER_ERROR, "Internal error");

impl axum::response::IntoResponse for Refusal {
    fn into_response(self) -> axum::response::Response {
        (self.0, self.1).into_response()
    }
}

impl From<DatabaseError> for Refusal {
    fn from(_: DatabaseError) -> Self {
        Refusal(StatusCode::INTERNAL_SERVER_ERROR, "Database error")
    }
}

#[derive(Deserialize)]
pub struct PassphraseBody {
    passphrase: String,
}

/// Refuse a connection without a post-quantum key exchange. One without any
/// group is loopback plaintext, the only plaintext a node serves.
fn require_private(group: Option<Extension<NegotiatedGroup>>) -> Result<(), Refusal> {
    match group {
        Some(Extension(NegotiatedGroup(group)))
            if !group.is_some_and(hopnet_comms::kx::is_hybrid) =>
        {
            Err(Refusal(
                StatusCode::UPGRADE_REQUIRED,
                "This connection has no post-quantum protection. Use an up-to-date browser, \
                 or change your passphrase on the node itself.",
            ))
        }
        _ => Ok(()),
    }
}

/// Mint the next generation for a user who knows their passphrase, and the
/// new passphrase it opens with.
async fn mint(
    state: &AppState,
    user_id: i32,
    current: &str,
) -> Result<(String, NewGeneration), Refusal> {
    let unlock = {
        let user = users::get_user_by_userid(state.db_pool.get(), user_id)?.ok_or(INTERNAL)?;
        let conn = state.db_pool.get().map_err(|_| INTERNAL)?;
        roots::PassphraseUnlock::load(&conn, &user)?
    };
    let current = normalize_passphrase(current);
    // Two Argon2 passes: a few seconds each.
    tokio::task::spawn_blocking(move || {
        let custody = unlock.open(&current).map_err(|_| {
            Refusal(
                StatusCode::FORBIDDEN,
                "That is not your current passphrase.",
            )
        })?;
        let passphrase = generate_passphrase();
        let minted = custody.rotate(&passphrase).map_err(|e| {
            tracing::error!("minting a root for user {user_id} failed: {e}");
            INTERNAL
        })?;
        Ok((passphrase, minted))
    })
    .await
    .map_err(|_| INTERNAL)?
}

pub async fn post_passphrase(
    State(state): State<AppState>,
    Extension(user_id): Extension<i32>,
    group: Option<Extension<NegotiatedGroup>>,
    Json(body): Json<PassphraseBody>,
) -> Result<Json<PassphraseResponse>, Refusal> {
    require_private(group)?;
    let (passphrase, minted) = mint(&state, user_id, &body.passphrase).await?;
    state
        .rekey
        .pending
        .put(user_id, passphrase.clone(), minted)
        .await;
    Ok(Json(PassphraseResponse { passphrase }))
}

/// Whether this node has applied `custody`'s generation.
fn is_applied(
    state: &AppState,
    user_id: i32,
    custody: &UserCustody,
) -> Result<bool, DatabaseError> {
    let conn = state.db_pool.get().map_err(|_| DatabaseError::LockError)?;
    Ok(user_keys::kem_keys(&conn, user_id)?
        .iter()
        .any(|key| key.public_key == custody.kem_key()))
}

pub(super) fn payload(minted: &NewGeneration) -> Option<CreateRootGenerationPayload> {
    Some(CreateRootGenerationPayload {
        generation: minted.record.generation,
        passphrase_wrap: minted.passphrase_wrap.clone(),
        carried: minted.record.carried.clone(),
        previous_root: minted.record.previous_root.clone()?,
        sig_key: minted.custody.sig_key(),
        kem_key: minted.custody.kem_key(),
    })
}

/// Commit `minted`, signed by the user's current key.
async fn submit(state: &AppState, user_id: i32, minted: &NewGeneration) -> Result<(), Refusal> {
    // An earlier confirmation may have gone through after it timed out.
    if is_applied(state, user_id, &minted.custody)? {
        return Ok(());
    }
    let payload = payload(minted).ok_or(INTERNAL)?;
    let bytes = bincode::serde::encode_to_vec(&payload, bincode::config::standard())
        .map_err(|_| INTERNAL)?;
    let tx = crate::consensus::dispatch::create_signed_user_transaction(
        state,
        "create_root_generation".to_string(),
        bytes,
        user_id,
    )
    .await
    .map_err(|_| INTERNAL)?;

    let submitted = state.consensus_queue.submit(tx).await;
    if is_applied(state, user_id, &minted.custody)? {
        return Ok(());
    }
    match submitted {
        Ok(()) => {
            let deadline = Instant::now() + APPLY_WAIT;
            while Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(100)).await;
                if is_applied(state, user_id, &minted.custody)? {
                    return Ok(());
                }
            }
            Err(Refusal(
                StatusCode::SERVICE_UNAVAILABLE,
                "Your passphrase was changed. Sign in with the new one in a moment.",
            ))
        }
        Err(ConsensusSubmitError::Rejected(reason)) => {
            tracing::warn!("passphrase change of user {user_id} refused: {reason}");
            Err(Refusal(
                StatusCode::CONFLICT,
                "Your passphrase was changed elsewhere meanwhile. Sign in again.",
            ))
        }
        Err(e) => {
            tracing::warn!("passphrase change of user {user_id} not decided: {e}");
            Err(Refusal(
                StatusCode::SERVICE_UNAVAILABLE,
                "The network did not confirm the change. Keep both passphrases and try again.",
            ))
        }
    }
}

/// What the caller has open on this node. Read before the change is decided:
/// from then on any other request of theirs ends the old session.
struct Open {
    until: chrono::DateTime<chrono::Utc>,
    photos: bool,
}

impl Open {
    async fn of(state: &AppState, user_id: i32) -> Self {
        let session = state.session_store.read().await;
        Open {
            until: session
                .get(&user_id)
                .map_or_else(chrono::Utc::now, |s| s.expires_at),
            photos: state.photos_host.is_enabled(user_id).await,
        }
    }
}

/// Continue the caller's session under the new root, and hand their new keys
/// to what held the old ones. Returns how long the new token lasts, in hours.
async fn renew_session(
    state: &AppState,
    user_id: i32,
    custody: UserCustody,
    open: Open,
) -> Result<i64, Refusal> {
    let now = chrono::Utc::now();
    // The keychain session of the Mac app lasts for years; a token does not.
    let hours = ((open.until - now).num_minutes() / 60 + 1).clamp(1, 24);
    let expires_at = open.until.max(now + chrono::Duration::hours(hours));
    let session = SessionEntry::new(custody, expires_at).map_err(|_| INTERNAL)?;
    let custody = session.custody.clone();
    state.open_session(user_id, session).await;
    if open.photos {
        // Another request may have ended it with the old session.
        let photos = &state.photos_host;
        if let Err(e) = photos.enable(user_id, custody.clone(), state.clone()).await {
            tracing::warn!("photos of user {user_id} did not restart: {e}");
        }
    }
    #[cfg(all(target_os = "macos", feature = "gui", not(debug_assertions)))]
    crate::auth::keep_owner_signed_in(state, user_id, custody.user()).await;
    Ok(hours)
}

pub async fn post_confirm(
    State(state): State<AppState>,
    Extension(user_id): Extension<i32>,
    group: Option<Extension<NegotiatedGroup>>,
    Json(body): Json<PassphraseBody>,
) -> Result<Json<SignInResponse>, Refusal> {
    require_private(group)?;
    let node_id = state.get_node_id().map_err(|_| INTERNAL)?;
    let passphrase = normalize_passphrase(&body.passphrase);
    let minted = state.rekey.pending.take(user_id, &passphrase).await?;
    let open = Open::of(&state, user_id).await;
    if let Err(refusal) = submit(&state, user_id, &minted).await {
        if refusal.0 != StatusCode::CONFLICT {
            state.rekey.pending.put(user_id, passphrase, minted).await;
        }
        return Err(refusal);
    }

    let generation = minted.custody.generation();
    tracing::info!(%user_id, generation, "passphrase changed");
    let hours = renew_session(&state, user_id, minted.custody, open).await?;
    let token = crate::auth::encode_jwt_with_duration(
        node_id.to_string(),
        user_id.to_string(),
        generation,
        state.encoding_key.clone(),
        hours,
    )
    .map_err(|_| INTERNAL)?;
    Ok(Json(SignInResponse { token }))
}

#[cfg(test)]
mod tests {
    use rustls::NamedGroup;

    use super::*;
    use crate::consensus::tests::create_test_app_state;
    use crate::db::roots::tests::{IDENTITY, insert_user, rotate};

    fn status<T>(result: Result<T, Refusal>) -> StatusCode {
        result.err().map_or(StatusCode::OK, |refusal| refusal.0)
    }

    // Impact: a recorded classical connection hands the new passphrase to
    // whoever breaks X25519 later, and with it everything the change was for.
    // Should: accept a hybrid key exchange, and loopback, which has none.
    // Should not: accept a classical one, or one that was not recorded.
    #[test]
    fn a_passphrase_travels_only_where_it_stays_secret() {
        let over = |group| status(require_private(Some(Extension(NegotiatedGroup(group)))));
        assert_eq!(status(require_private(None)), StatusCode::OK);
        assert_eq!(over(Some(NamedGroup::X25519MLKEM768)), StatusCode::OK);
        assert_eq!(over(Some(NamedGroup::X25519)), StatusCode::UPGRADE_REQUIRED);
        assert_eq!(over(None), StatusCode::UPGRADE_REQUIRED);
    }

    // Impact: a signed-in browser left open must not be enough to take the
    // account over, and nobody may end up behind a passphrase they never saw.
    // Should: mint the next generation for the current passphrase, and give it
    // out once, for the passphrase it was shown with.
    // Should not: mint for a wrong passphrase, or give out an expired one.
    #[test]
    fn a_change_needs_the_old_passphrase_and_the_new_one_typed_back() {
        let state = create_test_app_state();
        let user = {
            let mut conn = state.db_pool.get().unwrap();
            let user = insert_user(&mut conn, &UserCustody::from_keychain(&IDENTITY));
            rotate(&mut conn, user);
            user
        };
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let refused = mint(&state, user, "other words").await;
            assert_eq!(status(refused), StatusCode::FORBIDDEN);
            let (passphrase, minted) = mint(&state, user, " New  WORDS ").await.unwrap();
            assert_eq!(minted.record.generation, 2);

            let pending = PendingRotations::default();
            let take = async |typed: &str| status(pending.take(user, typed).await);
            assert_eq!(take(&passphrase).await, StatusCode::GONE);
            pending.put(user, passphrase.clone(), minted).await;
            assert_eq!(take("new words").await, StatusCode::FORBIDDEN);
            let minted = pending.take(user, &passphrase).await.unwrap();
            assert_eq!(take(&passphrase).await, StatusCode::GONE);

            pending.put(user, passphrase.clone(), minted).await;
            pending.0.lock().await.get_mut(&user).unwrap().until = Instant::now();
            assert_eq!(take(&passphrase).await, StatusCode::GONE);
        });
    }
}
