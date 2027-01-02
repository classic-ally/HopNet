use axum::http;
use axum::{
    Extension, Json,
    body::Body,
    extract::{Request, State},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
};
use chrono::{Duration, TimeDelta, Utc};
use hopnet_crypto::{CryptoError, Custody, KeyRing, PathCipher, UserCustody};
use jsonwebtoken::{DecodingKey, EncodingKey, Header, decode, encode};
use jsonwebtoken::{TokenData, Validation};
use rand::RngExt;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::AppState;
use crate::db;

/// A signed-in user: their keys and those of their groups (RFC-028 I3), the
/// drive path cipher they
/// hand out, and when the session lapses. Cloned per request; the key ring
/// is shared, never copied.
#[derive(Clone, Debug)]
pub struct SessionEntry {
    pub custody: Arc<KeyRing>,
    pub paths: PathCipher,
    pub expires_at: chrono::DateTime<chrono::Utc>,
}

impl SessionEntry {
    pub fn new(
        custody: UserCustody,
        expires_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<Self, CryptoError> {
        Ok(SessionEntry {
            paths: custody.path_cipher()?,
            custody: Arc::new(KeyRing::new(Arc::new(custody))),
            expires_at,
        })
    }

    /// What this session grants a projection.
    pub fn user_session(&self) -> hopnet_projection::host::UserSession {
        hopnet_projection::host::UserSession {
            custody: self.custody.clone(),
            paths: self.paths.clone(),
        }
    }
}

pub type SessionStore = RwLock<HashMap<i32, SessionEntry>>;

/// A new user's public keys as the `users` row stores them: the signing
/// key (`pubkey`) and the X25519 key grants are sealed to (`x25519_pubkey`).
pub fn user_public_keys(
    custody: &UserCustody,
) -> Result<(db::PubKey, db::types::XPubKey), CryptoError> {
    let sig_bytes = custody
        .sig_key()
        .as_legacy_bytes()
        .copied()
        .ok_or(CryptoError::Malformed("ed25519 public key"))?;
    let pubkey = ed25519_dalek::VerifyingKey::from_bytes(&sig_bytes)
        .map_err(|_| CryptoError::Malformed("ed25519 public key"))?;
    let x25519 = db::types::XPubKey::try_from(&custody.kem_key())?;
    Ok((db::PubKey(pubkey), x25519))
}

#[derive(Debug, Serialize, Deserialize)]
struct Claims {
    exp: usize,  // expiry of our token
    iss: String, // issuer is nodeID that issued it
    uid: String, // userid id userID it's valid for
    /// The generation of the user's root the token was issued under: a
    /// passphrase change ends every token from before it.
    generation: u32,
}

#[derive(Serialize, Deserialize)]
pub struct SignInData {
    pub username: String,
    pub passphrase: String,
    pub remember_me: Option<bool>,
}

#[derive(Serialize)]
pub struct SignInResponse {
    pub token: String,
}

pub struct AuthError {
    message: String,
    status_code: StatusCode,
}

impl IntoResponse for AuthError {
    fn into_response(self) -> Response<Body> {
        (self.status_code, self.message).into_response()
    }
}

// generate the random key, rolled every startup
pub fn generate_jwt_key() -> (EncodingKey, DecodingKey) {
    let mut rng = rand::rng();
    let secret: Vec<u8> = (0..16).map(|_| rng.random_range(0..=255)).collect();
    let encodingkey = EncodingKey::from_secret(secret.as_ref());
    let decodingkey = DecodingKey::from_secret(secret.as_ref());
    (encodingkey, decodingkey)
}

// middleware for validation
pub async fn auth_middleware(
    State(app_state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Result<Response<Body>, AuthError> {
    let auth_header = req.headers_mut().get(http::header::AUTHORIZATION);

    let auth_header = match auth_header {
        Some(header) => header.to_str().map_err(|_| AuthError {
            message: "Empty header is not allowed".to_string(),
            status_code: StatusCode::FORBIDDEN,
        })?,
        None => {
            return Err(AuthError {
                message: "Please add the JWT token to the header".to_string(),
                status_code: StatusCode::FORBIDDEN,
            });
        }
    };

    let mut header = auth_header.split_whitespace();

    // The scheme, then the token.
    let Some(token) = header.nth(1) else {
        return Err(AuthError {
            message: "Please add the JWT token to the header".to_string(),
            status_code: StatusCode::FORBIDDEN,
        });
    };

    let token_data = match decode_jwt(token.to_string(), app_state.decoding_key) {
        Ok(data) => data,
        Err(_) => {
            return Err(AuthError {
                message: "Unable to decode token".to_string(),
                status_code: StatusCode::UNAUTHORIZED,
            });
        }
    };

    // check user exists in db (what if deleted?)
    let uid: i32 = token_data.claims.uid.parse().map_err(|_| AuthError {
        message: "Malformed JWT".to_string(),
        status_code: StatusCode::BAD_REQUEST,
    })?;
    match db::users::get_user_by_userid(app_state.db_pool.get(), uid) {
        Ok(Some(_user)) => {
            let newest = app_state
                .db_pool
                .get()
                .ok()
                .and_then(|conn| db::roots::newest_generation(&conn, uid).ok())
                .ok_or_else(|| AuthError {
                    message: "Error checking user database".to_string(),
                    status_code: StatusCode::INTERNAL_SERVER_ERROR,
                })?;
            if token_data.claims.generation < newest {
                return Err(AuthError {
                    message: "The passphrase was changed. Sign in again.".to_string(),
                    status_code: StatusCode::UNAUTHORIZED,
                });
            }
            // store the user ID in request extensions
            req.extensions_mut().insert(uid);
            Ok(next.run(req).await) // future can check user perms here
        }
        Ok(None) => Err(AuthError {
            message: "User does not exist".to_string(),
            status_code: StatusCode::UNAUTHORIZED,
        }),
        Err(_) => Err(AuthError {
            message: "Error checking user database".to_string(),
            status_code: StatusCode::INTERNAL_SERVER_ERROR,
        }),
    }
}

fn decode_jwt(jwt_token: String, key: DecodingKey) -> Result<TokenData<Claims>, StatusCode> {
    decode(&jwt_token, &key, &Validation::default()).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

pub async fn sign_in(
    State(app_state): State<AppState>,
    Json(user_data): Json<SignInData>,
) -> Result<Json<SignInResponse>, AuthError> {
    let remember_me = user_data.remember_me.unwrap_or(false);
    let duration_hours: i64 = if remember_me { 24 } else { 1 };

    let node_id = app_state.get_node_id().map_err(|_| AuthError {
        message: "Node not initialized".into(),
        status_code: StatusCode::SERVICE_UNAVAILABLE,
    })?;

    // The accounts arrive with the mesh's state: until then every passphrase
    // would read as wrong.
    if app_state.first_join.progress().is_some() {
        return Err(AuthError {
            message: "Still joining the network".into(),
            status_code: StatusCode::SERVICE_UNAVAILABLE,
        });
    }

    // Look up user
    let db_user = db::users::get_user_by_username(app_state.db_pool.get(), user_data.username)
        .map_err(|_| AuthError {
            message: "Database error".into(),
            status_code: StatusCode::INTERNAL_SERVER_ERROR,
        })?
        .ok_or(AuthError {
            message: "Invalid credentials".into(),
            status_code: StatusCode::UNAUTHORIZED,
        })?;

    // Unwrap private key — this IS the authentication (3-5s, 1 GiB Argon2id)
    // If the passphrase is wrong, ChaCha20-Poly1305 decryption fails
    let unlock = app_state
        .db_pool
        .get()
        .ok()
        .and_then(|conn| db::roots::PassphraseUnlock::load(&conn, &db_user).ok())
        .ok_or_else(|| AuthError {
            message: "Database error".into(),
            status_code: StatusCode::INTERNAL_SERVER_ERROR,
        })?;
    let passphrase = crate::passphrase::normalize_passphrase(&user_data.passphrase);
    let custody = tokio::task::spawn_blocking(move || unlock.open(&passphrase))
        .await
        .map_err(|_| AuthError {
            message: "Internal error".into(),
            status_code: StatusCode::INTERNAL_SERVER_ERROR,
        })?
        .map_err(|_| AuthError {
            message: "Invalid credentials".into(),
            status_code: StatusCode::UNAUTHORIZED,
        })?;

    let generation = custody.generation();
    let expires_at = Utc::now() + Duration::hours(duration_hours);
    let session = SessionEntry::new(custody, expires_at).map_err(|_| AuthError {
        message: "Internal error".into(),
        status_code: StatusCode::INTERNAL_SERVER_ERROR,
    })?;
    #[cfg(all(target_os = "macos", feature = "gui", not(debug_assertions)))]
    let custody = session.custody.clone();
    app_state.open_session(db_user.user_id, session).await;

    // Resume any stranded import owned by this node for this user.
    tokio::spawn(hopnet_takeout::jobs::maybe_resume_for_user(
        crate::takeout_host::takeout_state(&app_state),
        db_user.user_id,
    ));

    #[cfg(all(target_os = "macos", feature = "gui", not(debug_assertions)))]
    keep_owner_signed_in(&app_state, db_user.user_id, custody.user()).await;

    // Encode JWT with matching duration
    let token = encode_jwt_with_duration(
        node_id.to_string(),
        db_user.user_id.to_string(),
        generation,
        app_state.encoding_key,
        duration_hours,
    )?;

    Ok(Json(SignInResponse { token }))
}

/// Keep what lets the Mac app sign its owner in without a passphrase: the
/// newest root in the keychain, and device tokens made under it for the
/// FileProvider extension and photo ingress. Does nothing for anyone else.
#[cfg(all(target_os = "macos", feature = "gui", not(debug_assertions)))]
pub(crate) async fn keep_owner_signed_in(
    app_state: &AppState,
    user_id: i32,
    custody: &UserCustody,
) {
    if app_state.get_user_id().ok() != Some(user_id) {
        return;
    }
    if let Err(e) = crate::fileprovider::keychain::store_session_key(
        crate::fileprovider::keychain::KeychainEnvironment::Production,
        user_id,
        custody.generation(),
        &custody.keychain_secret(),
    ) {
        tracing::warn!("Failed to keep the owner's session key: {e:?}");
    }

    if let Err(e) =
        crate::devices::routes::ensure_fileprovider_device_token(app_state, user_id).await
    {
        tracing::warn!("Failed to ensure FileProvider device token: {:?}", e);
    }

    // Photo ingress is enablement-gated (the /photo-ingress/enable route is
    // the sole minting entry): this only replaces an EXISTING provision whose
    // token no longer signs in, never creates one.
    if crate::fileprovider::keychain::load_photo_ingress_config().is_ok()
        && let Err(e) =
            crate::devices::routes::ensure_photo_ingress_device_token(app_state, user_id).await
    {
        tracing::warn!("Failed to ensure photo-ingress device token: {:?}", e);
    }
}

pub fn encode_jwt_with_duration(
    iss: String,
    uid: String,
    generation: u32,
    key: EncodingKey,
    hours: i64,
) -> Result<String, AuthError> {
    let now = Utc::now();
    let exp = (now + Duration::hours(hours)).timestamp() as usize;
    let claim = Claims {
        exp,
        iss,
        uid,
        generation,
    };
    encode(&Header::default(), &claim, &key).map_err(|_| AuthError {
        message: "JWT encoding failed".into(),
        status_code: StatusCode::INTERNAL_SERVER_ERROR,
    })
}

/// Refuse anyone but the node's owner (the user this node was set up for).
/// For routes behind `auth_middleware` that expose node-wide internals, where
/// "any authenticated user" is too broad. A node with no owner yet refuses
/// everyone.
pub fn require_owner(app_state: &AppState, uid: i32) -> Result<(), StatusCode> {
    match app_state.get_user_id() {
        Ok(owner_id) if owner_id == uid => Ok(()),
        _ => Err(StatusCode::FORBIDDEN),
    }
}

/// Logout endpoint. Removes session from store.
/// In GUI mode, the owner's keychain-loaded session is preserved for auto-login.
pub async fn sign_out(
    State(app_state): State<AppState>,
    Extension(uid): Extension<i32>,
) -> StatusCode {
    // In GUI mode, protect the owner's session (loaded from keychain for auto-login)
    #[cfg(feature = "gui")]
    {
        if let Ok(owner_id) = app_state.get_user_id() {
            if uid == owner_id {
                return StatusCode::OK;
            }
        }
    }

    app_state.session_store.write().await.remove(&uid);
    app_state.photos_host.shutdown(uid).await;
    app_state.rekey.poke(uid).await;
    StatusCode::OK
}

#[cfg(test)]
mod tests {
    use super::*;

    // Impact: the accounts arrive with the mesh's state, so a right
    // passphrase used to be answered "invalid" for as long as that took.
    // Should: say the node isn't ready while its first join runs.
    // Should: judge the credentials once the join is over.
    #[test]
    fn login_waits_for_the_first_join() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let node = crate::consensus::tests::MockNode::new(4);
        node.app_state.node_id.set(4).ok();
        let login = || {
            rt.block_on(sign_in(
                State(node.app_state.clone()),
                Json(SignInData {
                    username: "nobody".into(),
                    passphrase: "wrong".into(),
                    remember_me: None,
                }),
            ))
            .err()
            .map(|e| e.status_code)
        };
        node.app_state.first_join.start();
        assert_eq!(login(), Some(StatusCode::SERVICE_UNAVAILABLE));
        node.app_state.first_join.finish();
        assert_eq!(login(), Some(StatusCode::UNAUTHORIZED));
    }

    // Impact: the heap debug routes sit behind auth_middleware, which admits
    // any user on the node; this check is what keeps them owner-only.
    // Should: refuse every user with 403 while the node has no owner.
    // Should: refuse a signed-in user who is not the owner with 403.
    // Should: admit the owner.
    #[test]
    fn require_owner_refuses_a_non_owner_and_an_unset_owner() {
        let app_state = crate::consensus::tests::create_test_app_state();
        assert_eq!(require_owner(&app_state, 7), Err(StatusCode::FORBIDDEN));

        app_state.user_id.set(7).unwrap();
        assert_eq!(require_owner(&app_state, 8), Err(StatusCode::FORBIDDEN));
        assert_eq!(require_owner(&app_state, 7), Ok(()));
    }

    // Should: hand a projection the session's own custody and path cipher.
    #[test]
    fn a_session_hands_projections_its_custody() {
        let custody = UserCustody::from_keychain(&[9; 32]);
        let kem = custody.kem_key();
        let session = SessionEntry::new(custody, Utc::now()).unwrap();
        let granted = session.user_session();
        assert!(granted.custody.key_ids().contains(&kem.key_id()));
        assert_eq!(
            granted.paths.encrypt_segment("Documents").unwrap(),
            session.paths.encrypt_segment("Documents").unwrap()
        );
    }

    // Impact: a passphrase change must end access from every session, token
    // and device of before it, on every node, not only where it was made.
    // Should: refuse them with 401 and drop the session, and admit ones of
    // the new generation.
    #[test]
    fn a_passphrase_change_ends_what_came_before_it() {
        use crate::db::roots::tests::{IDENTITY, insert_user, rotate, rotated_custody};
        use tower::ServiceExt;

        let state = crate::consensus::tests::create_test_app_state();
        let uid = insert_user(
            &mut state.db_pool.get().unwrap(),
            &UserCustody::from_keychain(&IDENTITY),
        );
        let ok = || async { StatusCode::OK };
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let router = axum::Router::new()
            .route("/jwt", axum::routing::get(ok))
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                auth_middleware,
            ))
            .merge(
                axum::Router::new()
                    .route("/device", axum::routing::get(ok))
                    .layer(axum::middleware::from_fn_with_state(
                        state.clone(),
                        crate::devices::auth::device_token_auth_middleware,
                    )),
            );
        let get = |path: &str, token: &str| {
            let request = Request::get(path)
                .header("Authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap();
            let router = router.clone();
            async move { router.oneshot(request).await.unwrap().status() }
        };
        let sign_in = |custody: UserCustody| {
            let generation = custody.generation();
            let (id, secret) = (db::CustomUUID::new(None), [generation as u8 + 1; 32]);
            let hash = db::Blake3Hash::new(blake3::hash(hex::encode(secret).as_bytes()));
            let wrapped = custody.wrap_for_device(&secret).unwrap();
            let mut conn = state.db_pool.get().unwrap();
            let tx = conn.transaction().unwrap();
            db::devices::insert_device_token_tx(&tx, &id, uid, &hash, "", &wrapped, generation)
                .unwrap();
            tx.commit().unwrap();
            let key = state.encoding_key.clone();
            let jwt = encode_jwt_with_duration("0".into(), uid.to_string(), generation, key, 1);
            let session = SessionEntry::new(custody, Utc::now() + Duration::hours(1)).unwrap();
            (
                jwt.map_err(|e| e.message).unwrap(),
                format!("{id}.{}", hex::encode(secret)),
                session,
            )
        };

        runtime.block_on(async {
            let (jwt, device, session) = sign_in(UserCustody::from_keychain(&IDENTITY));
            state.session_store.write().await.insert(uid, session);
            assert_eq!(get("/jwt", &jwt).await, StatusCode::OK);
            assert_eq!(get("/device", &device).await, StatusCode::OK);
            assert!(state.get_session(uid).await.is_ok());

            rotate(&mut state.db_pool.get().unwrap(), uid);
            assert_eq!(get("/jwt", &jwt).await, StatusCode::UNAUTHORIZED);
            assert_eq!(get("/device", &device).await, StatusCode::UNAUTHORIZED);
            assert_eq!(
                state.get_session(uid).await.err(),
                Some(StatusCode::UNAUTHORIZED)
            );
            assert!(state.session_store.read().await.is_empty());

            // The new device brings its own session.
            let (jwt, device, _) = sign_in(rotated_custody());
            assert_eq!(get("/jwt", &jwt).await, StatusCode::OK);
            assert_eq!(get("/device", &device).await, StatusCode::OK);
            assert_eq!(
                state
                    .get_session(uid)
                    .await
                    .unwrap()
                    .custody
                    .user()
                    .generation(),
                1
            );
        });
    }

    // Impact: a panic here drops the connection, and anyone can send one.
    // Should: refuse an authorization header without a token.
    #[test]
    fn a_header_without_a_token_is_refused() {
        use tower::ServiceExt;

        let state = crate::consensus::tests::create_test_app_state();
        let router = axum::Router::new()
            .route("/", axum::routing::get(|| async { StatusCode::OK }))
            .layer(axum::middleware::from_fn_with_state(state, auth_middleware));
        let runtime = tokio::runtime::Runtime::new().unwrap();
        for header in ["Bearer", "Bearer ", ""] {
            let request = Request::get("/")
                .header("Authorization", header)
                .body(Body::empty())
                .unwrap();
            let response = runtime.block_on(router.clone().oneshot(request)).unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
    }
}
