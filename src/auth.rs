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
use hopnet_crypto::{CryptoError, Custody, PathCipher, UserCustody};
use jsonwebtoken::{DecodingKey, EncodingKey, Header, decode, encode};
use jsonwebtoken::{TokenData, Validation};
use rand::RngExt;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::AppState;
use crate::db;

/// A signed-in user: their custody (RFC-028 I3), the drive path cipher it
/// hands out, and when the session lapses. Cloned per request; the custody
/// is shared, never copied.
#[derive(Clone, Debug)]
pub struct SessionEntry {
    pub custody: Arc<UserCustody>,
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
            custody: Arc::new(custody),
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

    let (_bearer, token) = (header.next(), header.next());

    let token_data = match decode_jwt(token.unwrap().to_string(), app_state.decoding_key) {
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

fn encode_jwt(iss: String, uid: String, key: EncodingKey) -> Result<String, StatusCode> {
    let now = Utc::now();
    let expire: TimeDelta = Duration::hours(1);
    let exp: usize = (now + expire).timestamp() as usize;
    let claim = Claims { exp, iss, uid };

    encode(&Header::default(), &claim, &key).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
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
    let encrypted_privkey = db_user.encrypted_privkey.clone();
    let key_salt = db_user.key_salt.clone();
    let passphrase = crate::passphrase::normalize_passphrase(&user_data.passphrase);
    let custody = tokio::task::spawn_blocking(move || {
        UserCustody::from_passphrase(&encrypted_privkey, &key_salt, &passphrase)
    })
    .await
    .map_err(|_| AuthError {
        message: "Internal error".into(),
        status_code: StatusCode::INTERNAL_SERVER_ERROR,
    })?
    .map_err(|_| AuthError {
        message: "Invalid credentials".into(),
        status_code: StatusCode::UNAUTHORIZED,
    })?;

    let expires_at = Utc::now() + Duration::hours(duration_hours);
    let session = SessionEntry::new(custody, expires_at).map_err(|_| AuthError {
        message: "Internal error".into(),
        status_code: StatusCode::INTERNAL_SERVER_ERROR,
    })?;
    // The keychain copy for auto-login (GUI mode, owner only, below).
    #[cfg(all(target_os = "macos", feature = "gui", not(debug_assertions)))]
    let keychain_secret = session.custody.keychain_secret();

    // Insert into session store
    {
        let mut store = app_state.session_store.write().await;
        store.insert(db_user.user_id, session);
    }

    // Resume any stranded import owned by this node for this user.
    tokio::spawn(hopnet_takeout::jobs::maybe_resume_for_user(
        crate::takeout_host::takeout_state(&app_state),
        db_user.user_id,
    ));

    // Store in keychain for auto-login (GUI mode, owner only)
    #[cfg(all(target_os = "macos", feature = "gui", not(debug_assertions)))]
    {
        if let Ok(owner_id) = app_state.get_user_id() {
            if db_user.user_id == owner_id {
                let _ = crate::fileprovider::keychain::store_session_key(
                    crate::fileprovider::keychain::KeychainEnvironment::Production,
                    db_user.user_id,
                    keychain_secret.as_slice(),
                );

                if let Err(e) = crate::devices::routes::ensure_fileprovider_device_token(
                    &app_state,
                    db_user.user_id,
                )
                .await
                {
                    tracing::warn!("Failed to ensure FileProvider device token: {:?}", e);
                }

                // Photo ingress is enablement-gated (the /photo-ingress/enable
                // route is the sole minting entry): login only self-heals an
                // EXISTING provision (revoked-token re-mint), never creates one.
                if crate::fileprovider::keychain::load_photo_ingress_config().is_ok() {
                    if let Err(e) = crate::devices::routes::ensure_photo_ingress_device_token(
                        &app_state,
                        db_user.user_id,
                    )
                    .await
                    {
                        tracing::warn!("Failed to ensure photo-ingress device token: {:?}", e);
                    }
                }
            }
        }
    }

    // Encode JWT with matching duration
    let token = encode_jwt_with_duration(
        node_id.to_string(),
        db_user.user_id.to_string(),
        app_state.encoding_key,
        duration_hours,
    )?;

    Ok(Json(SignInResponse { token }))
}

pub fn encode_jwt_with_duration(
    iss: String,
    uid: String,
    key: EncodingKey,
    hours: i64,
) -> Result<String, AuthError> {
    let now = Utc::now();
    let exp = (now + Duration::hours(hours)).timestamp() as usize;
    let claim = Claims { exp, iss, uid };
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
    StatusCode::OK
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
