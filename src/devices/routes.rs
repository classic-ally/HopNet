use super::types::{
    DeviceInfo, PairingInfoResponse, RegisterDevicePayload, RegisterDeviceRequest,
    RegisterDeviceResponse, RevokeDevicePayload,
};
use crate::consensus::dispatch::create_signed_user_transaction;
use crate::db::{Blake3Hash, CustomUUID, devices::get_devices_for_user, roots::newest_generation};
use crate::storage_host::functions::{decrypt_part, encrypt_part};
use crate::{AppState, auth, auth::auth_middleware};
use axum::{
    Extension, Json, Router,
    extract::{Path, State},
    http::StatusCode,
    middleware,
    routing::{delete, get, post},
};
use rand::RngExt;
use std::str::FromStr;

/// Build the devices management router (JWT-authenticated)
pub fn router(app_state: AppState) -> Router<AppState> {
    Router::new()
        .route("/", get(get_devices))
        .route("/register", post(post_register_device))
        .route("/pairing-info", get(get_pairing_info))
        .route("/{id}", delete(delete_device))
        .layer(middleware::from_fn_with_state(app_state, auth_middleware))
}

/// GET /devices/pairing-info
/// TLS listener facts for the pairing QR: the HTTPS port and the SPKI
/// fingerprint clients pin (docs/specs/pinned-https.md).
async fn get_pairing_info() -> Json<PairingInfoResponse> {
    let info = crate::tls::runtime_info();
    Json(PairingInfoResponse {
        tls_enabled: info.is_some(),
        https_port: info.map(|i| i.https_port),
        spki_sha256: info.map(|i| i.spki_sha256.clone()),
    })
}

/// Core device registration logic. Returns (device_id, api_key).
pub async fn register_device_internal(
    app_state: &AppState,
    user_id: i32,
    device_name: &str,
) -> Result<(CustomUUID, String), StatusCode> {
    // Generate device ID (UUIDv7 for timestamp encoding)
    let device_id = CustomUUID::new(None);

    // Generate cryptographically secure secret (32 bytes -> 64 hex chars)
    let secret: Vec<u8> = (0..32).map(|_| rand::rng().random::<u8>()).collect();
    let secret_hex = hex::encode(&secret);

    // Hash the secret for storage
    let api_key_hash = Blake3Hash::new(blake3::hash(secret_hex.as_bytes()));

    // Encrypt device name with user's SIV key
    let session = app_state.get_session(user_id).await?;
    let encrypted_device_name = encrypt_part(device_name, &session.paths)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // Wrap user private key for device token session bootstrap
    let wrapped_user_key = session
        .custody
        .user()
        .wrap_for_device(&secret)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // Build consensus payload
    let payload = RegisterDevicePayload {
        id: device_id.clone(),
        user_id,
        api_key_hash,
        encrypted_device_name,
        wrapped_user_key,
        root_generation: session.custody.user().generation(),
    };

    submit_as_user(app_state, user_id, "register_device", &payload).await?;

    // Build full API key: {device_id}.{secret}
    let api_key = format!("{}.{}", device_id, secret_hex);

    Ok((device_id, api_key))
}

/// POST /devices/register
/// Generates new device token, submits to consensus, returns API key (shown once)
async fn post_register_device(
    State(app_state): State<AppState>,
    Extension(user_id): Extension<i32>,
    Json(request): Json<RegisterDeviceRequest>,
) -> Result<Json<RegisterDeviceResponse>, StatusCode> {
    let (device_id, api_key) =
        register_device_internal(&app_state, user_id, &request.device_name).await?;
    Ok(Json(RegisterDeviceResponse { device_id, api_key }))
}

/// What became of a device token this machine keeps for itself.
#[derive(Debug, PartialEq, Eq)]
pub enum KeptDevice {
    /// It still signs in.
    Current,
    /// The passphrase changed since it was made: replace it.
    Outdated(CustomUUID),
    /// Revoked, or never there.
    Gone,
}

/// Whether the device behind a kept `{device_id}.{secret}` token still signs in.
pub fn kept_device(app_state: &AppState, api_key: &str) -> Result<KeptDevice, StatusCode> {
    let device_id = api_key
        .split_once('.')
        .and_then(|(id, _secret)| CustomUUID::from_str(id).ok());
    match device_id {
        Some(device_id) => device_standing(app_state, device_id),
        None => Ok(KeptDevice::Gone),
    }
}

/// Whether the tokens of `device_id` still sign in.
pub fn device_standing(
    app_state: &AppState,
    device_id: CustomUUID,
) -> Result<KeptDevice, StatusCode> {
    let internal = |_| StatusCode::INTERNAL_SERVER_ERROR;
    let conn = app_state
        .db_pool
        .get()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let Some(device) = crate::db::devices::get_device_by_id(&conn, &device_id).map_err(internal)?
    else {
        return Ok(KeptDevice::Gone);
    };
    let newest = newest_generation(&conn, device.user_id).map_err(internal)?;
    if device.root_generation < newest {
        return Ok(KeptDevice::Outdated(device_id));
    }
    Ok(KeptDevice::Current)
}

/// Finish replacing `old` with `new`: hand over the photo scopes it publishes,
/// then revoke it.
pub async fn replace_device(
    app_state: &AppState,
    user_id: i32,
    old: CustomUUID,
    new: &CustomUUID,
) -> Result<(), StatusCode> {
    let pool = app_state.db_pool.clone();
    let held = tokio::task::spawn_blocking(move || {
        crate::photos::query::read_ingress_responsibilities(&pool, user_id)
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    for (library_id, _) in held.into_iter().filter(|(_, device)| *device == old) {
        let payload = hopnet_photos::envelopes::PhotoIngressClaimPayload {
            device_id: new.clone(),
            operation_id: CustomUUID::new(None),
            library_id,
        };
        submit_as_user(app_state, user_id, "photo_ingress_claim", &payload).await?;
    }
    revoke_device_internal(app_state, user_id, old).await
}

/// Sign `payload` as `user_id` and wait for the mesh to decide it.
async fn submit_as_user(
    app_state: &AppState,
    user_id: i32,
    function: &str,
    payload: &impl serde::Serialize,
) -> Result<(), StatusCode> {
    let encoded = bincode::serde::encode_to_vec(payload, bincode::config::standard())
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let transaction =
        create_signed_user_transaction(app_state, function.to_string(), encoded, user_id)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    app_state
        .consensus_queue
        .submit(transaction)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

/// Ensure a FileProvider device token exists in the macOS Keychain.
/// If no valid token exists (a previous one was revoked, or is from before a
/// passphrase change), registers a new one.
#[cfg(target_os = "macos")]
pub async fn ensure_fileprovider_device_token(
    app_state: &AppState,
    user_id: i32,
) -> Result<(), StatusCode> {
    use crate::fileprovider::keychain::{self, FileProviderConfig, KeychainEnvironment};

    let kept = match keychain::load_config(KeychainEnvironment::Production) {
        Ok(config) => kept_device(app_state, &config.api_key)?,
        Err(_) => KeptDevice::Gone,
    };
    if kept == KeptDevice::Current {
        return Ok(());
    }

    let (device_id, api_key) = register_device_internal(app_state, user_id, "FileProvider").await?;

    // Store in keychain
    let config = FileProviderConfig::new(api_key, format!("http://localhost:{}", app_state.port));
    keychain::store_config(&config, KeychainEnvironment::Production)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if let KeptDevice::Outdated(old) = kept {
        replace_device(app_state, user_id, old, &device_id).await?;
    }
    Ok(())
}

/// Ensure a photo-ingress device token exists in the macOS Keychain
/// (service `com.hopnet.desktop.photo-ingress`, read by the ingress
/// daemon's Swift shell). Mirrors `ensure_fileprovider_device_token`; a
/// replacement takes over the scopes the old token published.
#[cfg(target_os = "macos")]
pub async fn ensure_photo_ingress_device_token(
    app_state: &AppState,
    user_id: i32,
) -> Result<(), StatusCode> {
    use crate::fileprovider::keychain;

    let kept = match keychain::load_photo_ingress_config() {
        Ok((api_key, _base_url)) => kept_device(app_state, &api_key)?,
        Err(_) => KeptDevice::Gone,
    };
    if kept == KeptDevice::Current {
        return Ok(());
    }

    let (device_id, api_key) =
        register_device_internal(app_state, user_id, "Photo Ingress").await?;
    // 127.0.0.1, not localhost — must match the ephemeral-port refresh in
    // main.rs so the daemon's credential-change detection sees ONE form.
    keychain::store_photo_ingress_config(&api_key, &format!("http://127.0.0.1:{}", app_state.port))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if let KeptDevice::Outdated(old) = kept {
        replace_device(app_state, user_id, old, &device_id).await?;
    }
    Ok(())
}

/// GET /devices
/// List user's devices (decrypted names, no API keys)
async fn get_devices(
    State(app_state): State<AppState>,
    Extension(user_id): Extension<i32>,
) -> Result<Json<Vec<DeviceInfo>>, StatusCode> {
    let db_lock = app_state
        .db_pool
        .get()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let records =
        get_devices_for_user(&db_lock, user_id).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let newest =
        newest_generation(&db_lock, user_id).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // Get SIV keys for decryption
    let session = app_state.get_session(user_id).await?;

    let mut devices = Vec::with_capacity(records.len());
    for record in records {
        // Decrypt device name (strip leading / from encrypt_part format)
        let encrypted_name = record.encrypted_device_name.trim_start_matches('/');
        let device_name = decrypt_part(encrypted_name, &session.paths)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        // Extract timestamp from UUIDv7
        let created_at = record
            .id
            .extract_timestamp()
            .map(|dt| dt.timestamp())
            .unwrap_or(0);

        devices.push(DeviceInfo {
            id: record.id,
            device_name,
            created_at,
            needs_repairing: record.root_generation < newest,
        });
    }

    Ok(Json(devices))
}

/// Core device revocation: submit the revoke_device consensus transaction
/// (idempotent — succeeds even if the device doesn't exist). Shared by the
/// DELETE route and the photo-ingress disable flow.
pub async fn revoke_device_internal(
    app_state: &AppState,
    user_id: i32,
    device_id: CustomUUID,
) -> Result<(), StatusCode> {
    let payload = RevokeDevicePayload { device_id, user_id };

    submit_as_user(app_state, user_id, "revoke_device", &payload).await
}

/// DELETE /devices/:id
/// Revoke a device token
async fn delete_device(
    State(app_state): State<AppState>,
    Extension(user_id): Extension<i32>,
    Path(device_id_str): Path<String>,
) -> StatusCode {
    let device_id = match CustomUUID::from_str(&device_id_str) {
        Ok(id) => id,
        Err(_) => return StatusCode::BAD_REQUEST,
    };
    match revoke_device_internal(&app_state, user_id, device_id).await {
        Ok(()) => StatusCode::OK,
        Err(status) => status,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::tests::create_test_app_state;
    use crate::db::roots::tests::{IDENTITY, insert_user, rotate};

    // Impact: the Mac app replaces its own tokens by this; one it wrongly takes
    // for current leaves FileProvider and photo ingress signed out for good.
    // Should: tell a token that signs in from one the passphrase change ended,
    // and from one that is gone.
    #[test]
    fn a_kept_token_is_outdated_by_a_passphrase_change() {
        let state = create_test_app_state();
        let mut conn = state.db_pool.get().unwrap();
        let custody = hopnet_crypto::UserCustody::from_keychain(&IDENTITY);
        let user = insert_user(&mut conn, &custody);
        let id = CustomUUID::new(None);
        let tx = conn.transaction().unwrap();
        let hash = Blake3Hash::new(blake3::hash(b"secret"));
        crate::db::devices::insert_device_token_tx(&tx, &id, user, &hash, "", &[1], 0).unwrap();
        tx.commit().unwrap();
        let kept = |token: &str| kept_device(&state, token).unwrap();

        assert_eq!(kept(&format!("{id}.secret")), KeptDevice::Current);
        rotate(&mut conn, user);
        assert_eq!(kept(&format!("{id}.secret")), KeptDevice::Outdated(id));
        let other = CustomUUID::new(None);
        assert_eq!(kept(&format!("{other}.secret")), KeptDevice::Gone);
        assert_eq!(kept("nonsense"), KeptDevice::Gone);
    }
}
