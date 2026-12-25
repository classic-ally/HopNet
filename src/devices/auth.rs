use crate::db::{Blake3Hash, CustomUUID, devices::get_device_by_id};
use crate::{AppState, auth};
use axum::{
    body::Body,
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use std::str::FromStr;

/// The authenticated device's id, inserted into request extensions by
/// [`device_token_auth_middleware`] alongside the bare-`i32` user id.
/// A newtype because a second bare `i32`/`CustomUUID` extension would
/// collide with existing insertions by type.
#[derive(Clone)]
pub struct AuthedDevice(pub CustomUUID);

pub struct DeviceTokenAuthError {
    message: String,
    status_code: StatusCode,
}

impl IntoResponse for DeviceTokenAuthError {
    fn into_response(self) -> Response<Body> {
        (self.status_code, self.message).into_response()
    }
}

/// Middleware for device token authentication (used by DocumentProvider, FileProvider, etc.)
/// Token format: {device_id}.{secret}
/// Validates against consensus-replicated device_tokens table
pub async fn device_token_auth_middleware(
    State(app_state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Result<Response<Body>, DeviceTokenAuthError> {
    let auth_header = req.headers().get(header::AUTHORIZATION);

    let auth_header = match auth_header {
        Some(header) => header.to_str().map_err(|_| DeviceTokenAuthError {
            message: "Invalid authorization header".to_string(),
            status_code: StatusCode::BAD_REQUEST,
        })?,
        None => {
            return Err(DeviceTokenAuthError {
                message: "Missing authorization header".to_string(),
                status_code: StatusCode::UNAUTHORIZED,
            });
        }
    };

    // Parse Bearer token
    let mut header_parts = auth_header.split_whitespace();
    let token = match (header_parts.next(), header_parts.next()) {
        (Some("Bearer"), Some(token)) => token,
        _ => {
            return Err(DeviceTokenAuthError {
                message: "Invalid authorization format. Expected 'Bearer <token>'".to_string(),
                status_code: StatusCode::BAD_REQUEST,
            });
        }
    };

    // Parse token format: {device_id}.{secret}
    let (device_id, secret) = parse_device_token(token).map_err(|_| DeviceTokenAuthError {
        message: "Invalid token format".to_string(),
        status_code: StatusCode::BAD_REQUEST,
    })?;

    // Look up device by ID (primary key lookup, O(log n))
    let db_lock = app_state.db_pool.get().map_err(|_| DeviceTokenAuthError {
        message: "Database connection error".to_string(),
        status_code: StatusCode::INTERNAL_SERVER_ERROR,
    })?;

    let device = get_device_by_id(&db_lock, &device_id).map_err(|_| DeviceTokenAuthError {
        message: "Database error".to_string(),
        status_code: StatusCode::INTERNAL_SERVER_ERROR,
    })?;

    let device = match device {
        Some(d) => d,
        None => {
            return Err(DeviceTokenAuthError {
                message: "Invalid device token".to_string(),
                status_code: StatusCode::UNAUTHORIZED,
            });
        }
    };

    // Verify secret hash
    let secret_hash = Blake3Hash::new(blake3::hash(secret.as_bytes()));
    if secret_hash != device.api_key_hash {
        return Err(DeviceTokenAuthError {
            message: "Invalid device token".to_string(),
            status_code: StatusCode::UNAUTHORIZED,
        });
    }

    // A passphrase change ends every device paired before it: its root opens
    // nothing newer.
    let newest = crate::db::roots::newest_generation(&db_lock, device.user_id).map_err(|_| {
        DeviceTokenAuthError {
            message: "Database error".to_string(),
            status_code: StatusCode::INTERNAL_SERVER_ERROR,
        }
    })?;
    if device.root_generation < newest {
        return Err(DeviceTokenAuthError {
            message: "The passphrase was changed. Pair this device again.".to_string(),
            status_code: StatusCode::UNAUTHORIZED,
        });
    }
    // Live: unexpired, and not from before that change.
    let is_live = |entry: &auth::SessionEntry| {
        entry.expires_at > chrono::Utc::now() && entry.custody.user().generation() >= newest
    };

    // Bootstrap session if needed (cheap read-lock check first)
    let needs_session = {
        let store = app_state.session_store.read().await;
        !store.get(&device.user_id).is_some_and(is_live)
    };

    if needs_session {
        let secret_bytes = hex::decode(&secret).map_err(|_| DeviceTokenAuthError {
            message: "Invalid device secret encoding".to_string(),
            status_code: StatusCode::UNAUTHORIZED,
        })?;

        let unwrap_failed = |_| DeviceTokenAuthError {
            message: "Failed to unwrap device key".to_string(),
            status_code: StatusCode::UNAUTHORIZED,
        };
        let records = crate::db::roots::records(&db_lock, device.user_id).map_err(|_| {
            DeviceTokenAuthError {
                message: "Database error".to_string(),
                status_code: StatusCode::INTERNAL_SERVER_ERROR,
            }
        })?;
        let custody = hopnet_crypto::Root::from_device_wrap(
            device.root_generation,
            &secret_bytes,
            &device.wrapped_user_key,
        )
        .and_then(|root| hopnet_crypto::UserCustody::unlock(root, &records))
        .map_err(unwrap_failed)?;

        let expires_at = chrono::Utc::now() + chrono::Duration::minutes(5);
        let session = auth::SessionEntry::new(custody, expires_at).map_err(unwrap_failed)?;

        let custody = session.custody.clone();
        let inserted = {
            let mut store = app_state.session_store.write().await;
            // Re-check under write lock to avoid overwriting a longer-lived session
            match store.get(&device.user_id) {
                Some(entry) if is_live(entry) => false,
                _ => {
                    store.insert(device.user_id, session);
                    true
                }
            }
        };
        if inserted {
            app_state.session_opened(device.user_id, custody).await;
            tokio::spawn(hopnet_takeout::jobs::maybe_resume_for_user(
                crate::takeout_host::takeout_state(&app_state),
                device.user_id,
            ));
        }
    }

    // Which key exchange this device's TLS stack negotiated (RFC-028:
    // the devices a hybrid-only cut would refuse).
    crate::tls::record_device_group(
        &device_id.to_string(),
        req.extensions()
            .get::<crate::tls::NegotiatedGroup>()
            .copied(),
    );

    // Insert user_id + device identity into request extensions for
    // downstream handlers (the responsibility gate keys on the device).
    req.extensions_mut().insert(device.user_id);
    req.extensions_mut().insert(AuthedDevice(device_id));

    Ok(next.run(req).await)
}

/// Parse device token in format {device_id}.{secret}
fn parse_device_token(token: &str) -> Result<(CustomUUID, String), ()> {
    let dot_pos = token.find('.').ok_or(())?;

    let device_id_str = &token[..dot_pos];
    let secret = &token[dot_pos + 1..];

    if secret.is_empty() {
        return Err(());
    }

    let device_id = CustomUUID::from_str(device_id_str).map_err(|_| ())?;

    Ok((device_id, secret.to_string()))
}
