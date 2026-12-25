use crate::db::{Blake3Hash, CustomUUID};
use serde::{Deserialize, Serialize};

// Re-export API types from common for use elsewhere in this crate
pub use hopnet_common::{
    DeviceInfo, PairingInfoResponse, RegisterDeviceRequest, RegisterDeviceResponse,
};

/// Payload for RegisterDevice consensus transaction
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterDevicePayload {
    pub id: CustomUUID,
    pub user_id: i32,
    pub api_key_hash: Blake3Hash, // Blake3 hash of the secret portion
    pub encrypted_device_name: String, // SIV-encrypted, hex-encoded
    pub wrapped_user_key: Vec<u8>, // the user's root, wrapped under the device secret
    pub root_generation: u32,     // which generation that root is
}

/// Payload for RevokeDevice consensus transaction (deletes the token)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevokeDevicePayload {
    pub device_id: CustomUUID,
    pub user_id: i32, // For authorization check
}
