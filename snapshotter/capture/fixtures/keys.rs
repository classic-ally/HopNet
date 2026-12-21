use ed25519_dalek::SigningKey;
use hopnet::db::types::XPubKey;
use hopnet::types::{PrivKey, PubKey};
use hopnet_crypto::{Custody, PathCipher, UserCustody};

/// Deterministic Ed25519 key pair from a const seed
pub fn ed25519_from_seed(seed: [u8; 32]) -> (PrivKey, PubKey) {
    let signing_key = SigningKey::from_bytes(&seed);
    let verifying_key = signing_key.verifying_key();
    (PrivKey(signing_key), PubKey(verifying_key))
}

/// Deterministic X25519 public key: the KEM key of the user custody
/// restored from a const seed
pub fn x25519_pubkey_from_seed(seed: [u8; 32]) -> XPubKey {
    XPubKey::try_from(&UserCustody::from_keychain(&seed).kem_key()).unwrap()
}

/// Deterministic drive path cipher: the one the user custody restored
/// from a const seed hands out
pub fn paths_from_seed(seed: [u8; 32]) -> PathCipher {
    UserCustody::from_keychain(&seed).path_cipher().unwrap()
}

// Fixed seeds for deterministic key generation
pub const USER_0_SEED: [u8; 32] = [1u8; 32];
pub const USER_1_SEED: [u8; 32] = [2u8; 32];
pub const NODE_0_SEED: [u8; 32] = [10u8; 32];
pub const NODE_1_SEED: [u8; 32] = [11u8; 32];
pub const NODE_2_SEED: [u8; 32] = [12u8; 32];
pub const SIV_SEED: [u8; 32] = [20u8; 32];

// X25519 seeds for user file encryption
pub const USER_0_X25519_SEED: [u8; 32] = [30u8; 32];
pub const USER_1_X25519_SEED: [u8; 32] = [31u8; 32];
