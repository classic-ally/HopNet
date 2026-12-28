use bincode::{Decode, Encode};
use ed25519_dalek::VerifyingKey;
pub use ed25519_dalek::{Signer, SigningKey};
use hex;
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::ops::Deref;

pub use hopnet_common::Blake3Hash;
pub use hopnet_consensus::types::{PrivKey, PubKey};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Node {
    pub node_id: i32,
    pub name: String,
    pub owner: i32, // userid corresponding to owner
    /// The key the node signs with.
    pub pubkey: hopnet_crypto::PublicKeyBundle,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct User {
    pub user_id: i32,
    pub username: String,
    pub pubkey: PubKey,
    pub x25519_pubkey: crate::db::types::XPubKey,
    pub encrypted_privkey: Vec<u8>, // nonce || ChaCha20-Poly1305 ciphertext
    pub key_salt: Vec<u8>,          // Argon2 salt
    pub first_name: Option<String>,
    pub last_name: Option<String>,
    pub avatar: Option<Vec<u8>>,
    pub onboarding_flags: hopnet_common::OnboardingFlags,
}

impl User {
    pub fn new(
        user_id: i32,
        username: String,
        pubkey: PubKey,
        x25519_pubkey: crate::db::types::XPubKey,
        encrypted_privkey: Vec<u8>,
        key_salt: Vec<u8>,
    ) -> User {
        User {
            user_id,
            username,
            pubkey,
            x25519_pubkey,
            encrypted_privkey,
            key_salt,
            first_name: None,
            last_name: None,
            avatar: None,
            onboarding_flags: hopnet_common::OnboardingFlags::NONE,
        }
    }
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Sequence {
    pub name: String,
    pub next_id: i32,
}

/// Bootstrap information sent from coordinator to joining node via iroh.
///
/// After receiving this, the joining node:
/// 1. Initializes this_node table with node_id
/// 2. Fetches the trusted genesis (height 0) from a bootstrap validator,
///    installs it, and starts the consensus engine
/// 3. Decided-value-syncs to the mesh tip, then submits an activation request
/// 4. User logs in via web UI to unwrap their key from consensus-replicated encrypted_privkey
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinInfo {
    pub node_id: i32,
    pub user_id: i32,
    /// Whom to catch up from. `pubkey` is each one's transport key here: the
    /// joiner has no `node_keys` to look it up in yet.
    pub bootstrap_validators: Vec<Node>,
    /// The mesh's genesis-fixed quorum profile (`QuorumProfile::as_str`).
    pub quorum_profile: String,
    /// The epoch the joiner is entering (RFC-019 S7). Epoch 1 takes the
    /// trusted height-0 bootstrap; anything later takes the epoch-join
    /// path, which fetches and verifies the lineage chain and imports the
    /// boundary snapshot.
    pub epoch: u64,
    /// The FULL anchor (epoch-1) chain id (RFC-025 S5). `anchor[..4]` IS
    /// the mesh magic / join code; the joiner pre-flights it against the
    /// operator-entered code before writing anything, and the
    /// install-time check verifies the FETCHED state against the code
    /// independently (a lying coordinator aborts there). Appended last —
    /// legal on positional bincode because the setup scope is
    /// locked-class: both ends run the same release by ALPN
    /// construction.
    pub anchor: [u8; 32],
}

impl JoinInfo {
    /// The mesh code of the mesh this joins.
    pub fn anchor_code(&self) -> [u8; 4] {
        self.anchor[..4].try_into().expect("4-byte truncation")
    }
}

#[cfg(test)]
mod golden {
    use super::*;
    use crate::consensus::handlers::GenesisPayload;
    use crate::rekey::handlers::CreateRootGenerationPayload;
    use crate::users::types::{InsertUserPayload, NewUser};
    use hopnet_storage::GroupGrant;

    fn encode<T: Serialize>(value: &T) -> String {
        hex::encode(bincode::serde::encode_to_vec(value, bincode::config::standard()).unwrap())
    }

    fn pubkey(seed: u8) -> PubKey {
        PubKey(SigningKey::from_bytes(&[seed; 32]).verifying_key())
    }

    fn node() -> Node {
        Node {
            node_id: 2,
            name: "n2".into(),
            owner: 1,
            pubkey: pubkey(7).bundle(),
        }
    }

    fn user() -> User {
        User::new(
            1,
            "alice".into(),
            pubkey(8),
            crate::db::types::XPubKey::from([0x99; 32]),
            vec![0xaa; 4],
            vec![0xbb; 4],
        )
    }

    /// [`user`] and the generation they start on.
    fn new_user() -> NewUser {
        NewUser {
            user: user(),
            root: CreateRootGenerationPayload {
                generation: 1,
                passphrase_wrap: vec![0x11; 3],
                carried: vec![0x22; 2],
                previous_root: vec![0x33; 1],
                sig_key: hopnet_crypto::PublicKeyBundle::ed25519_v1([0x44; 32]),
                kem_key: hopnet_crypto::PublicKeyBundle::x25519_v1([0x55; 32]),
            },
        }
    }

    /// [`new_user`], encoded.
    fn new_user_hex() -> String {
        [
            "0205616c696365201398f62c6d1a457c51ba6a4b5f3dbd2f69fca93216218dc8997e416bd17d93ca999999999999999999999999999999999999999999999999999999999999999904aaaaaaaa04bbbbbbbb00000000".to_string(),
            "01031111110222220133".to_string(),
            format!("220001{}", "44".repeat(32)),
            format!("220000{}", "55".repeat(32)),
        ]
        .concat()
    }

    fn mesh_grant() -> hopnet_crypto::Grant {
        hopnet_crypto::Grant::from_x25519_v1(&[0x99; 32], &[0x55; 32], &[0x66; 48]).unwrap()
    }

    // Impact: insert_node transactions and the epoch-1 genesis carry this, and
    // nodes replay it within the epoch.
    // Should: encode the node id, name, owner and the suite-tagged key.
    #[test]
    fn node_golden_bytes() {
        assert_eq!(
            encode(&node()),
            "04026e3202220001ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c"
        );
    }

    // Impact: joiners decode this from a node of the same release; the
    // golden keeps the shape from moving unnoticed.
    // Should: encode the joiner's ids, its bootstrap validators, the quorum
    // profile, the epoch and the anchor in field order.
    #[test]
    fn join_info_golden_bytes() {
        let info = JoinInfo {
            node_id: 3,
            user_id: 1,
            bootstrap_validators: vec![node()],
            quorum_profile: "bft".into(),
            epoch: 4,
            anchor: [0xcc; 32],
        };
        assert_eq!(
            encode(&info),
            "06020104026e3202220001ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c0362667404cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
        );
    }

    // Impact: the epoch-1 genesis transaction carries this payload and
    // joiners replay it within the epoch.
    // Should: encode the founder with their first root, its node, the mesh key bundle, its grant
    // and both policy lists in field order.
    #[test]
    fn genesis_payload_golden_bytes() {
        let payload = GenesisPayload {
            founder: new_user(),
            node: node(),
            mesh_pubkey: hopnet_crypto::PublicKeyBundle::x25519_v1([0xdd; 32]),
            mesh_grant: mesh_grant(),
            storage_policy: vec![("k".into(), "v".into())],
            consensus_policy: vec![("q".into(), "w".into())],
        };
        assert_eq!(
            encode(&payload),
            new_user_hex()
                + "04026e3202220001ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c220000dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd720000a0bf46c04799fe902a7cbdf63602b3b1a9c1a0c30aab518591116d0cb6c09ac6555555555555555555555555555555555555555555555555555555555555555566666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666601016b01760101710177"
        );
    }

    // Impact: insert_user transactions replay through this payload within
    // the epoch.
    // Should: encode the user, their first root, then the mesh key's id and their grant of it.
    #[test]
    fn insert_user_payload_golden_bytes() {
        let payload = InsertUserPayload {
            new: new_user(),
            mesh_grant: GroupGrant {
                group_key: hopnet_crypto::PublicKeyBundle::x25519_v1([0xdd; 32]).key_id(),
                grant: mesh_grant(),
            },
        };
        assert_eq!(
            encode(&payload),
            new_user_hex()
                + "202f81fc3f20f895101fd5a21edd7cf1ae85942915149e61c5aaf71b4649cbc4bd720000a0bf46c04799fe902a7cbdf63602b3b1a9c1a0c30aab518591116d0cb6c09ac65555555555555555555555555555555555555555555555555555555555555555666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666"
        );
    }
}
