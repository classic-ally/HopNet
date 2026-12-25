//! Substrate-owned wire/state types.

use hopnet_crypto::{Grant, KeyId};
use serde::{Deserialize, Serialize};

pub use hopnet_common::{Blake3Hash, CustomUUID};

/// A blob's stable identity (today's `data_block_id`). Random UUIDv7 —
/// public, plaintext-independent; seeds placement and never changes across
/// the blob's life (rekey mints a NEW blob id).
pub type BlobId = CustomUUID;

/// One grant of a group's private key to a member (`group_key_access`). The
/// grant itself is bound to the group key it opens to, so a wrong
/// `group_key` cannot open.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GroupGrant {
    /// Which generation of which group.
    pub group_key: KeyId,
    pub grant: Grant,
}

/// One blob's placement commit: records the consensus height whose
/// validator/metrics snapshot the placement was computed against. Batched —
/// the engine submits `Vec<PlacementUpdate>` as ONE `update_placement_heights`
/// transaction per flush window. (Storage-owned tx payload, decision #0.)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementUpdate {
    pub blob_id: BlobId,
    pub placement_height: u64,
}

/// Batch of orphaned blob ids for consensus deletion (storage-owned tx
/// payload). Liveness gates (takeout in flight, reference providers) are
/// the HOST's responsibility before submitting.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct DeleteOrphanedDataBlocksPayload {
    pub data_block_ids: Vec<BlobId>,
}

/// Differential self-attestation report for fragment inventory synchronization
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SelfCheckFragments {
    /// Node performing the self-check
    pub node_id: i32,

    /// Consensus height when this check was performed
    pub self_verified_height: u64,

    /// The builder's inventory row count at build time. Informational
    /// since the apply became idempotent (appliers log a mismatch at DEBUG,
    /// never gate on it); kept for wire stability. New builders send 0.
    pub previous_count: u32,

    /// Fragments found locally but not in consensus inventory
    pub fragments_added: Vec<Blake3Hash>,

    /// Fragments in consensus inventory but not found locally
    pub fragments_removed: Vec<Blake3Hash>,
}

impl SelfCheckFragments {
    /// Check if this is an empty report (no changes)
    pub fn is_empty(&self) -> bool {
        self.fragments_added.is_empty() && self.fragments_removed.is_empty()
    }
}

/// Disk-truth attestation (RFC-STORAGE-003 S5): the fragments this node
/// saw on its own disk this cycle (`present` — existence- or content-
/// verified, stamped `verified_height = height`, provenance self-scan) and
/// the rows it marks suspect (never by self-scan; the proof-of-possession
/// successor's hook). Storage-owned tx payload, function `attest_fragments`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FragmentAttestation {
    pub node_id: i32,
    /// Consensus height the verification was performed against.
    pub height: u64,
    pub present: Vec<Blake3Hash>,
    pub suspect: Vec<Blake3Hash>,
}

impl FragmentAttestation {
    pub fn is_empty(&self) -> bool {
        self.present.is_empty() && self.suspect.is_empty()
    }
}

/// One wrap of a per-blob key to one recipient, sealed under
/// `WrapDomain::BLOB` bound to the blob id. Replicated state: rides
/// consensus transactions and lands in the `blob_access` table, keyed by
/// the grant's recipient [`KeyId`] — the substrate is user-agnostic.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BlobAccess {
    pub blob_id: BlobId,
    pub grant: Grant,
}

impl BlobAccess {
    /// Who can open it: a user's key or the mesh key.
    pub fn recipient(&self) -> KeyId {
        self.grant.recipient()
    }
}

#[cfg(test)]
mod golden {
    use super::*;
    use crate::store::{BlobInsertOp, FragmentMeta};

    fn encode<T: Serialize>(value: &T) -> String {
        hex::encode(bincode::serde::encode_to_vec(value, bincode::config::standard()).unwrap())
    }

    fn blob_id() -> BlobId {
        "00000000-0000-7000-8000-0000000000b1".parse().unwrap()
    }

    fn access() -> BlobAccess {
        BlobAccess {
            blob_id: blob_id(),
            grant: Grant::from_x25519_v1(&[0x11; 32], &[0x22; 32], &[0x33; 48]).unwrap(),
        }
    }

    // Impact: rides every blob-creating and sharing transaction (drive
    // stores it bincoded in incoming_shares.file_access); a change orphans
    // stored shares.
    // Should: encode the blob id, then the length-prefixed canonical grant.
    #[test]
    fn blob_access_golden_bytes() {
        assert_eq!(encode(&access()), "10000000000000700080000000000000b172000073d66a7b8c63f1c69ea96bb378a8a380f20c2de5d69376fceda49651b0ba8b6f2222222222222222222222222222222222222222222222222222222222222222333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333");
    }

    // Impact: rides insert_user and library transactions into group_key_access.
    // Should: encode the group key's id, then the length-prefixed canonical
    // grant.
    #[test]
    fn group_grant_golden_bytes() {
        let grant = GroupGrant {
            group_key: hopnet_crypto::PublicKeyBundle::x25519_v1([0x99; 32]).key_id(),
            grant: Grant::from_x25519_v1(&[0x44; 32], &[0x55; 32], &[0x66; 48]).unwrap(),
        };
        assert_eq!(encode(&grant), "20a0bf46c04799fe902a7cbdf63602b3b1a9c1a0c30aab518591116d0cb6c09ac67200009c83dcd16e69646e2be9e41453252c4c88c4ce85fef65e3f2ac49438bce5eddc5555555555555555555555555555555555555555555555555555555555555555666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666");
    }

    // Impact: every blob-creating transaction nests this op.
    // Should: encode the blob, its fragments and its access grants in
    // field order.
    #[test]
    fn blob_insert_op_golden_bytes() {
        let op = BlobInsertOp {
            blob_id: blob_id(),
            integrity_hash: Blake3Hash::from_bytes([0x77; 32]),
            added_bytes: 3,
            file_size: 1024,
            fragments: vec![FragmentMeta {
                blob_id: blob_id(),
                chunk_number: 0,
                local_index: 1,
                fragment_id: "00000000-0000-7000-8000-0000000000f1".parse().unwrap(),
                fragment_hash: Blake3Hash::from_bytes([0x88; 32]),
                recovery: true,
            }],
            access: vec![access()],
        };
        assert_eq!(
            encode(&op),
            "10000000000000700080000000000000b120777777777777777777777777777777777777777777777777777777777777777703fb00040110000000000000700080000000000000b1000110000000000000700080000000000000f1208888888888888888888888888888888888888888888888888888888888888888010110000000000000700080000000000000b172000073d66a7b8c63f1c69ea96bb378a8a380f20c2de5d69376fceda49651b0ba8b6f2222222222222222222222222222222222222222222222222222222222222222333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333"
        );
    }
}
