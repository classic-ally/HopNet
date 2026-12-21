//! Drive transaction envelopes (RFC-015).
//!
//! Wire types for the drive projection's consensus transactions — moved
//! verbatim from the host's `files::handlers` / `shares::types` (the
//! handlers themselves stay host-side until Stage D3). Serde field order
//! is bincode-frozen within a release; do not reorder.
//!
//! Evolution regime: these types are locked-class vocabulary (RFC-025) —
//! they may evolve in place per release because regenesis (RFC-019) seals
//! pre-boundary blocks behind the snapshot and RFC-025 exact-version-locks
//! the consensus/txforward scopes. A release carrying such a change MUST
//! NOT ship before RFC-025 enforcement is merged, and MUST activate at a
//! regenesis boundary (RFC-021 staged flow) — see issue #62 for the first
//! use of this regime (ModifyItemPayload.replace).

use crate::model::Inode;
use hopnet_common::CustomUUID;
use serde::{Deserialize, Serialize};

/// The DRIVE projection's insert envelope: substrate blob registrations
/// (crate sub-payloads) alongside the inodes that reference them by id.
/// Both halves apply in ONE handler transaction — blob + first reference
/// are atomic, so mark-and-sweep never observes a zero-ref blob.
/// (Envelope ownership: this type belongs to the drive projection and
/// extracts with it to hopnet-drive.)
#[derive(Serialize, Deserialize, Debug)]
pub struct DriveInsertPayload {
    pub blob_ops: Vec<hopnet_storage::store::BlobInsertOp>,
    pub inodes: Vec<Inode>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct DeleteFilesPayload {
    pub encrypted_path: String,
    pub user_id: i32,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ModifyItemPayload {
    pub user_id: i32,
    pub inode_id: CustomUUID,               // Stable inode identifier
    pub new_encrypted_path: Option<String>, // New path if renaming/moving
    /// Content change, when present. `blob_op: None` means the content is
    /// now EMPTY — the inode's data_id becomes NULL (no blob exists for
    /// empty content; RFC-014).
    pub content_update: Option<DriveContentUpdate>,
    // Phase 2b: Share propagation — pre-computed updates for pending incoming_shares
    pub incoming_share_updates: Option<Vec<IncomingShareUpdate>>,
    /// POSIX rename(2): atomically replace an occupied destination
    /// (delete-then-move inside the handler's transaction). Appended
    /// 2026-08 under the RFC-025 evolution regime (module header).
    pub replace: bool,
}

/// Drive-scoped content-update sub-payload (extracts with the projection).
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct DriveContentUpdate {
    pub blob_op: Option<hopnet_storage::store::BlobInsertOp>,
}

/// Pre-computed file_access blob update for a pending incoming_share.
/// The route handler creates these because only it has the decrypted per-file key.
/// The consensus handler applies them during propagation.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct IncomingShareUpdate {
    pub incoming_share_id: CustomUUID,
    pub new_file_access_blob: Vec<u8>,
}

// --- Share consensus payloads (moved verbatim from the host's
// `shares::types` at Stage D3; the host re-exports at the old path).
// Serde field order is bincode-frozen; do not reorder. ---

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ShareFilePayload {
    pub id: CustomUUID,
    pub data_block_id: CustomUUID,
    pub sender_id: i32,
    pub recipient_id: i32,
    pub file_access: Vec<u8>, // bincode-encoded FileAccess for recipient
    pub display_ephemeral_pubkey: Vec<u8>, // 32 bytes X25519 ephemeral public key
    pub encrypted_display_name: Vec<u8>, // ChaCha20-Poly1305 ciphertext
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct AcceptSharePayload {
    pub incoming_share_id: CustomUUID,
    pub recipient_id: i32,
    pub encrypted_path: String,
    pub inode_id: CustomUUID,
    pub parent_folder_inodes: Vec<(CustomUUID, String)>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct DeclineSharePayload {
    pub incoming_share_id: CustomUUID,
    pub user_id: i32,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct UnsharePayload {
    pub inode_id: CustomUUID,
    pub user_id: i32,
}

#[cfg(test)]
mod golden {
    use super::*;

    fn encode<T: Serialize>(value: &T) -> String {
        hex::encode(bincode::serde::encode_to_vec(value, bincode::config::standard()).unwrap())
    }

    // Impact: RFC-028 Phase 2 moves the file wrap to a Grant and the
    // display name to a sealed SymKey; these bytes are the frozen
    // predecessor that pre-boundary share transactions carry.
    // Should: encode the ids, then the length-prefixed file access, the
    // display-name ephemeral key and its ciphertext, in field order.
    #[test]
    fn share_file_payload_v1_golden_bytes() {
        let payload = ShareFilePayload {
            id: "00000000-0000-7000-8000-0000000000a1".parse().unwrap(),
            data_block_id: "00000000-0000-7000-8000-0000000000b1".parse().unwrap(),
            sender_id: 1,
            recipient_id: 2,
            file_access: vec![0x11; 4],
            display_ephemeral_pubkey: vec![0x22; 32],
            encrypted_display_name: vec![0x33; 20],
        };
        assert_eq!(
            encode(&payload),
            "10000000000000700080000000000000a110000000000000700080000000000000b102040411111111202222222222222222222222222222222222222222222222222222222222222222143333333333333333333333333333333333333333"
        );
    }

    // Should: encode the incoming share id, then the length-prefixed
    // file access bytes.
    #[test]
    fn incoming_share_update_v1_golden_bytes() {
        let update = IncomingShareUpdate {
            incoming_share_id: "00000000-0000-7000-8000-0000000000a2".parse().unwrap(),
            new_file_access_blob: vec![0x44; 4],
        };
        assert_eq!(
            encode(&update),
            "10000000000000700080000000000000a20444444444"
        );
    }
}
