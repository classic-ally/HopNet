//! Generation-2 frozen inventory: the regenesis scope's wire vocabulary
//! (RFC-025 §Scope Classes, §The Generation Contract).
//!
//! FROZEN ONCE RELEASED. This file may contain nothing but vocabulary
//! types, protocol constants, the GENERATION label, and their byte
//! goldens — any change after the release tag fails
//! `scripts/check-compat-freeze.sh` unless `COMPAT_HEAD` was bumped (a
//! mint adds `compat_g3.rs`, never edits this file). The normative byte
//! contract is `hopnet-comms/docs/wire.md`. The reached-into
//! LineageRecord encoding (RFC-025 §Scope Classes) is generation
//! content too, even though the type stays in `genesis.rs`.

use serde::{Deserialize, Serialize};

/// The generation this module's vocabulary belongs to. Pinned against
/// the served window by the cross-crate tie test in `net::scopes`.
pub const GENERATION: u32 = 2;

/// Lineage records per LineageFetch response. Each is small (one record,
/// one final block, one certificate), so the cap is about bounding a
/// single frame, not about pagination in practice.
pub const LINEAGE_FETCH_MAX: u64 = 32;

/// Snapshot chunk ceiling — the fragment precedent's size, comfortably
/// under the transport's 8MB receiver-enforced frame cap.
pub const SNAPSHOT_CHUNK_MAX: u64 = 4 * 1024 * 1024;

#[derive(Serialize, Deserialize, Debug)]
pub enum RegenesisNetRequest {
    /// Epoch identity probe: what epoch is this node on, what can it serve.
    EpochInfo,
    /// Lineage records for epochs `from_epoch..`, ascending and contiguous,
    /// capped at LINEAGE_FETCH_MAX per response.
    LineageFetch { from_epoch: u64 },
    /// Artifact identity for the server's CURRENT epoch (v1 serves the
    /// latest snapshot only). Also the PREPARE step: a server that must
    /// recompute materializes the artifact file here, so subsequent chunk
    /// reads are plain file reads.
    SnapshotInfo { epoch: u64 },
    /// One artifact byte range. `len` is clamped to SNAPSHOT_CHUNK_MAX;
    /// a read at or past EOF returns empty data.
    SnapshotChunk { epoch: u64, offset: u64, len: u64 },
}

#[derive(Serialize, Deserialize, Debug)]
pub enum RegenesisNetResponse {
    EpochInfo {
        epoch: u64,
        decided_height: u64,
        /// H for a database born from a boundary; None on epoch 1.
        epoch_genesis_height: Option<u64>,
        /// Lowest lineage record on disk (normally 2); None = none.
        lineage_from: Option<u64>,
    },
    /// Encoded LineageRecord bytes (the exact on-disk encoding), ascending.
    Lineage {
        records: Vec<Vec<u8>>,
    },
    SnapshotInfo {
        epoch: u64,
        total_len: u64,
        snapshot_hash: [u8; 32],
    },
    SnapshotChunk {
        data: Vec<u8>,
    },
    /// Honest refusal: the requested epoch is not served, or the artifact
    /// is unrecoverable here (lost file, state advanced past H, rollback
    /// window closed). The requester rotates peers.
    NotAvailable {
        reason: String,
    },
    Error {
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode<T: serde::Serialize>(value: &T) -> Vec<u8> {
        bincode::serde::encode_to_vec(value, bincode::config::standard()).unwrap()
    }

    // Impact: these bytes are the generation-2 wire contract for epoch
    // rejoin — silent drift strands every straggler at the next boundary
    // (wire.md).
    // Should: encode every request verb exactly — variant varint, field
    // varints in declaration order, including the multi-byte thresholds.
    #[test]
    fn g2_request_goldens() {
        assert_eq!(encode(&RegenesisNetRequest::EpochInfo), [0x00]);
        assert_eq!(
            encode(&RegenesisNetRequest::LineageFetch { from_epoch: 2 }),
            [0x01, 0x02]
        );
        assert_eq!(
            encode(&RegenesisNetRequest::SnapshotInfo { epoch: 2 }),
            [0x02, 0x02]
        );
        assert_eq!(
            encode(&RegenesisNetRequest::SnapshotChunk {
                epoch: 2,
                offset: 4096,
                len: SNAPSHOT_CHUNK_MAX,
            }),
            [
                0x03, // variant
                0x02, // epoch
                0xFB, 0x00, 0x10, // offset 4096 (u16 varint)
                0xFC, 0x00, 0x00, 0x40, 0x00, // len 4 MiB (u32 varint)
            ]
        );
    }

    // Should: encode every response verb exactly — Option tags, length
    // prefixes on vectors and strings, and the UNPREFIXED fixed hash
    // array.
    #[test]
    fn g2_response_goldens() {
        assert_eq!(
            encode(&RegenesisNetResponse::EpochInfo {
                epoch: 2,
                decided_height: 7,
                epoch_genesis_height: Some(7),
                lineage_from: Some(2),
            }),
            [0x00, 0x02, 0x07, 0x01, 0x07, 0x01, 0x02]
        );
        assert_eq!(
            encode(&RegenesisNetResponse::Lineage {
                records: vec![vec![0xAA, 0xBB]],
            }),
            [0x01, 0x01, 0x02, 0xAA, 0xBB]
        );
        let mut snapshot_info = vec![0x02, 0x02, 0xFB, 0x2F, 0x02];
        snapshot_info.extend_from_slice(&[0xAB; 32]); // fixed array: raw, no prefix
        assert_eq!(
            encode(&RegenesisNetResponse::SnapshotInfo {
                epoch: 2,
                total_len: 559,
                snapshot_hash: [0xAB; 32],
            }),
            snapshot_info
        );
        assert_eq!(
            encode(&RegenesisNetResponse::SnapshotChunk {
                data: vec![0x01, 0x02, 0x03],
            }),
            [0x03, 0x03, 0x01, 0x02, 0x03]
        );
        assert_eq!(
            encode(&RegenesisNetResponse::NotAvailable {
                reason: "gone".into(),
            }),
            [0x04, 0x04, b'g', b'o', b'n', b'e']
        );
        assert_eq!(
            encode(&RegenesisNetResponse::Error {
                message: "bad".into(),
            }),
            [0x05, 0x03, b'b', b'a', b'd']
        );
    }

    // Impact: the license for serving generation 1 with the head handler
    // — the first divergence between these encodings forces a real
    // adapter (or a deliberate revert), never a silent strand.
    // Should: encode every verb byte-identically to its
    // generation-1 counterpart.
    #[test]
    fn g1_encodings_equal_g2_encodings() {
        use super::super::compat_g1 as g1;
        assert_eq!(
            encode(&RegenesisNetRequest::EpochInfo),
            encode(&g1::RegenesisNetRequest::EpochInfo)
        );
        assert_eq!(
            encode(&RegenesisNetRequest::LineageFetch { from_epoch: 2 }),
            encode(&g1::RegenesisNetRequest::LineageFetch { from_epoch: 2 })
        );
        assert_eq!(
            encode(&RegenesisNetRequest::SnapshotInfo { epoch: 2 }),
            encode(&g1::RegenesisNetRequest::SnapshotInfo { epoch: 2 })
        );
        assert_eq!(
            encode(&RegenesisNetRequest::SnapshotChunk {
                epoch: 2,
                offset: 4096,
                len: 4 * 1024 * 1024,
            }),
            encode(&g1::RegenesisNetRequest::SnapshotChunk {
                epoch: 2,
                offset: 4096,
                len: 4 * 1024 * 1024,
            })
        );
        assert_eq!(
            encode(&RegenesisNetResponse::EpochInfo {
                epoch: 2,
                decided_height: 7,
                epoch_genesis_height: Some(7),
                lineage_from: Some(2),
            }),
            encode(&g1::RegenesisNetResponse::EpochInfo {
                epoch: 2,
                decided_height: 7,
                epoch_genesis_height: Some(7),
                lineage_from: Some(2),
            })
        );
        assert_eq!(
            encode(&RegenesisNetResponse::Lineage {
                records: vec![vec![0xAA, 0xBB]],
            }),
            encode(&g1::RegenesisNetResponse::Lineage {
                records: vec![vec![0xAA, 0xBB]],
            })
        );
        assert_eq!(
            encode(&RegenesisNetResponse::SnapshotInfo {
                epoch: 2,
                total_len: 559,
                snapshot_hash: [0xAB; 32],
            }),
            encode(&g1::RegenesisNetResponse::SnapshotInfo {
                epoch: 2,
                total_len: 559,
                snapshot_hash: [0xAB; 32],
            })
        );
        assert_eq!(
            encode(&RegenesisNetResponse::SnapshotChunk {
                data: vec![0x01, 0x02, 0x03],
            }),
            encode(&g1::RegenesisNetResponse::SnapshotChunk {
                data: vec![0x01, 0x02, 0x03],
            })
        );
        assert_eq!(
            encode(&RegenesisNetResponse::NotAvailable {
                reason: "gone".into(),
            }),
            encode(&g1::RegenesisNetResponse::NotAvailable {
                reason: "gone".into(),
            })
        );
        assert_eq!(
            encode(&RegenesisNetResponse::Error {
                message: "bad".into(),
            }),
            encode(&g1::RegenesisNetResponse::Error {
                message: "bad".into(),
            })
        );
    }
}
