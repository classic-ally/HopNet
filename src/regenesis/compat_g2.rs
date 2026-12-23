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

    /// One lineage record as a generation-2 release seals it: a chain-bound
    /// (format 2) `regenesis_commit` and suite-tagged commit signatures.
    /// Pinned bytes, deliberately decoupled from the fixture builders —
    /// fixture drift must never edit a frozen file. 600 bytes.
    const LINEAGE_RECORD_HEX: &str = concat!(
        "0102fcc0273501030303030303030303030303030303030303030303030303",
        "03030303030303038e744d1480f1d67a9d6f3ac637f68f129c98ccbc2c8ff2",
        "eaa0860cd9a01f5d5807020202020202020202020202020202020202020202",
        "0202020202020202020202086d616a6f7269747902028a88e3dd7409f195fd",
        "52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c048139770ea87d17",
        "5f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394f6208e744d14",
        "80f1d67a9d6f3ac637f68f129c98ccbc2c8ff2eaa0860cd9a01f5d58070001",
        "20020202020202020202020202020202020202020202020202020202020202",
        "020201000210726567656e657369735f636f6d6d6974260202020202020202",
        "02020202020202020202020202020202020202020202020207fcc027350110",
        "0000000000007000800000000000000102343cacccf041ef35a1b015038ef8",
        "344a9af3e9140f708fcaf8f299ec303700ce420001d43b2212602cc2c00591",
        "433988b4f95c3bb53fc52fa6fd2dddf3c4c4a980c7c6abe24beedd67f85bf9",
        "7c11c7218781c03e6d5c8d613073b38d1ec2767850bd0d00ac0700208e744d",
        "1480f1d67a9d6f3ac637f68f129c98ccbc2c8ff2eaa0860cd9a01f5d580202",
        "42000165894713bcfea79436adbf14d21a4c147144223b0b6384df34fd9ed7",
        "53ee7ce78a59697a2b429169982c809c157528ea27f06307ca946eb1aaa1c8",
        "be53cb68090442000105ddcae5353bfcbe43e76f1ed18a1db816f21181512b",
        "befae283402253887fa4a21bb3ea4fdd0c12a946422d60fb03e768f4406c9c",
        "c2d8170edd48fec3c02002",
    );

    // Impact: the reached-into encoding (RFC-025 §Scope Classes) — a
    // straggler's OLD binary parses these bytes hop by hop, so this golden
    // transitively pins LineageRecord, EpochGenesisRecord, Block, the
    // format-2 Transaction with its KeyId and tagged Sig, and the
    // certificate's tagged WireSig. Reshaping ANY of them strands every
    // straggler while the wire-type goldens still pass.
    // Should: decode the pinned record, verify its content, and re-encode
    // every layer back to the identical bytes.
    #[test]
    fn lineage_record_closure_golden() {
        let bytes = hex::decode(LINEAGE_RECORD_HEX).unwrap();
        let record = crate::regenesis::genesis::decode_lineage(&bytes).unwrap();
        assert_eq!(record.record.epoch, 2);
        assert_eq!(record.record.seal_height, 7);
        assert_eq!(record.record.snapshot_hash, [2; 32]);
        assert_eq!(record.record.quorum_profile, "majority");
        assert_eq!(record.record.seated.len(), 2);
        assert_eq!(encode(&record), bytes, "lineage wire format drifted");

        let block: hopnet_consensus::types::Block =
            hopnet_consensus::codec::decode(&record.final_block).unwrap();
        block.verify().unwrap();
        let tx = &block.data.transactions[0];
        assert_eq!(tx.rpc.function, "regenesis_commit");
        assert!(tx.is_chain_bound());
        assert_eq!(tx.submitter_node(), 1);
        assert_eq!(
            hopnet_consensus::codec::encode(&block).unwrap(),
            record.final_block,
            "final_block encoding drifted"
        );

        let cert: hopnet_consensus::codec::WireCommitCertificate =
            hopnet_consensus::codec::decode(&record.final_cert).unwrap();
        assert_eq!(cert.signatures.len(), 2);
        assert!(
            cert.signatures
                .iter()
                .all(|(_, sig)| matches!(sig, hopnet_consensus::codec::WireSig::Tagged(_)))
        );
        assert_eq!(
            hopnet_consensus::codec::encode(&cert).unwrap(),
            record.final_cert,
            "final_cert encoding drifted"
        );
    }
}
