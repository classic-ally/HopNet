//! Host assembly of the canonical state snapshot (RFC-019 S1).
//!
//! Each schema-owning unit declares its own `SNAPSHOT_SECTION` /
//! `NODE_LOCAL_TABLES` next to its DDL; this module assembles them in the
//! `install_schema` walk order (= FK direction) and is the single source
//! of truth for "what is consensus state". The registry test below pins
//! the universe against sqlite_master, so a new table cannot silently
//! escape both the divergence check and the epoch export.

use hopnet_common::snapshot::{self, NodeStateReport, SectionSpec, TableSpec};

use crate::db::DatabaseError;

/// The identity module (RFC-020): who exists — users, nodes, device
/// auth, and the id sequences behind them. Host-crate code, its own
/// section: every other module FK-references these tables, which puts
/// identity at the bottom of the module graph and first in manifest
/// order.
pub const IDENTITY_SECTION: SectionSpec = SectionSpec {
    name: "identity",
    // Born at 0 with the RFC-020 section split; the pre-split lineage
    // ("host" v1-v3) is recorded by the cutover's one-time host@3
    // import mapping, not by this number.
    // v1: schema_ordinals joined (RFC-020 S3, step 0001) — node-local,
    //     so the wire shape is unchanged; the bump is the ordinal
    //     tracking chain position (ordinal IS format_version).
    // v2: node_keys, user_keys and user_roots joined, and device_tokens names
    //     its root generation (RFC-028 Phases 2 and 3, step 0002) —
    //     replicated, so identity@1 artifacts import through the frozen v1
    //     spec below before the step derives the keys from nodes and users.
    // v3: key_commitments joined, and nodes the floors of their staged version
    //     (RFC-028 Phase 4b and §Suite Floor, step 0003) — replicated, so
    //     identity@2 artifacts import through the frozen v2 spec below before
    //     the step creates it empty.
    format_version: 3,
    tables: &[
        TableSpec::exported("sequences"),
        TableSpec::exported("users"),
        TableSpec::exported("nodes"),
        TableSpec::exported("node_keys"),
        TableSpec::exported("user_keys"),
        TableSpec::exported("user_roots"),
        TableSpec::exported("device_tokens"),
        TableSpec::exported("key_commitments"),
    ],
};

/// The identity section as sealed by 2026.12.3 and 2026.12.4 (ordinal 2): no
/// key commitments. FROZEN — the import mapping for identity@2 artifacts.
pub const PRE_COMMITMENTS_IDENTITY_SECTION: SectionSpec = SectionSpec {
    name: "identity",
    format_version: 2,
    tables: &[
        TableSpec::exported("sequences"),
        TableSpec::exported("users"),
        TableSpec::exported("nodes"),
        TableSpec::exported("node_keys"),
        TableSpec::exported("user_keys"),
        TableSpec::exported("user_roots"),
        TableSpec::exported("device_tokens"),
    ],
};

/// The identity section as sealed from 2026.8.6 to 2026.12.2 (ordinal 1):
/// no key or root tables. FROZEN — the import mapping for identity@1 artifacts;
/// step 0002 derives them after import.
pub const PRE_NODE_KEYS_IDENTITY_SECTION: SectionSpec = SectionSpec {
    name: "identity",
    format_version: 1,
    tables: &[
        TableSpec::exported("sequences"),
        TableSpec::exported("users"),
        TableSpec::exported("nodes"),
        TableSpec::exported("device_tokens"),
    ],
};

/// The telemetry module (RFC-020): reliability observations about nodes.
/// Host-crate code, its own section; leaf — nothing references it.
pub const TELEMETRY_SECTION: SectionSpec = SectionSpec {
    name: "telemetry",
    // Born at 0 with the RFC-020 section split (see identity).
    format_version: 0,
    tables: &[
        TableSpec::exported("metrics"),
        TableSpec::exported("fragment_request_metrics"),
    ],
};

/// Identity's node-local tables — outside the snapshot universe
/// entirely: this node's own key/settings singleton, and the ordinal
/// stamp describing THIS FILE's chain position (RFC-020 S3; never
/// consensus state, never carried across an epoch boundary).
pub const IDENTITY_NODE_LOCAL_TABLES: &[&str] = &["this_node", "schema_ordinals"];

/// Telemetry's node-local table — in-flight request tracking, per-node
/// by construction.
pub const TELEMETRY_NODE_LOCAL_TABLES: &[&str] = &["pending_fragment_requests"];

/// All sections, in the install_schema walk order (= FK direction; the
/// section order is therefore also a valid import insert order). The
/// named units sit below the projection seam — same split the schema
/// chain makes in `initialize` — then every registered projection
/// contributes via `Projection::snapshot_section` (RFC-016 amendment,
/// RFC-019 S2). Adding a projection touches zero host lines; adding a
/// named unit = one SNAPSHOT_SECTION const + one line here.
pub fn sections() -> Vec<&'static SectionSpec> {
    let mut sections: Vec<&'static SectionSpec> = vec![
        &IDENTITY_SECTION,
        &TELEMETRY_SECTION,
        &hopnet_consensus::store::SNAPSHOT_SECTION,
        &hopnet_storage::store::SNAPSHOT_SECTION,
    ];
    sections.extend(
        crate::projections::manifests()
            .iter()
            .filter_map(|p| p.snapshot_section()),
    );
    sections
}

/// The dissolved pre-split "host" section, verbatim from before the
/// RFC-020 S1 split (e6011ff) — the ONE-TIME import mapping for
/// artifacts sealed by pre-split binaries (§Cutover). Its tables land
/// in identity/telemetry/consensus-owned tables (names never changed;
/// only section membership moved). Self-retiring: the first
/// post-cutover seal writes the new sections, so this fires only for
/// artifacts of exactly the cutover boundary. FROZEN — the pre-split
/// artifact format can never change again.
pub const PRE_SPLIT_HOST_SECTION: SectionSpec = SectionSpec {
    name: "host",
    format_version: 3,
    tables: &[
        TableSpec::exported("sequences"),
        TableSpec::exported("users"),
        TableSpec::exported("nodes"),
        TableSpec::exported("metrics"),
        TableSpec::exported("fragment_request_metrics"),
        TableSpec::exported("device_tokens"),
        TableSpec::exported("committed_tx_nonces"),
        TableSpec {
            name: "regenesis_state",
            role: snapshot::TableRole::DivergenceOnly,
            excluded_columns: &[],
        },
    ],
};

/// The pre-split consensus section (fv 1): before S1 moved
/// `committed_tx_nonces` and `regenesis_state` in, it covered only the
/// crate-owned trio. Needed beside the host mapping — the current spec
/// would demand `committed_tx_nonces` from a section that never
/// carried it.
pub const PRE_SPLIT_CONSENSUS_SECTION: SectionSpec = SectionSpec {
    name: "consensus",
    format_version: 1,
    tables: &[
        TableSpec::exported("validators"),
        TableSpec::exported("hopnet_consensus_policy"),
        TableSpec {
            name: "decided_blocks",
            role: snapshot::TableRole::DivergenceOnly,
            excluded_columns: &[],
        },
    ],
};

/// How to consume one artifact: which specs to import with (possibly
/// the frozen pre-split mappings), the expected per-section
/// `format_version`s, and the per-module ordinal the database must be
/// materialized at before importing (RFC-020 S5).
#[derive(Debug)]
pub struct ImportPlan {
    pub specs: Vec<&'static SectionSpec>,
    pub expected: std::collections::BTreeMap<String, u32>,
    /// module name -> materialization ordinal. Modules absent from the
    /// artifact are not listed — they stay at head and keep their
    /// replayed/installed seeds (no checkpoint exists to replace them).
    pub targets: std::collections::BTreeMap<&'static str, u32>,
    /// True when the pre-split mapping fired (log/metric surface).
    pub pre_split: bool,
}

/// Resolve an artifact's section headers into an import plan. Loud on
/// anything unrecognized: an unknown section name, or an ordinal that
/// is not a real position of the module's chain.
pub fn resolve_import_plan(headers: &[(String, u32)]) -> Result<ImportPlan, String> {
    let mut plan = ImportPlan {
        specs: Vec::new(),
        expected: std::collections::BTreeMap::new(),
        targets: std::collections::BTreeMap::new(),
        pre_split: false,
    };
    for (name, fv) in headers {
        match name.as_str() {
            "host" => {
                if *fv != PRE_SPLIT_HOST_SECTION.format_version {
                    return Err(format!(
                        "pre-split artifact section host@{fv}: only host@3 (the cutover \
                         boundary) is mappable — older epochs must rebuild"
                    ));
                }
                plan.pre_split = true;
                plan.specs.push(&PRE_SPLIT_HOST_SECTION);
                plan.expected.insert(name.clone(), *fv);
                // The host tables' new owners materialize at their
                // baselines (identity/telemetry are born at 0; the
                // consensus target comes from the consensus header).
                plan.targets
                    .insert("identity", crate::db::chains::IDENTITY_CHAIN.baseline());
                plan.targets
                    .insert("telemetry", crate::db::chains::TELEMETRY_CHAIN.baseline());
            }
            "consensus" if *fv == PRE_SPLIT_CONSENSUS_SECTION.format_version => {
                // Covered-set-only bump (S1): shape of the crate trio
                // is unchanged between 1 and 2, so materialize at the
                // chain baseline (2) and accept the old label.
                plan.pre_split = true;
                plan.specs.push(&PRE_SPLIT_CONSENSUS_SECTION);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert("consensus", 2);
            }
            "identity" if *fv == PRE_COMMITMENTS_IDENTITY_SECTION.format_version => {
                // Covered-set bump (identity step 0003, RFC-028 Phase 4b):
                // identity@2 imports with the frozen v2 spec at ordinal 2,
                // then step 0003 creates key_commitments, empty.
                plan.specs.push(&PRE_COMMITMENTS_IDENTITY_SECTION);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert("identity", *fv);
            }
            "identity" if *fv == PRE_NODE_KEYS_IDENTITY_SECTION.format_version => {
                // Covered-set bump (identity step 0002, RFC-028 Phase 2):
                // identity@1 imports with the frozen v1 spec at ordinal 1,
                // then step 0002 derives node_keys and user_keys.
                plan.specs.push(&PRE_NODE_KEYS_IDENTITY_SECTION);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert("identity", *fv);
            }
            "storage"
                if *fv == hopnet_storage::store::PRE_GRANT_SNAPSHOT_SECTION.format_version =>
            {
                // Wrap reshape (storage step 0008, RFC-028 Phase 2): the
                // covered tables are the same, their wrap columns are not,
                // so storage@7 imports and verifies with the frozen v7
                // spec at ordinal 7, then step 0008 turns its raw X25519
                // wraps into grants.
                plan.specs
                    .push(&hopnet_storage::store::PRE_GRANT_SNAPSHOT_SECTION);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert("storage", *fv);
            }
            "drive" if *fv == hopnet_drive::db::PRE_GRANT_SNAPSHOT_SECTION.format_version => {
                // Wrap reshape (drive step 0002, RFC-028 Phase 2): same
                // covered tables, but pending shares hold raw X25519 wraps,
                // so drive@1 imports with the frozen v1 spec at ordinal 1,
                // then step 0002 turns them into grants.
                plan.specs
                    .push(&hopnet_drive::db::PRE_GRANT_SNAPSHOT_SECTION);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert("drive", *fv);
            }
            "photos" if *fv == hopnet_photos::db::PRE_GRANT_SNAPSHOT_SECTION.format_version => {
                // Wrap reshape (photos step 0002, RFC-028 Phase 2): same
                // covered tables, raw X25519 wrap columns, so photos@1
                // imports with the frozen v1 spec at ordinal 1, then step
                // 0002 turns its wraps into grants.
                plan.specs
                    .push(&hopnet_photos::db::PRE_GRANT_SNAPSHOT_SECTION);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert("photos", *fv);
            }
            "storage"
                if *fv
                    == hopnet_storage::store::PRE_ROTATION_HISTORY_SNAPSHOT_SECTION
                        .format_version =>
            {
                // Node-local bump (storage step 0007, the sweep rotation
                // history): same covered tables, hashed format_version, so
                // storage@6 verifies with the frozen v6 spec at ordinal 6,
                // then fast-forwards through step 0007.
                plan.specs
                    .push(&hopnet_storage::store::PRE_ROTATION_HISTORY_SNAPSHOT_SECTION);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert("storage", *fv);
            }
            "storage"
                if *fv
                    == hopnet_storage::store::PRE_UPLOAD_LEDGER_SNAPSHOT_SECTION.format_version =>
            {
                // Node-local bump (storage step 0006, the own-upload
                // ledger): same covered tables, hashed format_version, so
                // storage@5 verifies with the frozen v5 spec at ordinal 5,
                // then fast-forwards through step 0006.
                plan.specs
                    .push(&hopnet_storage::store::PRE_UPLOAD_LEDGER_SNAPSHOT_SECTION);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert("storage", *fv);
            }
            "storage"
                if *fv
                    == hopnet_storage::store::PRE_ROLLING_SWEEP_SNAPSHOT_SECTION.format_version =>
            {
                // Node-local bump (storage step 0005, the sweep cursor):
                // same covered tables, hashed format_version, so storage@4
                // verifies with the frozen v4 spec at ordinal 4, then
                // fast-forwards through step 0005.
                plan.specs
                    .push(&hopnet_storage::store::PRE_ROLLING_SWEEP_SNAPSHOT_SECTION);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert("storage", *fv);
            }
            "storage"
                if *fv == hopnet_storage::store::PRE_SCAN_INDEX_SNAPSHOT_SECTION.format_version =>
            {
                // Index-only bump (storage step 0004): same tables, but the
                // format_version is hashed, so a storage@3 artifact must be
                // verified with the frozen v3 spec at ordinal 3, then
                // fast-forwarded through step 0004.
                plan.specs
                    .push(&hopnet_storage::store::PRE_SCAN_INDEX_SNAPSHOT_SECTION);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert("storage", *fv);
            }
            "storage"
                if *fv == hopnet_storage::store::PRE_DISK_TRUTH_SNAPSHOT_SECTION.format_version =>
            {
                // Covered-shape bump (RFC-STORAGE-003 S5 added the disk-
                // truth columns): a storage@2 artifact imports with the
                // frozen v2 spec at ordinal 2, then fast-forwards.
                plan.specs
                    .push(&hopnet_storage::store::PRE_DISK_TRUTH_SNAPSHOT_SECTION);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert("storage", *fv);
            }
            "storage"
                if *fv == hopnet_storage::store::PRE_LIFECYCLE_SNAPSHOT_SECTION.format_version =>
            {
                // Covered-set bump (RFC-STORAGE-003 S1 added
                // storage_view_transitions): a storage@1 artifact is
                // imported and verified with the frozen v1 spec at
                // ordinal 1, then fast-forwarded through step 0002.
                plan.specs
                    .push(&hopnet_storage::store::PRE_LIFECYCLE_SNAPSHOT_SECTION);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert("storage", *fv);
            }
            _ => {
                let spec = sections()
                    .into_iter()
                    .find(|s| s.name == name.as_str())
                    .ok_or_else(|| format!("artifact section {name}@{fv} is unknown"))?;
                let chain = crate::db::chains::chains()
                    .into_iter()
                    .find(|c| c.module == name.as_str())
                    .ok_or_else(|| format!("no chain for module {name}"))?;
                if !chain.contains(*fv) {
                    return Err(format!(
                        "artifact section {name}@{fv} names an ordinal outside the {name} chain"
                    ));
                }
                // The format_version is serialized into the artifact and
                // hashed, so the live spec can only verify its own
                // ordinal. An older ordinal needs its frozen spec (an arm
                // above); building it with the live one fails the
                // roundtrip with an opaque hash mismatch (consensus-bugs
                // 19). Refuse here, by name.
                if *fv != spec.format_version {
                    return Err(format!(
                        "artifact section {name}@{fv} has no frozen import spec \
                         (this binary's {name} spec is @{}) — refusing to import",
                        spec.format_version
                    ));
                }
                plan.specs.push(spec);
                plan.expected.insert(name.clone(), *fv);
                plan.targets.insert(chain.module, *fv);
            }
        }
    }
    Ok(plan)
}

/// Union of every unit's node-local tables.
pub fn node_local_tables() -> Vec<&'static str> {
    let mut tables = Vec::new();
    tables.extend_from_slice(IDENTITY_NODE_LOCAL_TABLES);
    tables.extend_from_slice(TELEMETRY_NODE_LOCAL_TABLES);
    tables.extend_from_slice(hopnet_consensus::store::NODE_LOCAL_TABLES);
    tables.extend_from_slice(hopnet_storage::store::NODE_LOCAL_TABLES);
    for projection in crate::projections::manifests() {
        tables.extend_from_slice(projection.node_local_tables());
    }
    tables
}

/// Manifest + height from one transaction snapshot, so the height and
/// every table hash describe the same decided state.
pub fn compute_node_state_tx(tx: &rusqlite::Transaction) -> Result<NodeStateReport, DatabaseError> {
    let consensus_height = crate::db::consensus::get_current_consensus_height(tx)?;
    let manifest = snapshot::compute_manifest(tx, &sections()).map_err(|e| {
        tracing::error!("state snapshot failed: {e}");
        DatabaseError::ProcessingError
    })?;
    Ok(NodeStateReport {
        consensus_height,
        manifest,
    })
}

/// Canonical artifact identity (RFC-019 S5): blake3 over the artifact
/// bytes — the EXPORTED subset only, so it is stable across the seal
/// transition (the boundary machinery mutates only DivergenceOnly
/// state: regenesis_state, decided_blocks). Identically computable by
/// the proposer, every validator at vote time, the artifact writer
/// after the seal, and a joiner verifying its download (S7). The
/// manifest's top hash is deliberately NOT used here: it covers
/// divergence-only tables and changes with every decided height.
pub fn compute_artifact_hash_tx(
    tx: &rusqlite::Transaction,
) -> Result<hopnet_common::Blake3Hash, DatabaseError> {
    let (artifact, _manifest) = snapshot::serialize_snapshot(tx, &sections()).map_err(|e| {
        tracing::error!("artifact serialization failed: {e}");
        DatabaseError::ProcessingError
    })?;
    Ok(hopnet_common::Blake3Hash::new(blake3::hash(&artifact)))
}

/// Import an epoch snapshot artifact into this (fresh) database — the
/// S6 boot-gate entry point, fixed here beside the manifest reader.
/// Caller commits (via crate::db::shared::commit_timed on real paths).
pub fn import_snapshot_tx(
    tx: &rusqlite::Transaction,
    artifact: &[u8],
) -> Result<snapshot::ImportReport, snapshot::SnapshotError> {
    snapshot::import_snapshot(tx, &sections(), artifact)
}

/// Convenience wrapper that manages transaction creation.
pub fn compute_node_state(
    db_connection: Result<r2d2::PooledConnection<crate::db::SqliteConnectionManager>, r2d2::Error>,
) -> Result<NodeStateReport, DatabaseError> {
    let mut conn = db_connection.map_err(|_| DatabaseError::LockError)?;
    let tx = conn.transaction().map_err(|_| DatabaseError::LockError)?;
    compute_node_state_tx(&tx)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::HashSet;

    fn fresh_pool() -> r2d2::Pool<crate::db::SqliteConnectionManager> {
        let manager = crate::db::SqliteConnectionManager::memory();
        let pool = r2d2::Pool::builder()
            .max_size(1)
            .connection_customizer(Box::new(crate::db::shared::SqliteInitializer))
            .build(manager)
            .unwrap();
        crate::db::chains::install(&pool.get().unwrap()).unwrap();
        pool
    }

    /// One or two deterministic rows into EVERY exported table of every
    /// section (all five crates, both roles, the REAL columns, and every
    /// FK chain) — fixed keys, no wall clock, so the artifact bytes are
    /// reproducible forever.
    pub(crate) fn seed(conn: &rusqlite::Connection) {
        conn.execute_batch(
            "INSERT INTO sequences VALUES ('users', 2);
             INSERT INTO users (user_id, username, pubkey, x25519_pubkey, encrypted_privkey, key_salt)
             VALUES (1, 'alice', X'20A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1A1', X'BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB', X'CC03', X'DD04');
             INSERT INTO nodes (node_id, name, owner, pubkey, running_version_code, staged_version_code, version_attested_height)
             VALUES (1, 'n1', 1, X'20AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA', 20260800, NULL, 3);
             INSERT INTO nodes (node_id, name, owner, pubkey) VALUES (2, 'n2', 1, X'20BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB');
             INSERT INTO metrics VALUES (1, 2, '2026-01-01T00:00:00Z', 10.5, 0.25, 0.125, 1000, 5, 1, 100, 50);
             INSERT INTO fragment_request_metrics VALUES (1, 1, 2, 5, 10, 9);
             INSERT INTO device_tokens (id, user_id, api_key_hash, encrypted_device_name, wrapped_user_key)
             VALUES ('dt1', 1, X'EE05', 'abcd', X'FF06');
             INSERT INTO committed_tx_nonces VALUES ('nonce-1');
             INSERT INTO regenesis_state VALUES (1, 2, 20260801, X'5EA1', 7);
             INSERT INTO validators VALUES (1, 1, 1, NULL);
             INSERT INTO validators VALUES (1, 2, 1, NULL);
             INSERT INTO hopnet_consensus_policy VALUES ('ck', 'cv');
             INSERT INTO decided_blocks VALUES (1, X'01', 0, X'B0');
             INSERT INTO decided_blocks VALUES (2, X'02', 0, X'B1');
             INSERT INTO data_blocks (id, modified_at, file_hash, fragment_count, added_bytes, placement_height, file_size)
                 VALUES ('blob1', '2026-01-01T00:00:00Z', X'99', 30, 1, 5, 1000);
             INSERT INTO fragment_hashes VALUES ('blob1', 0, 0, 'f1', X'F1', 0, 1);
             INSERT INTO fragment_inventory (fragment_hash, node_id, self_verified_height)
                 VALUES (X'F1', 1, 42);
             INSERT INTO hopnet_storage_policy VALUES ('sk', 'sv');
             INSERT INTO inodes VALUES ('i1', 1, 'deadbeef', 0, 'blob1');
             INSERT INTO shares VALUES ('blob1', 1);
             INSERT INTO takeouts VALUES ('t1', 1, 1, 0, '2026-01-02T00:00:00Z', 5);
             INSERT INTO imports VALUES ('im1', 1, 1, 0);
             -- Photos: every one of the section's 14 tables, in FK order.
             -- Seeded because the roundtrip gate re-IMPORTS this artifact,
             -- and an empty section executes zero INSERTs — so the
             -- `sections()` contract that section order is a valid insert
             -- order would never be exercised for the unit with the deepest
             -- FK chains. A mis-ordered table there aborts `build_next` on a
             -- FOREIGN KEY violation and parks every node at a real
             -- boundary, with every test still green.
             INSERT INTO shared_libraries VALUES ('lib1', X'11', X'12');
             INSERT INTO shared_library_members VALUES ('lib1', 1);
             INSERT INTO photos VALUES ('ph1', 'lib1', 1, X'17', X'18', NULL, NULL, 'fp1');
             INSERT INTO photo_resources VALUES ('ph1', 0, 'blob1');
             INSERT INTO photo_operations
                 VALUES ('pop1', 'lib1', 'ph1', 0, 0, NULL, 'blob1', X'1B', 1);
             INSERT INTO photo_albums VALUES ('al1', 'lib1', X'1C', X'1D', 1);
             INSERT INTO photo_album_entries VALUES ('al1', 'ph1', 0);
             INSERT INTO photo_favorites VALUES ('ph1', 1);
             INSERT INTO photo_changes VALUES ('ph1', 6);
             INSERT INTO photo_view_changes VALUES (1, 'lib1', 6);
             INSERT INTO photo_ingress_responsibility VALUES (1, 'lib1', 'dt1', 'op2');",
        )
        .unwrap();
        // Head-shape only: the pre-split artifact fixture seeds the
        // all-baselines shape, where storage@1 has no transition record
        // yet (its frozen spec is the import mapping for that shape).
        let has_transitions: bool = conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_master
                                WHERE type = 'table' AND name = 'storage_view_transitions')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        if has_transitions {
            conn.execute_batch("INSERT INTO storage_view_transitions VALUES (3, X'A1');")
                .unwrap();
        }
        seed_keys(conn);
        seed_wraps(conn);
        seed_incoming_share(conn);
        seed_photo_wraps(conn);
    }

    /// The seeded nodes' and user's generation-0 keys and a rotated root, where
    /// the shape has them (identity step 0002 on).
    fn seed_keys(conn: &rusqlite::Connection) {
        let has_keys: bool = conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_master
                                WHERE type = 'table' AND name = 'node_keys')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        if !has_keys {
            return;
        }
        for (node_id, key) in [(1, [0xAA; 32]), (2, [0xBB; 32])] {
            let key = hopnet_crypto::PublicKeyBundle::ed25519_v1(key);
            for purpose in ["sig", "transport"] {
                conn.execute(
                    "INSERT INTO node_keys VALUES (?, 0, ?, ?, ?)",
                    rusqlite::params![node_id, purpose, key.key_id(), key],
                )
                .unwrap();
            }
        }
        let (sig, kem) = (
            hopnet_crypto::PublicKeyBundle::ed25519_v1([0xA1; 32]),
            hopnet_crypto::PublicKeyBundle::x25519_v1([0xBB; 32]),
        );
        hopnet_projection::user_keys::insert_generation(conn, 1, 0, &sig, &kem).unwrap();
        conn.execute_batch("INSERT INTO user_roots VALUES (1, 1, NULL, X'CA', X'9B', 4);")
            .unwrap();
        seed_commitment(conn);
    }

    /// User 1's commitment for that root, and what node 1's staged version works
    /// with, where the shape has them (identity step 0003 on).
    fn seed_commitment(conn: &rusqlite::Connection) {
        let has_commitments: bool = conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_master
                                WHERE type = 'table' AND name = 'key_commitments')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        if has_commitments {
            let commitment = hopnet_crypto::node_key_commitment(&[0xA1; 32]);
            conn.execute(
                "INSERT INTO key_commitments VALUES ('user', 1, 1, ?, 5)",
                [commitment],
            )
            .unwrap();
            conn.execute_batch(
                "UPDATE nodes SET staged_version_code = 20260801, staged_kem_write_floor = 2,
                                  staged_kem_read_floor = 0 WHERE node_id = 1",
            )
            .unwrap();
        }
    }

    /// The seed's photo key wraps, all user 1's: a photo's metadata key, a
    /// library key and an invite. Raw X25519 columns before photos step
    /// 0002, the same wraps as grants from it.
    fn seed_photo_wraps(conn: &rusqlite::Connection) {
        let has_grants: bool = conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM pragma_table_info('photo_metadata_access')
                                WHERE name = 'grant')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        for (table, row, eph) in [
            ("shared_library_keys", "'lib1', {}", 0xE4u8),
            ("shared_library_invites", "'lib1', 1, 1, 'op1'", 0xE5),
            ("photo_metadata_access", "'ph1', {}", 0xE6),
        ] {
            let (eph, wrapped) = ([eph; 32], [0x7A; 48]);
            if has_grants {
                let grant =
                    hopnet_crypto::Grant::from_x25519_v1(&[0xBB; 32], &eph, &wrapped).unwrap();
                let recipient = format!("X'{}'", hex::encode(grant.recipient().as_bytes()));
                let row = row.replace("{}", &recipient);
                conn.execute(
                    &format!("INSERT INTO {table} VALUES ({row}, ?1)"),
                    rusqlite::params![grant],
                )
                .unwrap();
            } else {
                let row = row.replace("{}", "1");
                conn.execute(
                    &format!("INSERT INTO {table} VALUES ({row}, ?1, ?2)"),
                    rusqlite::params![eph, wrapped],
                )
                .unwrap();
            }
        }
    }

    /// The seed's pending share to user 1, with a v0 display name. Its file
    /// access is a raw X25519 wrap before drive step 0002 (a real bincode
    /// row, so an older-shape artifact's build runs the step for real), and
    /// the same wrap as a grant from it.
    fn seed_incoming_share(conn: &rusqlite::Connection) {
        use std::str::FromStr;
        let has_grants: bool = conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM pragma_table_info('incoming_shares')
                                WHERE name = 'display_name_grant')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let blob_id =
            hopnet_common::CustomUUID::from_str("00000000-0000-7000-8000-0000000000b1").unwrap();
        let (user, eph, wrapped) = ([0xBB; 32], [0xE3; 32], [0x79; 48]);
        let file_access = if has_grants {
            let access = hopnet_storage::BlobAccess {
                blob_id,
                grant: hopnet_crypto::Grant::from_x25519_v1(&user, &eph, &wrapped).unwrap(),
            };
            bincode::serde::encode_to_vec(&access, bincode::config::standard()).unwrap()
        } else {
            let raw = (blob_id, user, eph, wrapped.to_vec());
            bincode::serde::encode_to_vec(&raw, bincode::config::standard()).unwrap()
        };
        conn.execute(
            "INSERT INTO incoming_shares
                 (id, data_block_id, sender_id, recipient_id, file_access,
                  display_ephemeral_pubkey, encrypted_display_name)
             VALUES ('s1', 'blob1', 1, 1, ?1, X'AD', X'AE')",
            rusqlite::params![file_access],
        )
        .unwrap();
    }

    /// The seed's key wraps: user 1's wrap of blob1, the mesh key, and
    /// user 1's grant of it. Raw X25519 rows before storage step 0008
    /// (real lengths, so an older-shape artifact's build runs the step for
    /// real), the same wraps as grants from it.
    fn seed_wraps(conn: &rusqlite::Connection) {
        let has_grants: bool = conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM pragma_table_info('blob_access')
                                WHERE name = 'recipient_key_id')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let (user, mesh) = ([0xBB; 32], [0xAB; 32]);
        let blob = ([0xE1; 32], [0x77; 48]);
        let mesh_wrap = ([0xE2; 32], [0x78; 48]);
        if has_grants {
            let grant = |(eph, wrapped): ([u8; 32], [u8; 48])| {
                hopnet_crypto::Grant::from_x25519_v1(&user, &eph, &wrapped).unwrap()
            };
            let (blob, mesh_wrap) = (grant(blob), grant(mesh_wrap));
            let mesh = hopnet_crypto::PublicKeyBundle::x25519_v1(mesh);
            conn.execute(
                "INSERT INTO blob_access VALUES ('blob1', ?1, ?2)",
                rusqlite::params![blob.recipient(), blob],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO group_keys VALUES (?1, 'mesh', '', 0, ?2, 0, NULL)",
                rusqlite::params![mesh.key_id(), mesh],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO group_key_access VALUES (?1, ?2, ?3)",
                rusqlite::params![mesh.key_id(), mesh_wrap.recipient(), mesh_wrap],
            )
            .unwrap();
        } else {
            conn.execute(
                "INSERT INTO blob_access VALUES ('blob1', ?1, ?2, ?3)",
                rusqlite::params![user, blob.0, blob.1],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO mesh_key VALUES (1, ?1, 1)",
                rusqlite::params![mesh],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO mesh_key_access VALUES (?1, ?2, ?3)",
                rusqlite::params![user, mesh_wrap.0, mesh_wrap.1],
            )
            .unwrap();
        }
    }

    // Should: cover exactly the full schema — covered tables plus
    // node-local tables equal sqlite_master's user tables, with no
    // overlap and no table in two sections.
    // Impact: a new table cannot silently escape both the divergence
    // universe and the epoch export set; it must be classified at birth.
    #[test]
    fn registry_covers_schema_exactly() {
        let pool = fresh_pool();
        let conn = pool.get().unwrap();

        let mut stmt = conn
            .prepare(
                "SELECT name FROM sqlite_master
                 WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
            )
            .unwrap();
        let schema_tables: HashSet<String> = stmt
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();

        let mut covered: HashSet<String> = HashSet::new();
        for section in sections() {
            for table in section.tables {
                assert!(
                    covered.insert(table.name.to_string()),
                    "table {} appears in two sections",
                    table.name
                );
            }
        }
        let node_local: HashSet<String> =
            node_local_tables().iter().map(|t| t.to_string()).collect();

        assert!(
            covered.is_disjoint(&node_local),
            "covered ∩ node-local: {:?}",
            covered.intersection(&node_local).collect::<Vec<_>>()
        );
        let universe: HashSet<String> = covered.union(&node_local).cloned().collect();
        assert_eq!(
            universe,
            schema_tables,
            "unclassified: {:?}; stale: {:?}",
            schema_tables.difference(&universe).collect::<Vec<_>>(),
            universe.difference(&schema_tables).collect::<Vec<_>>()
        );
    }

    // Impact: index and trigger ownership is implicit — an object
    // belongs to its table's module (RFC-020) — so secondary DDL on an
    // unclaimed table would silently escape both the divergence
    // universe and the module chains.
    // Should: attach every index, trigger, and view to a table the
    // registry claims.
    #[test]
    fn secondary_ddl_attaches_to_claimed_tables() {
        let pool = fresh_pool();
        let conn = pool.get().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT name, tbl_name FROM sqlite_master \
                 WHERE type IN ('index', 'trigger', 'view') \
                 AND name NOT LIKE 'sqlite_%'",
            )
            .unwrap();
        let secondary: Vec<(String, String)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(!secondary.is_empty());

        let mut claimed: HashSet<&'static str> = HashSet::new();
        for section in sections() {
            claimed.extend(section.tables.iter().map(|t| t.name));
        }
        claimed.extend(node_local_tables());

        for (name, tbl_name) in secondary {
            assert!(
                claimed.contains(tbl_name.as_str()),
                "{name} attaches to unclaimed table {tbl_name}"
            );
        }
    }

    // Should: produce the pinned top hash and per-section hashes on a
    // freshly installed empty schema.
    // Impact: golden anchor for the whole assembly — any change to the
    // covered set, section order, or encoding shows up here first.
    #[test]
    fn empty_db_golden() {
        let pool = fresh_pool();
        let report = compute_node_state(pool.get()).unwrap();
        assert_eq!(report.consensus_height, 0);

        let actual: Vec<(String, String)> = report
            .manifest
            .sections
            .iter()
            .map(|s| (s.name.clone(), s.section_hash.to_hex()))
            .collect();
        let expected: Vec<(String, String)> = EMPTY_SECTION_HASHES
            .iter()
            .map(|(n, h)| (n.to_string(), h.to_string()))
            .collect();
        assert_eq!(actual, expected);
        assert_eq!(report.manifest.top_hash.to_hex(), EMPTY_TOP_HASH);
    }

    const EMPTY_TOP_HASH: &str = "9dabd1253032d6f15e9b553b67749420672d5f9552d876234b204f1def87431c";
    const EMPTY_SECTION_HASHES: &[(&str, &str)] = &[
        (
            "identity",
            "e935beeb146bbc8e5e2f3e22cac901a41f2e46caa132316475ff7f3ae7f2c166",
        ),
        (
            "telemetry",
            "b4994290b2f8b7b813a66f541982c1f5ebc69c6c7a2d648442337709ee699079",
        ),
        (
            "consensus",
            "62d94827859d6760294d88f1e23528e2f7118808336bcb26a6ca458e6a50541b",
        ),
        (
            // v2 (RFC-STORAGE-003 S1): storage_view_transitions joined
            // the covered set and data_blocks gained a column. v3 (S5):
            // fragment_inventory gained the disk-truth columns.
            "storage",
            "ff6b42eb34ecf0b07022161456bc1da292139bcd1ad979e614cc312934e6f665",
        ),
        (
            "drive",
            "5c0cd2ac9fac32c6c63b2025919abb51eea9ab354ad00cbe82b2bb05f7faa9e9",
        ),
        (
            "photos",
            "36481744989303b89b9134340961baba9b91478914d51c773cb69a8cb1e930e3",
        ),
        (
            "takeout",
            "e8512917a2d0f7620d5478afe5c02fef48aaec907d11415fccbff27dbec8966e",
        ),
    ];

    // Should: produce the pinned top hash, artifact hash, and artifact
    // length for the seeded deterministic fixture.
    #[test]
    fn seeded_db_golden() {
        let pool = fresh_pool();
        seed(&pool.get().unwrap());
        let mut conn = pool.get().unwrap();
        let tx = conn.transaction().unwrap();
        let (artifact, manifest) =
            hopnet_common::snapshot::serialize_snapshot(&tx, &sections()).unwrap();

        assert_eq!(manifest.top_hash.to_hex(), SEEDED_TOP_HASH);
        assert_eq!(
            blake3::hash(&artifact).to_hex().to_string(),
            SEEDED_ARTIFACT_HASH
        );
        assert_eq!(artifact.len(), SEEDED_ARTIFACT_LEN);
    }

    const SEEDED_TOP_HASH: &str =
        "bdc30f7483d722b9aac2141facd317f639bf109c0cbe7b220136e6b59e18e88c";
    const SEEDED_ARTIFACT_HASH: &str =
        "fd2a04579b66e2acb8fd5cc06f41b4e31f23900b47e608843e5e480dd681f5a9";
    // 5159 pre-split + 25: the "host" section header (16 bytes) became
    // identity (20) + telemetry (21) headers. Row bytes unchanged — the
    // delta being exactly the header arithmetic is the cheap proof the
    // RFC-020 S1 split moved no table content. 5184 + 118 at
    // RFC-STORAGE-003 S1: the desired_placement_height column on blob1
    // and the one-row storage_view_transitions table (see the seed);
    // + 55 at S5: the three disk-truth columns on the one inventory row.
    // + 243 at RFC-028 Phase 2: the seed's wraps became real-length
    // grants keyed by key id (blob and mesh-key access) and a bundle mesh
    // key, in place of the old placeholder bytes; + 154 for the pending
    // share's file access, a real bincode grant in place of one byte, and
    // its NULL display-name grant; + 250 for the photo metadata, library and
    // invite wraps as real grants, and user 1's key at its real length;
    // + 617 for the two nodes' keys at their real length and node_keys.
    // + 556 at RFC-028 Phase 3: user_keys (333), user_roots (164), the
    // device's root_generation (28) and user 1's signing key at its real
    // length (31); + 178 as group_keys (245) and group_key_access (282) take
    // over from mesh_key (125) and mesh_key_access (224); + 82 as two photos
    // tables name a key id where they named a user (41 each).
    // + 194 at Phase 4b: key_commitments, with one user's; + 79 for what node
    // 1's staged version works with.
    const SEEDED_ARTIFACT_LEN: usize = 7710;

    // Should: report identical manifests from the hash-only walk and the
    // full export, and byte-identical artifacts from two independently
    // built databases with the same logical content.
    // Impact: rebuild determinism across nodes is the whole point — this
    // includes the REAL metric columns, the one value class where SQLite
    // itself offers no cross-version text stability.
    #[test]
    fn serialize_matches_manifest_and_rebuilds_deterministically() {
        let pool_a = fresh_pool();
        seed(&pool_a.get().unwrap());
        let pool_b = fresh_pool();
        seed(&pool_b.get().unwrap());

        let report = compute_node_state(pool_a.get()).unwrap();
        let mut conn_a = pool_a.get().unwrap();
        let tx_a = conn_a.transaction().unwrap();
        let (artifact_a, manifest_a) =
            hopnet_common::snapshot::serialize_snapshot(&tx_a, &sections()).unwrap();
        drop(tx_a);
        let mut conn_b = pool_b.get().unwrap();
        let tx_b = conn_b.transaction().unwrap();
        let (artifact_b, manifest_b) =
            hopnet_common::snapshot::serialize_snapshot(&tx_b, &sections()).unwrap();

        assert_eq!(manifest_a, report.manifest);
        assert_eq!(manifest_a, manifest_b);
        assert_eq!(artifact_a, artifact_b);
    }

    /// Exported-role table manifests — the subset the post-import parity
    /// check compares (DivergenceOnly tables legitimately differ on a
    /// fresh database).
    fn exported_tables(
        manifest: &hopnet_common::SnapshotManifest,
    ) -> Vec<&hopnet_common::TableManifest> {
        manifest
            .sections
            .iter()
            .flat_map(|s| {
                s.tables
                    .iter()
                    .filter(|t| t.role == hopnet_common::TableRole::Exported)
            })
            .collect()
    }

    // Should: serialize the seeded five-section fixture, import it into
    // a second freshly initialized database, and get an equal top hash,
    // equal per-section hashes, equal exported table manifests, and a
    // byte-identical re-serialized artifact; the excluded node-local
    // columns land as fresh-node values.
    // Should not: compare DivergenceOnly manifests — decided_blocks
    // differs on a fresh node by design.
    // Impact: this is RFC-019 S2's acceptance gate over the real schema,
    // foreign-key chains included — the epoch boundary's state-transfer
    // contract.
    #[test]
    fn fresh_db_import_roundtrip_gate() {
        let source_pool = fresh_pool();
        seed(&source_pool.get().unwrap());
        let mut source = source_pool.get().unwrap();
        let tx = source.transaction().unwrap();
        let (artifact, manifest_src) =
            hopnet_common::snapshot::serialize_snapshot(&tx, &sections()).unwrap();
        drop(tx);

        let target_pool = fresh_pool();
        let mut target = target_pool.get().unwrap();
        {
            let tx = target.transaction().unwrap();
            let report = import_snapshot_tx(&tx, &artifact).unwrap();
            assert!(report.skipped.is_empty());
            assert_eq!(report.imported.len(), 7);
            tx.commit().unwrap();
        }

        let tx = target.transaction().unwrap();
        let (artifact_again, manifest_re) =
            hopnet_common::snapshot::serialize_snapshot(&tx, &sections()).unwrap();
        assert_eq!(artifact_again, artifact);
        assert_eq!(manifest_re.top_hash, manifest_src.top_hash);
        for (re, src) in manifest_re.sections.iter().zip(&manifest_src.sections) {
            assert_eq!(re.section_hash, src.section_hash, "section {}", re.name);
        }
        assert_eq!(
            exported_tables(&manifest_re),
            exported_tables(&manifest_src)
        );

        let (stored_locally, self_verified): (i64, Option<i64>) = tx
            .query_row(
                "SELECT stored_locally, self_verified_height
                 FROM fragment_hashes fh JOIN fragment_inventory fi
                 ON fh.fragment_hash = fi.fragment_hash",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(stored_locally, 0);
        assert_eq!(self_verified, None);
    }

    // Should not: import into a database that already has covered rows;
    // the error names the first non-empty table.
    #[test]
    fn import_into_nonempty_db_fails_loudly() {
        let source_pool = fresh_pool();
        seed(&source_pool.get().unwrap());
        let mut source = source_pool.get().unwrap();
        let tx = source.transaction().unwrap();
        let (artifact, _) = hopnet_common::snapshot::serialize_snapshot(&tx, &sections()).unwrap();
        drop(tx);

        let target_pool = fresh_pool();
        seed(&target_pool.get().unwrap());
        let mut target = target_pool.get().unwrap();
        let tx = target.transaction().unwrap();
        let err = import_snapshot_tx(&tx, &artifact).unwrap_err();
        assert!(matches!(
            err,
            hopnet_common::snapshot::SnapshotError::TargetNotEmpty { ref table }
                if table == "sequences"
        ));
    }

    // Should: skip a section missing from the import registry with an
    // UnknownSection report, import the rest, and recompute a top hash
    // that DIFFERS from the source's.
    // Impact: a skipped section surfaces as certificate mismatch — the
    // property the S6 boot gate turns into fatal-or-informed.
    #[test]
    fn import_with_missing_registry_section_skips_and_diverges() {
        let source_pool = fresh_pool();
        seed(&source_pool.get().unwrap());
        let mut source = source_pool.get().unwrap();
        let tx = source.transaction().unwrap();
        let (artifact, manifest_src) =
            hopnet_common::snapshot::serialize_snapshot(&tx, &sections()).unwrap();
        drop(tx);

        let all = sections();
        // Drop the LAST section (takeout) rather than a fixed index, so
        // registering a new projection cannot silently turn this into a
        // two-section-missing test.
        let without_takeout = &all[..all.len() - 1];
        assert_eq!(all.last().unwrap().name, "takeout");
        let target_pool = fresh_pool();
        let mut target = target_pool.get().unwrap();
        let tx = target.transaction().unwrap();
        let report =
            hopnet_common::snapshot::import_snapshot(&tx, without_takeout, &artifact).unwrap();
        assert_eq!(report.imported.len(), 6);
        assert_eq!(report.skipped.len(), 1);
        assert_eq!(report.skipped[0].name, "takeout");
        assert_eq!(
            report.skipped[0].reason,
            hopnet_common::snapshot::SkipReason::UnknownSection
        );

        // Compare over the FULL registry, not `without_takeout`. Computing
        // the target manifest from the reduced list asserted nothing:
        // `compute_top_hash` folds `sections.len()` into its preimage, so a
        // 5-section and a 6-section manifest differ unconditionally — and
        // the skipped section's rows were never even walked, so a skip path
        // that silently INSERTED every row would have passed too.
        let manifest_target = hopnet_common::snapshot::compute_manifest(&tx, &all).unwrap();

        // The imported sections are byte-identical to the source's...
        for (target, src) in manifest_target
            .sections
            .iter()
            .zip(manifest_src.sections.iter())
        {
            assert_eq!(target.name, src.name, "section order must be stable");
            if target.name != "takeout" {
                assert_eq!(
                    target.section_hash, src.section_hash,
                    "section {} must import byte-identically",
                    target.name
                );
            }
        }

        // ...and the skipped one is NOT, because its rows never landed.
        let find = |m: &hopnet_common::snapshot::SnapshotManifest| {
            m.sections
                .iter()
                .find(|s| s.name == "takeout")
                .expect("takeout section present in both manifests")
                .section_hash
        };
        assert_ne!(
            find(&manifest_target),
            find(&manifest_src),
            "a skipped section must not match the source it was skipped from"
        );
        // The assertion a silently-inserting skip path cannot survive.
        assert_eq!(
            tx.query_row("SELECT COUNT(*) FROM takeouts", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0,
            "the skipped section's rows must not have been inserted"
        );

        // And the property the test is named for: the divergence surfaces
        // as a top-hash mismatch, which is what the S6 boot gate turns into
        // a certificate refusal.
        assert_ne!(manifest_target.top_hash, manifest_src.top_hash);
    }
}
