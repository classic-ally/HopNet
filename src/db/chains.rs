//! Host assembly of the RFC-020 schema chains.
//!
//! Mirrors `db::snapshot::sections()` exactly: same modules, same
//! order (manifest order = FK direction, so chain order is a valid
//! creation order). Host-owned modules declare their chains here —
//! including consensus's, whose baseline covers two host-DDL tables
//! (`committed_tx_nonces`, `regenesis_state`): a module is a
//! schema-ownership unit, not a crate, and the embeddable
//! hopnet-consensus crate never learns the app's transaction envelope.

use hopnet_common::{Chain, Step};

#[path = "../../migrations/identity/0002_keys.rs"]
mod step_0002_keys;

/// The identity module's chain — see `snapshot::IDENTITY_SECTION`.
pub static IDENTITY_CHAIN: Chain = Chain {
    module: "identity",
    steps: &[
        Step::sql(
            0,
            "init",
            include_str!("../../migrations/identity/0000_init.sql"),
        ),
        Step::sql(
            1,
            "schema_ordinals",
            include_str!("../../migrations/identity/0001_schema_ordinals.sql"),
        ),
        Step::rust(2, "keys", step_0002_keys::keys),
        Step::sql(
            3,
            "post_quantum_keys",
            include_str!("../../migrations/identity/0003_post_quantum_keys.sql"),
        ),
    ],
};

/// The telemetry module's chain — see `snapshot::TELEMETRY_SECTION`.
pub static TELEMETRY_CHAIN: Chain = Chain {
    module: "telemetry",
    steps: &[Step::sql(
        0,
        "init",
        include_str!("../../migrations/telemetry/0000_init.sql"),
    )],
};

/// The consensus module's chain. Baseline ordinal 2 adopts the
/// section's pre-chain `format_version` history (§Cutover).
pub static CONSENSUS_CHAIN: Chain = Chain {
    module: "consensus",
    steps: &[Step::sql(
        2,
        "init",
        include_str!("../../migrations/consensus/0002_init.sql"),
    )],
};

/// Every module's chain, in `sections()` order.
pub fn chains() -> Vec<&'static Chain> {
    let mut chains: Vec<&'static Chain> = vec![
        &IDENTITY_CHAIN,
        &TELEMETRY_CHAIN,
        &CONSENSUS_CHAIN,
        &hopnet_storage::store::CHAIN,
    ];
    chains.extend(crate::projections::manifests().iter().map(|p| p.chain()));
    chains
}

/// Schema lifecycle errors (RFC-020 S3): everything the boot dispatch
/// can refuse on. Loud by design — every variant names what disagreed.
#[derive(Debug)]
pub enum SchemaError {
    Chain(hopnet_common::chain::ChainError),
    Db(rusqlite::Error),
    /// The stamp table's contents disagree with the compiled chains:
    /// missing module, stray module, or an ordinal that is not a real
    /// chain position.
    InvalidStamp {
        detail: String,
    },
    /// The database's schema does not hash to what its recorded (or
    /// adopted) position requires. Failure Modes: refuse loudly and
    /// park; never guess.
    FingerprintMismatch {
        context: &'static str,
        expected: String,
        actual: String,
    },
}

impl std::fmt::Display for SchemaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Chain(e) => write!(f, "{e}"),
            Self::Db(e) => write!(f, "schema db error: {e}"),
            Self::InvalidStamp { detail } => write!(f, "invalid schema_ordinals stamp: {detail}"),
            Self::FingerprintMismatch {
                context,
                expected,
                actual,
            } => write!(
                f,
                "schema fingerprint mismatch ({context}): expected {expected}, found {actual} — \
                 refusing to guess (RFC-020 Failure Modes)"
            ),
        }
    }
}

impl std::error::Error for SchemaError {}

impl From<hopnet_common::chain::ChainError> for SchemaError {
    fn from(e: hopnet_common::chain::ChainError) -> Self {
        Self::Chain(e)
    }
}
impl From<rusqlite::Error> for SchemaError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Db(e)
    }
}

/// THE installer (RFC-020 S2): replay every chain to head, then stamp
/// the file with its position (S3). The only way a fresh HopNet schema
/// comes to exist — `initialize` is gone, and the per-crate installer
/// batches with it.
pub fn install(conn: &rusqlite::Connection) -> Result<(), SchemaError> {
    hopnet_common::chain::replay_all(conn, &chains())?;
    // Shadowing gate (RFC-CONSENSUS-002 S1, relocated from
    // `initialize`): the consensus module owns validators; a stray
    // CREATE TABLE in another module's step would shadow it and lose
    // departure_kind. Fail loudly at install.
    conn.prepare("SELECT departure_kind FROM validators LIMIT 0")
        .map_err(|source| hopnet_common::chain::ChainError::Step {
            module: "consensus",
            ordinal: CONSENSUS_CHAIN.head(),
            slug: "validators shadowing gate",
            source,
        })?;
    write_stamps(conn)?;
    Ok(())
}

/// Canonical schema rows — the shared basis of every parity gate and
/// the fingerprint. Ordered, internal `sqlite_autoindex_*` excluded.
pub fn schema_rows(
    conn: &rusqlite::Connection,
) -> Result<Vec<(String, String, String, String)>, rusqlite::Error> {
    let mut stmt = conn.prepare(
        "SELECT type, name, tbl_name, sql FROM sqlite_master \
         WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' \
         ORDER BY type, name",
    )?;
    let rows: Vec<(String, String, String, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<Result<_, _>>()?;
    // Runtime work tables (and anything indexed on them) are node-local
    // pipeline state, not schema: a node restarted mid-takeout or holding a
    // finished import must still boot.
    Ok(rows
        .into_iter()
        .filter(|(_, _, tbl, _)| !hopnet_takeout::db::is_work_table(tbl))
        .collect())
}

/// blake3 over the canonical schema rows — "what shape is this file",
/// independent of row content and page layout.
pub fn schema_fingerprint(conn: &rusqlite::Connection) -> Result<String, rusqlite::Error> {
    let mut hasher = blake3::Hasher::new();
    for (ty, name, tbl, sql) in schema_rows(conn)? {
        for part in [&ty, &name, &tbl, &sql] {
            hasher.update(&(part.len() as u32).to_le_bytes());
            hasher.update(part.as_bytes());
        }
    }
    Ok(hasher.finalize().to_hex().to_string())
}

/// Stamp the file at every chain's head. INSERT OR REPLACE: install
/// stamps from birth, fast-forward re-stamps after applying steps.
pub fn write_stamps(conn: &rusqlite::Connection) -> Result<(), rusqlite::Error> {
    for chain in chains() {
        conn.execute(
            "INSERT OR REPLACE INTO schema_ordinals (module, ordinal) VALUES (?1, ?2)",
            rusqlite::params![chain.module, chain.head()],
        )?;
    }
    Ok(())
}

/// Read this file's recorded positions.
pub fn read_stamps(
    conn: &rusqlite::Connection,
) -> Result<std::collections::BTreeMap<String, u32>, rusqlite::Error> {
    let mut stmt = conn.prepare("SELECT module, ordinal FROM schema_ordinals")?;
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect()
}

/// What kind of database file boot is looking at (RFC-020 S3).
/// Errors PROPAGATE — a corrupt database must never read as Fresh and
/// get reinstalled over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaState {
    /// No user tables at all: install from nothing.
    Fresh,
    /// Has the ordinal stamp: validate + fast-forward.
    Stamped,
    /// Has user tables but predates the stamp (built ≤ S2, or arriving
    /// via the S6 cutover): adopt-at-baseline if the fingerprint
    /// agrees, then fast-forward.
    LegacyUnstamped,
}

pub fn assess(conn: &rusqlite::Connection) -> Result<SchemaState, rusqlite::Error> {
    let user_tables: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        [],
        |r| r.get(0),
    )?;
    if user_tables == 0 {
        return Ok(SchemaState::Fresh);
    }
    let stamped: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'schema_ordinals'",
        [],
        |r| r.get(0),
    )?;
    Ok(if stamped > 0 {
        SchemaState::Stamped
    } else {
        SchemaState::LegacyUnstamped
    })
}

fn reference_fingerprint(at_baseline: bool) -> Result<String, SchemaError> {
    let conn = rusqlite::Connection::open_in_memory()?;
    for chain in chains() {
        let to = if at_baseline {
            chain.baseline()
        } else {
            chain.head()
        };
        hopnet_common::chain::replay(&conn, chain, to)?;
    }
    Ok(schema_fingerprint(&conn)?)
}

/// Adopt a pre-stamp database (§Cutover: "stamped, not migrated").
/// Sound because a stampless database is by construction at every
/// chain's BASELINE — stamps exist from S3 onward, so anything without
/// one was built when only baselines existed (S1/S2 dev files, or the
/// cutover's sealed pre-chain shape, generated byte-identical). The
/// fingerprint check enforces exactly that; anything else is
/// fatal-loud. Fast-forward afterwards applies every post-baseline
/// step and writes the real stamps.
pub fn adopt_legacy(conn: &rusqlite::Connection) -> Result<(), SchemaError> {
    let actual = schema_fingerprint(conn)?;
    let expected = reference_fingerprint(true)?;
    if actual != expected {
        return Err(SchemaError::FingerprintMismatch {
            context: "legacy adopt vs baseline shape",
            expected,
            actual,
        });
    }
    // The stamp table itself is post-baseline DDL; create it via the
    // identity steps above baseline, then record baseline positions
    // for every module — fast_forward owns the rest.
    hopnet_common::chain::advance(
        conn,
        &IDENTITY_CHAIN,
        IDENTITY_CHAIN.baseline(),
        IDENTITY_CHAIN.head(),
    )?;
    for chain in chains() {
        let recorded = if chain.module == "identity" {
            chain.head()
        } else {
            chain.baseline()
        };
        conn.execute(
            "INSERT OR REPLACE INTO schema_ordinals (module, ordinal) VALUES (?1, ?2)",
            rusqlite::params![chain.module, recorded],
        )?;
    }
    Ok(())
}

/// One fast-forward pass inside the CALLER's transaction (RFC-020 S4:
/// the epoch boot transition owns the transaction): validate stamps,
/// apply the gap for every chain, re-stamp, verify the final
/// fingerprint. Never commits.
pub fn fast_forward_tx(tx: &rusqlite::Connection) -> Result<u32, SchemaError> {
    let stamps = read_stamps(tx)?;

    let chains = chains();
    for stamped_module in stamps.keys() {
        if !chains.iter().any(|c| c.module == stamped_module) {
            return Err(SchemaError::InvalidStamp {
                detail: format!("stamp for unknown module {stamped_module}"),
            });
        }
    }
    let mut applied = 0;
    for chain in &chains {
        let from = *stamps
            .get(chain.module)
            .ok_or_else(|| SchemaError::InvalidStamp {
                detail: format!("no stamp for module {}", chain.module),
            })?;
        if !chain.contains(from) {
            return Err(SchemaError::InvalidStamp {
                detail: format!("module {} stamped at unknown ordinal {from}", chain.module),
            });
        }
        applied += hopnet_common::chain::advance(tx, chain, from, chain.head())?;
    }
    write_stamps(tx)?;

    let actual = schema_fingerprint(tx)?;
    let expected = reference_fingerprint(false)?;
    if actual != expected {
        return Err(SchemaError::FingerprintMismatch {
            context: "post fast-forward vs head shape",
            expected,
            actual,
        });
    }
    Ok(applied)
}

/// Standalone fast-forward: one transaction, committed with the
/// instrumented commit (project rule). The boot dispatch's entry.
pub fn fast_forward(conn: &mut rusqlite::Connection) -> Result<u32, SchemaError> {
    let tx = conn.transaction()?;
    let applied = fast_forward_tx(&tx)?;
    crate::db::shared::commit_timed(tx)?;
    Ok(applied)
}

/// Build an artifact's contents in a SCRATCH database at the
/// ARTIFACT'S shape, verify it there, then fast-forward the scratch to
/// head (RFC-020 S5). The scratch is disposable: its exported rows are
/// transplanted into a head-shaped target afterwards; its node-local
/// content is never used. `scratch` must be a fresh, empty database
/// (own connection — chain step SQL is unqualified, so it cannot run
/// against an ATTACHed schema).
pub fn build_artifact_db(
    scratch: &rusqlite::Connection,
    plan: &crate::db::snapshot::ImportPlan,
    artifact: &[u8],
    expected_hash: &[u8; 32],
) -> Result<(), SchemaError> {
    let tx_like = scratch; // one autocommit connection; caller owns lifetime
    // Materialize: covered modules at their artifact ordinals,
    // everything else at head (absent modules keep their seeds — no
    // checkpoint exists to replace them; they are not transplanted).
    for chain in chains() {
        let to = plan
            .targets
            .get(chain.module)
            .copied()
            .unwrap_or_else(|| chain.head());
        hopnet_common::chain::replay(tx_like, chain, to)?;
    }
    // The §Execution truncate: replay planted seeds (contract rule 3);
    // the artifact carries their certified, evolved descendants.
    for table in covered_exported_tables(plan) {
        tx_like.execute(&format!("DELETE FROM \"{table}\""), [])?;
    }
    // Ordinal-aware import at the artifact's shape; skips are fatal.
    let report = {
        // import needs a Transaction; scratch is ours alone, so a
        // plain unchecked transaction is fine.
        let tx = scratch.unchecked_transaction()?;
        let report = hopnet_common::snapshot::import_snapshot_expecting(
            &tx,
            &plan.specs,
            &plan.expected,
            artifact,
        )
        .map_err(|e| SchemaError::InvalidStamp {
            detail: format!("artifact import: {e}"),
        })?;
        tx.commit()?;
        report
    };
    if !report.skipped.is_empty() {
        return Err(SchemaError::InvalidStamp {
            detail: format!("artifact import skipped sections: {:?}", report.skipped),
        });
    }
    // Verify AT THE ARTIFACT'S SHAPE: re-serializing with the plan's
    // specs (old names/fvs, header order) must reproduce the certified
    // bytes. This is the roundtrip gate relocated where it can survive
    // migrations.
    let tx = scratch.unchecked_transaction()?;
    let (roundtrip, _manifest) = hopnet_common::snapshot::serialize_snapshot(&tx, &plan.specs)
        .map_err(|e| SchemaError::InvalidStamp {
            detail: format!("roundtrip serialize: {e}"),
        })?;
    drop(tx);
    if blake3::hash(&roundtrip).as_bytes() != expected_hash {
        return Err(SchemaError::FingerprintMismatch {
            context: "artifact roundtrip at artifact shape",
            expected: hex::encode(expected_hash),
            actual: blake3::hash(&roundtrip).to_hex().to_string(),
        });
    }
    // Fast-forward the scratch to head so the transplant is
    // head-shape → head-shape.
    for chain in chains() {
        let from = plan
            .targets
            .get(chain.module)
            .copied()
            .unwrap_or_else(|| chain.head());
        hopnet_common::chain::advance(tx_like, chain, from, chain.head())?;
    }
    Ok(())
}

/// Every exported table the plan's artifact covers, in plan (= FK)
/// order, named as they were at the artifact's shape.
fn covered_exported_tables(plan: &crate::db::snapshot::ImportPlan) -> Vec<&'static str> {
    plan.specs
        .iter()
        .flat_map(|s| s.tables.iter())
        .filter(|t| t.role == hopnet_common::snapshot::TableRole::Exported)
        .map(|t| t.name)
        .collect()
}

/// Every table the head schema exports for the modules the plan covers, in
/// section (= FK) order: the set the transplant replaces. The artifact's own
/// list ([`covered_exported_tables`]) will not do once the scratch is at head,
/// because the steps in between drop tables and derive new ones.
fn head_exported_tables(plan: &crate::db::snapshot::ImportPlan) -> Vec<&'static str> {
    crate::db::snapshot::sections()
        .into_iter()
        .filter(|s| plan.targets.contains_key(s.name))
        .flat_map(|s| s.tables.iter())
        .filter(|t| t.role == hopnet_common::snapshot::TableRole::Exported)
        .map(|t| t.name)
        .collect()
}

/// Transplant the artifact-covered exported rows from an ATTACHed
/// scratch (schema name `scratch`, already fast-forwarded to head)
/// into the head-shaped target, inside the CALLER's transaction.
///
/// CONTRACT: the caller runs the connection with `foreign_keys = OFF`
/// (set outside the transaction) and gates success on
/// [`assert_fk_clean`] afterwards — the SQLite-recommended shape for
/// whole-table replacement (its own 12-step ALTER procedure). Node-
/// local rows referencing replaced exported rows make enforcement-
/// during-replacement impossible in either order.
pub fn transplant_from_scratch(
    tx: &rusqlite::Connection,
    plan: &crate::db::snapshot::ImportPlan,
) -> Result<(), SchemaError> {
    for table in head_exported_tables(plan) {
        tx.execute(&format!("DELETE FROM \"{table}\""), [])
            .map_err(|e| SchemaError::InvalidStamp {
                detail: format!("transplant delete {table}: {e}"),
            })?;
        tx.execute(
            &format!("INSERT INTO \"{table}\" SELECT * FROM scratch.\"{table}\""),
            [],
        )
        .map_err(|e| SchemaError::InvalidStamp {
            detail: format!("transplant insert {table}: {e}"),
        })?;
    }
    Ok(())
}

/// What [`transplant_preserving_local_flags`] carried across the
/// transplant.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CarriedFlags {
    /// Rows the transplant would have reset that were flagged again
    /// because the pre-transplant inventory held their hash locally.
    pub carried: usize,
    /// Distinct hashes still unflagged after the carry that the
    /// pre-transplant inventory did not know at all (fragments that
    /// appeared in epochs this node missed), in ascending order. Only
    /// collected when `carried > 0`: with nothing carried the reconcile
    /// walks the store instead and has no use for the list.
    pub unknown: Vec<[u8; 32]>,
}

/// [`transplant_from_scratch`] that keeps this node's `stored_locally`
/// flags (RFC-019 S7, consensus-bugs 22). The column is node-local and
/// excluded from the artifact, so the plain transplant brings every
/// `fragment_hashes` row back unflagged. The pre-transplant flags are
/// the sweep-maintained truth about this node's disk, so they are
/// snapshotted by hash before the transplant and re-applied after it,
/// inside the CALLER's transaction. No fragment file is touched.
///
/// Same contract as [`transplant_from_scratch`] (FK enforcement off,
/// [`assert_fk_clean`] afterwards).
pub fn transplant_preserving_local_flags(
    tx: &rusqlite::Connection,
    plan: &crate::db::snapshot::ImportPlan,
) -> Result<CarriedFlags, SchemaError> {
    // One row per distinct hash: `local` = 1 if any row with that hash
    // was flagged. Both fills are index-only scans (the partial local
    // index, then idx_fragment_hash), so they cost seconds even at
    // millions of rows.
    tx.execute_batch(
        "DROP TABLE IF EXISTS temp.known_frag;
         CREATE TEMP TABLE known_frag (
             fragment_hash BLOB PRIMARY KEY,
             local INTEGER NOT NULL
         ) WITHOUT ROWID;
         INSERT OR IGNORE INTO temp.known_frag (fragment_hash, local)
             SELECT fragment_hash, 1 FROM fragment_hashes
             WHERE stored_locally = 1 AND fragment_hash IS NOT NULL;
         INSERT OR IGNORE INTO temp.known_frag (fragment_hash, local)
             SELECT fragment_hash, 0 FROM fragment_hashes
             WHERE fragment_hash IS NOT NULL;",
    )?;

    transplant_from_scratch(tx, plan)?;

    let carried = tx.execute(
        "UPDATE fragment_hashes SET stored_locally = 1
         WHERE stored_locally = 0
           AND fragment_hash IN (SELECT fragment_hash FROM temp.known_frag WHERE local = 1)",
        [],
    )?;
    let unknown = if carried > 0 {
        let mut stmt = tx.prepare(
            "SELECT DISTINCT fh.fragment_hash FROM fragment_hashes fh
             WHERE fh.stored_locally = 0
               AND NOT EXISTS (SELECT 1 FROM temp.known_frag k
                               WHERE k.fragment_hash = fh.fragment_hash)
             ORDER BY fh.fragment_hash",
        )?;
        let rows = stmt.query_map([], |r| r.get::<_, Vec<u8>>(0))?;
        let mut unknown = Vec::new();
        for row in rows {
            if let Ok(hash) = <[u8; 32]>::try_from(row?.as_slice()) {
                unknown.push(hash);
            }
        }
        unknown
    } else {
        Vec::new()
    };
    tx.execute_batch("DROP TABLE temp.known_frag;")?;
    Ok(CarriedFlags { carried, unknown })
}

/// The explicit post-transplant integrity gate: zero rows from
/// `PRAGMA foreign_key_check`, or a loud refusal naming the dangles.
pub fn assert_fk_clean(conn: &rusqlite::Connection) -> Result<(), SchemaError> {
    let mut stmt = conn.prepare("PRAGMA foreign_key_check")?;
    let dangles: Vec<(String, i64, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    if !dangles.is_empty() {
        return Err(SchemaError::InvalidStamp {
            detail: format!(
                "foreign key dangles after transplant (first {}): {:?}",
                dangles.len().min(5),
                &dangles[..dangles.len().min(5)]
            ),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema_rows(conn: &rusqlite::Connection) -> Vec<(String, String, String, String)> {
        super::schema_rows(conn).unwrap()
    }

    // Impact: migrations/schema.sql is the one READABLE rendering of the
    // current schema (the parity reference since `initialize` died at
    // S2); if it drifts from what replay actually builds, reviewers
    // read a schema no node runs.
    // Should: keep the checked-in generated snapshot byte-identical to
    // the replay-built schema.
    #[test]
    fn schema_snapshot_matches_replay() {
        let snapshot = rusqlite::Connection::open_in_memory().unwrap();
        snapshot
            .execute_batch(include_str!("../../migrations/schema.sql"))
            .unwrap();

        let replayed = rusqlite::Connection::open_in_memory().unwrap();
        install(&replayed).unwrap();

        let replayed_rows = schema_rows(&replayed);
        assert!(!replayed_rows.is_empty());
        assert_eq!(
            schema_rows(&snapshot),
            replayed_rows,
            "migrations/schema.sql is stale — regenerate it: \
             cargo test --lib regenerate_schema_snapshot -- --ignored"
        );
    }

    // Not a test: the regeneration ritual for migrations/schema.sql.
    // Run after landing a chain step:
    //   cargo test --lib regenerate_schema_snapshot -- --ignored
    #[test]
    #[ignore = "writes migrations/schema.sql; run explicitly to regenerate"]
    fn regenerate_schema_snapshot() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        install(&conn).unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT sql FROM sqlite_master \
                 WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY rowid",
            )
            .unwrap();
        let statements: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let mut out = String::from(
            "-- GENERATED — do not edit. The chain (migrations/<module>/) is\n\
             -- the schema authority; this file is its readable rendering,\n\
             -- kept honest by the schema_snapshot_matches_replay gate.\n\
             -- Regenerate: cargo test --lib regenerate_schema_snapshot -- --ignored\n\n",
        );
        for statement in statements {
            out.push_str(&statement);
            out.push_str(";\n\n");
        }
        std::fs::write(
            concat!(env!("CARGO_MANIFEST_DIR"), "/migrations/schema.sql"),
            out,
        )
        .unwrap();
    }

    // Impact: hopnet-consensus keeps a standalone installer (its chain
    // lives host-side, unreachable from the embeddable crate), which is
    // a second definition of the crate-owned consensus DDL — this pin
    // is what keeps the two from drifting.
    // Should: build identical crate-owned consensus tables from the
    // crate installer and from chain replay.
    #[test]
    fn consensus_standalone_installer_agrees_with_chain() {
        let standalone = rusqlite::Connection::open_in_memory().unwrap();
        hopnet_consensus::store::install_schema(&standalone).unwrap();

        let replayed = rusqlite::Connection::open_in_memory().unwrap();
        install(&replayed).unwrap();

        let crate_tables: std::collections::HashSet<&str> = [
            "consensus_wal",
            "decided_blocks",
            "decided_certificates",
            "consensus_meta",
            "validators",
            "hopnet_consensus_policy",
        ]
        .into();
        let crate_rows = |conn: &rusqlite::Connection| {
            schema_rows(conn)
                .into_iter()
                .filter(|(_, _, tbl, _)| crate_tables.contains(tbl.as_str()))
                .collect::<Vec<_>>()
        };
        let standalone_rows = crate_rows(&standalone);
        assert!(!standalone_rows.is_empty());
        assert_eq!(standalone_rows, crate_rows(&replayed));
    }

    /// A database with every chain at its baseline — what any pre-stamp
    /// file is by construction (S1/S2 dev files, the cutover shape).
    fn baseline_db() -> rusqlite::Connection {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        for chain in chains() {
            hopnet_common::chain::replay(&conn, chain, chain.baseline()).unwrap();
        }
        conn
    }

    // Should: stamp a fresh install at every chain's head.
    #[test]
    fn install_stamps_the_file_at_head() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        install(&conn).unwrap();
        let stamps = read_stamps(&conn).unwrap();
        for chain in chains() {
            assert_eq!(stamps.get(chain.module), Some(&chain.head()));
        }
        assert_eq!(stamps.len(), chains().len());
    }

    // Impact: the boot dispatch trusts this classification to decide
    // between installing, fast-forwarding, and adopting — and a corrupt
    // database must surface as an error, never as Fresh.
    // Should: distinguish an empty file, a stamped file, and a
    // pre-stamp file with user tables.
    #[test]
    fn assess_distinguishes_fresh_stamped_and_legacy() {
        let fresh = rusqlite::Connection::open_in_memory().unwrap();
        assert_eq!(assess(&fresh).unwrap(), SchemaState::Fresh);

        let stamped = rusqlite::Connection::open_in_memory().unwrap();
        install(&stamped).unwrap();
        assert_eq!(assess(&stamped).unwrap(), SchemaState::Stamped);

        let legacy = baseline_db();
        assert_eq!(assess(&legacy).unwrap(), SchemaState::LegacyUnstamped);
    }

    // Impact: §Cutover's "stamped, not migrated" — the live mesh's
    // sealed pre-chain shape must adopt cleanly, and anything that is
    // NOT exactly the baseline shape must refuse rather than guess.
    // Should: adopt an exact-baseline database and land at head after
    // fast-forward, existing rows intact.
    #[test]
    fn adopt_legacy_accepts_exact_baseline_shape_then_fast_forwards() {
        let mut conn = baseline_db();
        conn.execute_batch("INSERT INTO sequences VALUES ('users', 7)")
            .unwrap();

        adopt_legacy(&conn).unwrap();
        let applied = fast_forward(&mut conn).unwrap();
        // identity's stamp step was applied during adopt; fast-forward
        // owes every other module's steps above its baseline.
        let owed: u32 = chains()
            .iter()
            .filter(|c| c.module != IDENTITY_CHAIN.module)
            .map(|c| c.head() - c.baseline())
            .sum();
        assert_eq!(applied, owed);

        let stamps = read_stamps(&conn).unwrap();
        for chain in chains() {
            assert_eq!(stamps.get(chain.module), Some(&chain.head()));
        }
        let kept: i64 = conn
            .query_row(
                "SELECT next_id FROM sequences WHERE name = 'users'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(kept, 7);
    }

    // Should: refuse to adopt a database whose shape is not exactly
    // the baseline shape, naming both fingerprints.
    #[test]
    fn adopt_legacy_refuses_a_diverged_shape() {
        let conn = baseline_db();
        conn.execute_batch("CREATE TABLE stray (id INTEGER PRIMARY KEY)")
            .unwrap();
        assert!(matches!(
            adopt_legacy(&conn),
            Err(SchemaError::FingerprintMismatch { .. })
        ));
    }

    // Impact: a leftover takeout_entries_{id} made thor refuse every boot
    // for a week after a power loss; import_paths_{id} tables are never
    // dropped at all, so any node that has run an import was one restart
    // from the same lockout.
    // Should: fast-forward to head with per-job work tables (and an index
    // on one) present, leaving them in place.
    #[test]
    fn fast_forward_ignores_runtime_work_tables() {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        install(&conn).unwrap();
        let takeout_id = hopnet_common::CustomUUID::new(None);
        let import_id = hopnet_common::CustomUUID::new(None);
        let entries = hopnet_takeout::db::entries::table_name(&takeout_id);
        let paths = hopnet_takeout::db::import_paths::table_name(&import_id);
        conn.execute_batch(&format!(
            "CREATE TABLE {entries} (projection TEXT, path TEXT);
             CREATE INDEX idx_{entries}_path ON {entries} (path);
             CREATE TABLE {paths} (projection TEXT, path TEXT);"
        ))
        .unwrap();

        fast_forward(&mut conn).unwrap();

        let still_there: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name IN (?1, ?2)",
                [&entries, &paths],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(still_there, 2);
    }

    // Should: refuse to fast-forward a database with a stray table that
    // only resembles a work table.
    #[test]
    fn fast_forward_refuses_a_near_miss_work_table() {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        install(&conn).unwrap();
        conn.execute_batch("CREATE TABLE takeout_entries_notahex (id INTEGER PRIMARY KEY)")
            .unwrap();
        assert!(matches!(
            fast_forward(&mut conn),
            Err(SchemaError::FingerprintMismatch { .. })
        ));
    }

    // Should: refuse stamps naming unknown modules, missing modules,
    // or ordinals that are not real chain positions.
    #[test]
    fn fast_forward_refuses_bad_stamps() {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        install(&conn).unwrap();

        conn.execute_batch("INSERT INTO schema_ordinals VALUES ('ghost', 1)")
            .unwrap();
        assert!(matches!(
            fast_forward(&mut conn),
            Err(SchemaError::InvalidStamp { .. })
        ));
        conn.execute_batch("DELETE FROM schema_ordinals WHERE module = 'ghost'")
            .unwrap();

        conn.execute_batch("DELETE FROM schema_ordinals WHERE module = 'drive'")
            .unwrap();
        assert!(matches!(
            fast_forward(&mut conn),
            Err(SchemaError::InvalidStamp { .. })
        ));

        conn.execute_batch("INSERT INTO schema_ordinals VALUES ('drive', 9)")
            .unwrap();
        assert!(matches!(
            fast_forward(&mut conn),
            Err(SchemaError::InvalidStamp { .. })
        ));
    }

    // Impact: the RFC's +1-contiguity tripwire — Chain::validate only
    // enforces ascending, and a gap means a lost or mis-numbered file.
    // Should: find every chain contiguous from its baseline.
    #[test]
    fn chains_are_contiguous() {
        for chain in chains() {
            for pair in chain.steps.windows(2) {
                assert_eq!(
                    pair[1].ordinal,
                    pair[0].ordinal + 1,
                    "chain {} has a gap between {} and {}",
                    chain.module,
                    pair[0].ordinal,
                    pair[1].ordinal
                );
            }
        }
    }

    // Impact: ordinals live in both the NNNN_slug.sql filenames and
    // the Step consts; drift between them is the "step file without a
    // bump / bump without a step file" tripwire.
    // Should: find every migrations folder matching its chain const
    // exactly, in both directions.
    #[test]
    fn migrations_folders_match_chain_consts() {
        let root = env!("CARGO_MANIFEST_DIR");
        let dir_for = |module: &str| match module {
            "identity" | "telemetry" | "consensus" => format!("{root}/migrations/{module}"),
            "storage" => format!("{root}/hopnet-storage/migrations/storage"),
            "drive" => format!("{root}/hopnet-drive/migrations/drive"),
            "photos" => format!("{root}/hopnet-photos/migrations/photos"),
            "takeout" => format!("{root}/hopnet-takeout/migrations/takeout"),
            other => panic!("module {other} has no folder mapping"),
        };
        for chain in chains() {
            // (ordinal, slug, kind): a Rust step's file is NNNN_slug.rs.
            let mut on_disk: Vec<(u32, String, &str)> = std::fs::read_dir(dir_for(chain.module))
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .filter_map(|n| {
                    let (stem, kind) = n
                        .strip_suffix(".sql")
                        .map(|s| (s, "sql"))
                        .or_else(|| n.strip_suffix(".rs").map(|s| (s, "rs")))?;
                    let (num, slug) = stem.split_once('_').expect("NNNN_slug");
                    Some((
                        num.parse::<u32>().expect("numeric ordinal prefix"),
                        slug.to_string(),
                        kind,
                    ))
                })
                .collect();
            on_disk.sort();
            let declared: Vec<(u32, String, &str)> = chain
                .steps
                .iter()
                .map(|s| {
                    let kind = match s.kind {
                        hopnet_common::StepKind::Sql(_) => "sql",
                        hopnet_common::StepKind::Rust(_) => "rs",
                    };
                    (s.ordinal, s.slug.to_string(), kind)
                })
                .collect();
            assert_eq!(
                on_disk, declared,
                "chain {} folder vs const mismatch",
                chain.module
            );
        }
    }

    /// Canonical full-database dump for step fixtures: schema rows plus
    /// every table's rows (quote()-encoded, rowid order).
    fn canonical_dump(conn: &rusqlite::Connection) -> String {
        let mut out = String::new();
        for (ty, name, tbl, sql) in schema_rows(conn) {
            out.push_str(&format!("{ty}|{name}|{tbl}|{sql}\n"));
        }
        let tables: Vec<String> = conn
            .prepare(
                "SELECT name FROM sqlite_master WHERE type='table' \
                 AND name NOT LIKE 'sqlite_%' ORDER BY name",
            )
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        for table in tables {
            let cols: Vec<String> = conn
                .prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            let expr = cols
                .iter()
                .map(|c| format!("quote(\"{c}\")"))
                .collect::<Vec<_>>()
                .join(" || ',' || ");
            let rows: Vec<String> = conn
                .prepare(&format!("SELECT {expr} FROM \"{table}\" ORDER BY rowid"))
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            for row in rows {
                out.push_str(&format!("{table}: {row}\n"));
            }
        }
        out
    }

    /// The per-step golden harness (RFC-020 §Validation, OQ2 resolved:
    /// hand-written raw-SQL fixtures): replay everything to the
    /// pre-step state, apply the fixture rows against that shape, apply
    /// the step, hash-pin the full canonical dump.
    /// Other modules sit at their released BASELINES, not their heads:
    /// the dump hashes the whole database, and a pinned step hash must
    /// not move when an unrelated module appends a step. A step whose
    /// fixture needs an upstream module above its baseline extends this
    /// helper with an explicit upstream ordinal when that day comes.
    fn run_step_fixture(module: &str, ordinal: u32, fixture_sql: &str) -> String {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        for chain in chains() {
            let to = if chain.module == module {
                ordinal - 1
            } else {
                chain.baseline()
            };
            hopnet_common::chain::replay(&conn, chain, to).unwrap();
        }
        conn.execute_batch(fixture_sql).unwrap();
        let target = chains().into_iter().find(|c| c.module == module).unwrap();
        hopnet_common::chain::advance(&conn, target, ordinal - 1, ordinal).unwrap();
        blake3::hash(canonical_dump(&conn).as_bytes())
            .to_hex()
            .to_string()
    }

    // Impact: contract rule 2's determinism net — every node replays
    // this step independently and must land byte-identical; the pinned
    // hash is the evidence, and a step edit after release moves it.
    // Should: produce the pinned dump hash for identity/0001 over the
    // fixture rows.
    #[test]
    fn step_fixture_identity_0001_schema_ordinals() {
        // Fixture rows written against the PRE-step shape (identity@0):
        // literal keys, no wall clock (contract rule 2 discipline).
        let hash = run_step_fixture(
            "identity",
            1,
            "INSERT INTO sequences VALUES ('users', 3);
             INSERT INTO users (user_id, username, pubkey, x25519_pubkey, encrypted_privkey, key_salt)
             VALUES (1, 'fixture', X'01', X'02', X'03', X'04');",
        );
        assert_eq!(
            hash, STEP_FIXTURE_IDENTITY_0001_HASH,
            "identity/0001 output moved — a released step may never change \
             (contract rules 1-2); if this is an intentional pre-release \
             redefinition, re-pin in the same commit"
        );
    }

    const STEP_FIXTURE_IDENTITY_0001_HASH: &str =
        "bf26241642c4ec3c060d50fd8552d3cf53fedd2d48a7db1dd01610b121cf693a";

    // Impact: every node of a crossing mesh derives its own node_keys and user_keys; they
    // must land byte-identical or the mesh diverges at its first
    // post-boundary height.
    // Should: produce the pinned dump hash for identity/0002 over a user and two
    // registered nodes.
    #[test]
    fn step_fixture_identity_0002_keys() {
        let hash = run_step_fixture(
            "identity",
            2,
            &format!(
                "INSERT INTO users (user_id, username, pubkey, x25519_pubkey, encrypted_privkey, key_salt)
                 VALUES (1, 'a', X'20{}', X'{}', X'03', X'04');
                 INSERT INTO nodes (node_id, name, owner, pubkey)
                 VALUES (0, 'n0', 1, X'20{}'), (1, 'n1', 1, X'20{}');",
                "cc".repeat(32),
                "dd".repeat(32),
                "aa".repeat(32),
                "bb".repeat(32)
            ),
        );
        assert_eq!(
            hash, STEP_FIXTURE_IDENTITY_0002_HASH,
            "identity/0002 output moved — a released step may never change \
             (contract rules 1-2); if this is an intentional pre-release \
             redefinition, re-pin in the same commit"
        );
    }

    const STEP_FIXTURE_IDENTITY_0002_HASH: &str =
        "94e67f3d2f915fc5d238ac5f2c2efbb4dfc16033c635b0f761394283c10a64f5";

    // Impact: as for nodes: a user created before the crossing and one
    // created after it must have the same rows on every replica.
    // Should: derive from a stored user exactly the rows creating them now
    // writes.
    // Should not: cross a user with a malformed key.
    #[test]
    fn identity_0002_matches_a_fresh_user() {
        let user = |id: i32| {
            let custody = hopnet_crypto::UserCustody::from_keychain(&[7; 32]);
            let (sig, kem) = crate::auth::user_public_keys(&custody).unwrap();
            crate::types::User::new(id, "u".into(), sig, kem, vec![1], vec![2])
        };
        type KeyRow = (i32, i32, String, Vec<u8>, Vec<u8>, Option<i64>);
        let rows = |conn: &rusqlite::Connection| -> Vec<KeyRow> {
            conn.prepare("SELECT * FROM user_keys ORDER BY purpose")
                .unwrap()
                .query_map([], |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                })
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        };
        let at = |ordinal: u32| {
            let conn = rusqlite::Connection::open_in_memory().unwrap();
            hopnet_common::chain::replay(&conn, &IDENTITY_CHAIN, ordinal).unwrap();
            conn
        };
        let cross = |pubkey: &dyn rusqlite::ToSql, kem: &dyn rusqlite::ToSql| {
            let conn = at(1);
            conn.execute(
                "INSERT INTO users (user_id, username, pubkey, x25519_pubkey, encrypted_privkey, key_salt)
                 VALUES (4, 'u', ?, ?, X'01', X'02')",
                [pubkey, kem],
            )
            .unwrap();
            hopnet_common::chain::advance(&conn, &IDENTITY_CHAIN, 1, 2).map(|_| rows(&conn))
        };

        let mut fresh = at(2);
        let tx = fresh.transaction().unwrap();
        tx.execute("INSERT INTO sequences VALUES ('users', 4)", [])
            .unwrap();
        crate::db::users::insert_user_tx(&tx, user(0)).unwrap();
        tx.commit().unwrap();
        assert_eq!(rows(&fresh).len(), 2);

        let stored = user(4);
        assert_eq!(
            cross(&stored.pubkey, &stored.x25519_pubkey).unwrap(),
            rows(&fresh)
        );
        assert!(cross(&[1u8, 2], &stored.x25519_pubkey).is_err());
        assert!(cross(&stored.pubkey, &[1u8, 2]).is_err());
    }

    // Impact: a node's keys must be the same rows whether it registered
    // before the crossing or after it, or replicas that differ only in when
    // they joined would diverge.
    // Should: derive from a registered node exactly the rows registering it
    // now writes.
    // Should not: cross a node whose key is not a 32-byte Ed25519 key.
    #[test]
    fn identity_0002_matches_a_fresh_registration() {
        let key =
            crate::types::PubKey(ed25519_dalek::SigningKey::from_bytes(&[7; 32]).verifying_key());
        type KeyRow = (i32, i32, String, Vec<u8>, Vec<u8>);
        let rows = |conn: &rusqlite::Connection| -> Vec<KeyRow> {
            conn.prepare("SELECT * FROM node_keys ORDER BY purpose")
                .unwrap()
                .query_map([], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        };
        let at = |ordinal: u32| {
            let conn = rusqlite::Connection::open_in_memory().unwrap();
            hopnet_common::chain::replay(&conn, &IDENTITY_CHAIN, ordinal).unwrap();
            crate::consensus::tests::insert_test_user(&conn, 1);
            conn
        };

        let fresh = at(2);
        crate::db::nodes::insert_node_row(&fresh, 4, "n", 1, &key).unwrap();
        assert_eq!(rows(&fresh).len(), 2);

        let crossed = at(1);
        crossed
            .execute(
                "INSERT INTO nodes (node_id, name, owner, pubkey) VALUES (4, 'n', 1, ?)",
                [key],
            )
            .unwrap();
        hopnet_common::chain::advance(&crossed, &IDENTITY_CHAIN, 1, 2).unwrap();
        assert_eq!(rows(&crossed), rows(&fresh));

        let corrupt = at(1);
        corrupt
            .execute_batch(
                "INSERT INTO nodes (node_id, name, owner, pubkey) VALUES (4, 'n', 1, X'0A');",
            )
            .unwrap();
        assert!(hopnet_common::chain::advance(&corrupt, &IDENTITY_CHAIN, 1, 2).is_err());
    }

    // Impact: the RFC-STORAGE-003 cutover rides this step — its backfill
    // enrolls every existing blob into the lifecycle, so the output over
    // the two blob shapes (placed, never placed) is pinned.
    // Should: backfill desired_placement_height = placement_height for a
    // placed blob and the sentinel 0 for a never-placed one, creating the
    // empty transition record beside them.
    #[test]
    fn step_fixture_storage_0002_block_lifecycle() {
        let hash = run_step_fixture(
            "storage",
            2,
            "INSERT INTO data_blocks (id, modified_at, file_hash, fragment_count, added_bytes, placement_height, file_size)
             VALUES ('01890a5d-ac96-774b-b9aa-9f8b24f0c9a1', NULL, X'01', 3, 0, 7, 10);
             INSERT INTO data_blocks (id, modified_at, file_hash, fragment_count, added_bytes, placement_height, file_size)
             VALUES ('01890a5d-ac96-774b-b9aa-9f8b24f0c9a2', NULL, X'02', 3, 0, NULL, 20);",
        );
        assert_eq!(
            hash, STEP_FIXTURE_STORAGE_0002_HASH,
            "storage/0002 output moved — a released step may never change \
             (contract rules 1-2); if this is an intentional pre-release \
             redefinition, re-pin in the same commit"
        );
    }

    const STEP_FIXTURE_STORAGE_0002_HASH: &str =
        "46f6def7429d041e4597f5193dca03a78f33e9c7f4501fa87b425f32b5a15940";

    // Should: add the disk-truth columns with NULL verification and a
    // clear suspect flag on an existing inventory row.
    // Impact: the RFC-STORAGE-003 S5 crossing — belief carried over the
    // boundary starts unverified everywhere, and the first sweep stamps it.
    #[test]
    fn step_fixture_storage_0003_disk_truth() {
        let hash = run_step_fixture(
            "storage",
            3,
            "INSERT INTO users (user_id, username, pubkey, x25519_pubkey, encrypted_privkey, key_salt)
             VALUES (1, 'fixture', X'01', X'02', X'03', X'04');
             INSERT INTO nodes (node_id, name, owner, pubkey) VALUES (1, 'n1', 1, X'0A');
             INSERT INTO fragment_inventory (fragment_hash, node_id, self_verified_height)
             VALUES (X'F1', 1, 42);",
        );
        assert_eq!(
            hash, STEP_FIXTURE_STORAGE_0003_HASH,
            "storage/0003 output moved — a released step may never change \
             (contract rules 1-2); if this is an intentional pre-release \
             redefinition, re-pin in the same commit"
        );
    }

    const STEP_FIXTURE_STORAGE_0003_HASH: &str =
        "bd97c09ecda981e83097518932b770706a4ac18c3a9396de27ccb4c447f6245e";

    // Should: add the partial held-fragment index over an existing table
    // without touching its rows.
    // Impact: the sweep's whole-node differential and the tick's repair
    // scan get an index; the step is pure DDL and must replay identically.
    #[test]
    fn step_fixture_storage_0004_scan_indexes() {
        let hash = run_step_fixture(
            "storage",
            4,
            "INSERT INTO data_blocks (id, file_hash, fragment_count, added_bytes, file_size)
             VALUES ('01890a5d-ac96-774b-b9aa-9f8b24f0c9a1', X'00', 1, 0, 1);
             INSERT INTO fragment_hashes (data_block_id, chunk_number, local_index,
                 fragment_id, fragment_hash, chunk_type, stored_locally)
             VALUES ('01890a5d-ac96-774b-b9aa-9f8b24f0c9a1', 0, 0, 'f', X'F1', 0, 1);",
        );
        assert_eq!(
            hash, STEP_FIXTURE_STORAGE_0004_HASH,
            "storage/0004 output moved — a released step may never change \
             (contract rules 1-2); if this is an intentional pre-release \
             redefinition, re-pin in the same commit"
        );
    }

    const STEP_FIXTURE_STORAGE_0004_HASH: &str =
        "5e27cb2c3b7cf731a98b443cb3ecc9b4fb24753fff9d494e6934201e7cc46343";

    // Should: add the empty node-local sweep cursor table without touching
    // any replicated row.
    // Impact: the rolling sweep's cursor; the step is pure DDL and must
    // replay identically.
    #[test]
    fn step_fixture_storage_0005_sweep_cursor() {
        let hash = run_step_fixture(
            "storage",
            5,
            "INSERT INTO data_blocks (id, file_hash, fragment_count, added_bytes, file_size)
             VALUES ('01890a5d-ac96-774b-b9aa-9f8b24f0c9a1', X'00', 1, 0, 1);",
        );
        assert_eq!(
            hash, STEP_FIXTURE_STORAGE_0005_HASH,
            "storage/0005 output moved — a released step may never change \
             (contract rules 1-2); if this is an intentional pre-release \
             redefinition, re-pin in the same commit"
        );
    }

    const STEP_FIXTURE_STORAGE_0005_HASH: &str =
        "aed7136eb9338e287a765b1079a1de7d6738604335a1f7e15b04aadf48065480";

    // Should: add the empty node-local upload ledger and its blob index
    // without touching any replicated row.
    // Impact: the sweep's record of this node's own uploads; the step is
    // pure DDL and must replay identically.
    #[test]
    fn step_fixture_storage_0006_local_uploads() {
        let hash = run_step_fixture(
            "storage",
            6,
            "INSERT INTO data_blocks (id, file_hash, fragment_count, added_bytes, file_size)
             VALUES ('01890a5d-ac96-774b-b9aa-9f8b24f0c9a1', X'00', 1, 0, 1);",
        );
        assert_eq!(
            hash, STEP_FIXTURE_STORAGE_0006_HASH,
            "storage/0006 output moved — a released step may never change \
             (contract rules 1-2); if this is an intentional pre-release \
             redefinition, re-pin in the same commit"
        );
    }

    const STEP_FIXTURE_STORAGE_0006_HASH: &str =
        "7c904d25b2c5506c897af60d637afeaa700645d7eb03e1102c393540bc9ce0db";

    // Should: add the empty node-local sweep rotation history without
    // touching any replicated row.
    // Impact: what the attestation refresh budgets and dates against; the
    // step is pure DDL and must replay identically.
    #[test]
    fn step_fixture_storage_0007_sweep_rotations() {
        let hash = run_step_fixture(
            "storage",
            7,
            "INSERT INTO data_blocks (id, file_hash, fragment_count, added_bytes, file_size)
             VALUES ('01890a5d-ac96-774b-b9aa-9f8b24f0c9a1', X'00', 1, 0, 1);",
        );
        assert_eq!(
            hash, STEP_FIXTURE_STORAGE_0007_HASH,
            "storage/0007 output moved — a released step may never change \
             (contract rules 1-2); if this is an intentional pre-release \
             redefinition, re-pin in the same commit"
        );
    }

    const STEP_FIXTURE_STORAGE_0007_HASH: &str =
        "7544b3d1909c91ef2affda374051f0cc299a5ee55d2c05cc3e514d8e104a6e31";

    // Impact: every node of a crossing mesh converts its own copy of the
    // wrap tables; they must land byte-identical or the mesh diverges at
    // its first post-boundary height.
    // Should: produce the pinned dump hash for storage/0008 over raw
    // X25519 blob and mesh-key wraps.
    #[test]
    fn step_fixture_storage_0008_grants() {
        let (key, eph, wrapped) = ("bb".repeat(32), "e1".repeat(32), "77".repeat(48));
        let hash = run_step_fixture(
            "storage",
            8,
            &format!(
                "INSERT INTO data_blocks (id, file_hash, fragment_count, added_bytes, file_size)
                 VALUES ('01890a5d-ac96-774b-b9aa-9f8b24f0c9a1', X'00', 1, 0, 1);
                 INSERT INTO blob_access VALUES
                     ('01890a5d-ac96-774b-b9aa-9f8b24f0c9a1', X'{key}', X'{eph}', X'{wrapped}');
                 INSERT INTO mesh_key VALUES (1, X'{}', 1);
                 INSERT INTO mesh_key_access VALUES (X'{key}', X'{eph}', X'{wrapped}');",
                "ab".repeat(32)
            ),
        );
        assert_eq!(
            hash, STEP_FIXTURE_STORAGE_0008_HASH,
            "storage/0008 output moved — a released step may never change \
             (contract rules 1-2); if this is an intentional pre-release \
             redefinition, re-pin in the same commit"
        );
    }

    const STEP_FIXTURE_STORAGE_0008_HASH: &str =
        "ce779ce3f86a83ef7974cca8305007fbf2ee28540ef17eee184ce284b4c9cf0c";

    // Impact: every node of a crossing mesh re-encodes its own copy of the
    // pending shares; they must land byte-identical or the mesh diverges
    // at its first post-boundary height.
    // Should: produce the pinned dump hash for drive/0002 over a pending
    // share whose file access is a raw X25519 wrap.
    #[test]
    fn step_fixture_drive_0002_grants() {
        // The bincode file access as 2026.10.15 wrote it: blob id, then
        // recipient, ephemeral and the 48-byte wrapped key.
        let file_access = format!(
            "10000000000000700080000000000000b1{}{}30{}",
            "11".repeat(32),
            "22".repeat(32),
            "33".repeat(48)
        );
        let hash = run_step_fixture(
            "drive",
            2,
            &format!(
                "INSERT INTO users (user_id, username, pubkey, x25519_pubkey, encrypted_privkey, key_salt)
                 VALUES (1, 'a', X'01', X'02', X'03', X'04'), (2, 'b', X'05', X'06', X'07', X'08');
                 INSERT INTO data_blocks (id, modified_at, file_hash, fragment_count, added_bytes, placement_height, file_size)
                 VALUES ('00000000-0000-7000-8000-0000000000b1', NULL, X'00', 1, 0, NULL, 1);
                 INSERT INTO incoming_shares VALUES
                     ('00000000-0000-7000-8000-0000000000c1',
                      '00000000-0000-7000-8000-0000000000b1', 1, 2,
                      X'{file_access}', X'{}', X'AE');",
                "44".repeat(32)
            ),
        );
        assert_eq!(
            hash, STEP_FIXTURE_DRIVE_0002_HASH,
            "drive/0002 output moved — a released step may never change \
             (contract rules 1-2); if this is an intentional pre-release \
             redefinition, re-pin in the same commit"
        );
    }

    const STEP_FIXTURE_DRIVE_0002_HASH: &str =
        "ed2ce05874479f4b86df8627be9219cd005f08e49060868ac919486d96570104";

    // Impact: every node of a crossing mesh converts its own copy of the
    // photo wraps; they must land byte-identical or the mesh diverges at
    // its first post-boundary height.
    // Should: produce the pinned dump hash for photos/0002 over a raw
    // metadata wrap, library-key wrap and invite.
    #[test]
    fn step_fixture_photos_0002_grants() {
        let (key1, key2) = ("11".repeat(32), "12".repeat(32));
        let wrap = format!("X'{}', X'{}'", "22".repeat(32), "33".repeat(48));
        let hash = run_step_fixture(
            "photos",
            2,
            &format!(
                "INSERT INTO users (user_id, username, pubkey, x25519_pubkey, encrypted_privkey, key_salt)
                 VALUES (1, 'a', X'01', X'{key1}', X'03', X'04'), (2, 'b', X'05', X'{key2}', X'07', X'08');
                 INSERT INTO shared_libraries VALUES ('lib1', X'11', X'12');
                 INSERT INTO photos (id, library_id, uploaded_by, encrypted_metadata, metadata_nonce)
                 VALUES ('ph1', 'lib1', 1, X'17', X'18');
                 INSERT INTO shared_library_keys VALUES ('lib1', 1, {wrap});
                 INSERT INTO shared_library_invites VALUES ('lib1', 2, 1, 'op1', {wrap});
                 INSERT INTO photo_metadata_access VALUES ('ph1', 1, {wrap}), ('ph1', 2, {wrap});"
            ),
        );
        assert_eq!(
            hash, STEP_FIXTURE_PHOTOS_0002_HASH,
            "photos/0002 output moved — a released step may never change \
             (contract rules 1-2); if this is an intentional pre-release \
             redefinition, re-pin in the same commit"
        );
    }

    const STEP_FIXTURE_PHOTOS_0002_HASH: &str =
        "daf3e4880443bef7044ee0a691105296c53bdd81beeb3d2feddca951235ea633";

    // Should: land the documented backfill values, not just a stable hash.
    #[test]
    fn storage_0002_backfill_values() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        for chain in chains() {
            let to = if chain.module == "storage" {
                1
            } else {
                chain.baseline()
            };
            hopnet_common::chain::replay(&conn, chain, to).unwrap();
        }
        conn.execute_batch(
            "INSERT INTO data_blocks (id, modified_at, file_hash, fragment_count, added_bytes, placement_height, file_size)
             VALUES ('placed', NULL, X'01', 3, 0, 7, 10);
             INSERT INTO data_blocks (id, modified_at, file_hash, fragment_count, added_bytes, placement_height, file_size)
             VALUES ('stranded', NULL, X'02', 3, 0, NULL, 20);",
        )
        .unwrap();
        let storage = chains()
            .into_iter()
            .find(|c| c.module == "storage")
            .unwrap();
        hopnet_common::chain::advance(&conn, storage, 1, 2).unwrap();
        let desired = |id: &str| -> i64 {
            conn.query_row(
                "SELECT desired_placement_height FROM data_blocks WHERE id = ?",
                [id],
                |r| r.get(0),
            )
            .unwrap()
        };
        assert_eq!(desired("placed"), 7);
        assert_eq!(desired("stranded"), 0);
        let transitions: i64 = conn
            .query_row("SELECT COUNT(*) FROM storage_view_transitions", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(transitions, 0);
    }

    /// A pre-split (cutover-era) artifact over the fixture rows: the
    /// old-shape database is the all-baselines shape, serialized with
    /// the frozen pre-split specs in the old section order.
    fn pre_split_artifact() -> Vec<u8> {
        let mut conn = baseline_db();
        crate::db::snapshot::tests::seed(&conn);
        let tx = conn.transaction().unwrap();
        let specs: Vec<&'static hopnet_common::SectionSpec> = vec![
            &crate::db::snapshot::PRE_SPLIT_HOST_SECTION,
            &crate::db::snapshot::PRE_SPLIT_CONSENSUS_SECTION,
            // storage@1: the cutover-era shape predates the lifecycle
            // table (its frozen spec is the import mapping for it).
            &hopnet_storage::store::PRE_LIFECYCLE_SNAPSHOT_SECTION,
            &hopnet_drive::db::PRE_GRANT_SNAPSHOT_SECTION,
            &hopnet_photos::db::PRE_GRANT_SNAPSHOT_SECTION,
            &hopnet_takeout::db::SNAPSHOT_SECTION,
        ];
        let (artifact, _manifest) =
            hopnet_common::snapshot::serialize_snapshot(&tx, &specs).unwrap();
        artifact
    }

    // Impact: the S7 cutover's joiners depend on this exact machinery
    // — a pre-split artifact must resolve through the host@3 mapping,
    // build and verify at its own shape, and transplant into a
    // head-shaped database without violating a single constraint.
    // Should: consume a pre-split artifact end to end via the scratch
    // build and transplant, landing artifact rows (including
    // committed_tx_nonces under its new consensus ownership) in a
    // head-shaped, head-stamped database.
    // Should not: disturb node-local rows in the target.
    #[test]
    fn pre_split_artifact_splices_into_a_head_database() {
        let artifact = pre_split_artifact();
        let headers = hopnet_common::snapshot::read_section_headers(&artifact).unwrap();
        let plan = crate::db::snapshot::resolve_import_plan(&headers).unwrap();
        assert!(plan.pre_split);
        assert_eq!(plan.targets.get("identity"), Some(&0));
        assert_eq!(plan.targets.get("consensus"), Some(&2));
        // storage@1 maps to its frozen spec and materializes at 1, so
        // the fast-forward below crosses step 0002 with artifact rows
        // in place (the real RFC-STORAGE-003 cutover shape).
        assert_eq!(plan.targets.get("storage"), Some(&1));

        // Scratch: build + verify at the artifact's shape, then head.
        let scratch_dir = tempfile::tempdir().unwrap();
        let scratch_path = scratch_dir.path().join("scratch.db");
        {
            let sconn = rusqlite::Connection::open(&scratch_path).unwrap();
            build_artifact_db(&sconn, &plan, &artifact, blake3::hash(&artifact).as_bytes())
                .unwrap();
        }

        // Target: head-installed, with a node-local row referencing an
        // exported row (the FK case the transplant contract exists for).
        let mut main = rusqlite::Connection::open_in_memory().unwrap();
        main.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
        install(&main).unwrap();
        main.execute_batch(
            "INSERT INTO users (user_id, username, pubkey, x25519_pubkey, encrypted_privkey, key_salt)
             VALUES (1, 'local', X'01', X'02', X'03', X'04');
             INSERT INTO this_node (internal_id, node_id, privkey) VALUES (1, 1, X'07');
             INSERT INTO modification_log (inode_id, owner_id, modified_at_height)
             VALUES ('i-local', 1, 5);",
        )
        .unwrap();

        main.execute(
            "ATTACH DATABASE ?1 AS scratch",
            [scratch_path.to_string_lossy()],
        )
        .unwrap();
        main.execute_batch("PRAGMA foreign_keys = OFF;").unwrap();
        {
            let tx = main.transaction().unwrap();
            transplant_from_scratch(&tx, &plan).unwrap();
            assert_fk_clean(&tx).unwrap();
            tx.commit().unwrap();
        }
        main.execute_batch("PRAGMA foreign_keys = ON; DETACH DATABASE scratch;")
            .unwrap();

        // Artifact rows landed; new consensus ownership included.
        let alice: String = main
            .query_row("SELECT username FROM users WHERE user_id = 1", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(alice, "alice");
        let nonces: i64 = main
            .query_row("SELECT COUNT(*) FROM committed_tx_nonces", [], |r| r.get(0))
            .unwrap();
        assert_eq!(nonces, 1);
        // Node-local survived untouched; stamps still at head.
        let mods: i64 = main
            .query_row("SELECT COUNT(*) FROM modification_log", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mods, 1);
        let stamps = read_stamps(&main).unwrap();
        for chain in chains() {
            assert_eq!(stamps.get(chain.module), Some(&chain.head()));
        }
    }

    /// Transplant `built` (an artifact's database, already at head) into a
    /// freshly installed one, and check the target then holds exactly the
    /// replicated state the scratch held, tables the steps created included.
    fn assert_transplants_whole(
        built: &rusqlite::Connection,
        plan: &crate::db::snapshot::ImportPlan,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scratch.db");
        built
            .execute("VACUUM INTO ?1", [path.to_string_lossy()])
            .unwrap();
        let mut main = rusqlite::Connection::open_in_memory().unwrap();
        install(&main).unwrap();
        main.execute("ATTACH DATABASE ?1 AS scratch", [path.to_string_lossy()])
            .unwrap();
        main.execute_batch("PRAGMA foreign_keys = OFF;").unwrap();
        let tx = main.transaction().unwrap();
        transplant_from_scratch(&tx, plan).unwrap();
        assert_fk_clean(&tx).unwrap();
        tx.commit().unwrap();

        let sections = crate::db::snapshot::sections();
        let head_state = |conn: &rusqlite::Connection| {
            let tx = conn.unchecked_transaction().unwrap();
            hopnet_common::snapshot::serialize_snapshot(&tx, &sections)
                .unwrap()
                .0
        };
        assert!(
            head_state(&main) == head_state(built),
            "the transplant left replicated rows behind"
        );
    }

    /// Seal a seeded database whose `spec.name` module sits at `spec`'s
    /// ordinal (every other module at head), the shape a seal at that
    /// ordinal serialized from; resolve the artifact, check it maps back to
    /// that ordinal, and build it against its own hash. Returns the built
    /// database, fast-forwarded to head.
    fn build_module_artifact(spec: &'static hopnet_common::SectionSpec) -> rusqlite::Connection {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        for chain in chains() {
            let to = if chain.module == spec.name {
                spec.format_version
            } else {
                chain.head()
            };
            hopnet_common::chain::replay(&conn, chain, to).unwrap();
        }
        crate::db::snapshot::tests::seed(&conn);
        let specs: Vec<&'static hopnet_common::SectionSpec> = crate::db::snapshot::sections()
            .into_iter()
            .map(|s| if s.name == spec.name { spec } else { s })
            .collect();
        let tx = conn.transaction().unwrap();
        let (artifact, _manifest) =
            hopnet_common::snapshot::serialize_snapshot(&tx, &specs).unwrap();
        drop(tx);

        let headers = hopnet_common::snapshot::read_section_headers(&artifact).unwrap();
        let plan = crate::db::snapshot::resolve_import_plan(&headers).unwrap();
        assert_eq!(plan.targets.get(spec.name), Some(&spec.format_version));

        let scratch = rusqlite::Connection::open_in_memory().unwrap();
        build_artifact_db(
            &scratch,
            &plan,
            &artifact,
            blake3::hash(&artifact).as_bytes(),
        )
        .unwrap();
        assert_transplants_whole(&scratch, &plan);
        scratch
    }

    // Impact: the epoch-10 seal was written by 2026.10.4 binaries at
    // storage@3; 2026.10.5 rebuilt it with the v4 spec, the hashed
    // format_version differed, and the macbook's join failed its roundtrip
    // on every boot. Every format bump needs its frozen predecessor.
    // Should: resolve a storage@3 artifact to the frozen v3 spec at
    // ordinal 3, and build and verify it against its own hash.
    #[test]
    fn storage_v3_artifact_builds_against_its_own_hash() {
        build_module_artifact(&hopnet_storage::store::PRE_SCAN_INDEX_SNAPSHOT_SECTION);
    }

    // Impact: 2026.10.7 through 2026.10.10 sealed storage@5; the ledger
    // step moves the hashed format_version to 6, so their seals (and the
    // previous-release join fixture) need the frozen v5 spec.
    // Should: resolve a storage@5 artifact to the frozen v5 spec at
    // ordinal 5, build and verify it against its own hash, and
    // fast-forward through step 0006.
    #[test]
    fn storage_v5_artifact_builds_against_its_own_hash() {
        build_module_artifact(&hopnet_storage::store::PRE_UPLOAD_LEDGER_SNAPSHOT_SECTION)
            .prepare("SELECT 1 FROM hopnet_storage_local_uploads LIMIT 0")
            .expect("the build fast-forwards through step 0006");
    }

    // Impact: 2026.10.11 through 2026.10.13 sealed storage@6; the rotation
    // history step moves the hashed format_version to 7, so their seals
    // need the frozen v6 spec.
    // Should: resolve a storage@6 artifact to the frozen v6 spec at
    // ordinal 6, build and verify it against its own hash, and
    // fast-forward through step 0007.
    #[test]
    fn storage_v6_artifact_builds_against_its_own_hash() {
        build_module_artifact(&hopnet_storage::store::PRE_ROTATION_HISTORY_SNAPSHOT_SECTION)
            .prepare("SELECT 1 FROM hopnet_storage_sweep_rotations LIMIT 0")
            .expect("the build fast-forwards through step 0007");
    }

    // Impact: 2026.10.14 to 2026.12.2 sealed storage@7 with raw X25519
    // wraps; every mesh crossing the RFC-028 boundary imports through this
    // path, and its wraps must arrive as grants its users can still find.
    // Should: resolve a storage@7 artifact to the frozen v7 spec at
    // ordinal 7, build and verify it against its own hash, and leave every
    // wrap as a grant keyed by its recipient's key id after step 0008.
    #[test]
    fn storage_v7_artifact_builds_against_its_own_hash() {
        let built = build_module_artifact(&hopnet_storage::store::PRE_GRANT_SNAPSHOT_SECTION);
        let user = hopnet_crypto::PublicKeyBundle::x25519_v1([0xBB; 32]).key_id();
        // The seed's blob id is not a UUID, so read the row directly.
        let (blob_id, grant): (String, hopnet_crypto::Grant) = built
            .query_row(
                "SELECT blob_id, grant FROM blob_access WHERE recipient_key_id = ?1",
                rusqlite::params![user],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(blob_id, "blob1");
        assert_eq!(grant.recipient(), user);
        let mesh =
            hopnet_storage::groups::newest_key(&built, &hopnet_storage::groups::GroupRef::mesh())
                .unwrap()
                .expect("the mesh key, now a group key");
        assert_eq!(
            mesh.public_key,
            hopnet_crypto::PublicKeyBundle::x25519_v1([0xAB; 32])
        );
        let mesh_grant =
            hopnet_storage::groups::grant_to(&built, &mesh.public_key.key_id(), &[user]).unwrap();
        assert!(mesh_grant.is_some(), "user 1's mesh grant, found by key id");
    }

    // Impact: every release from 2026.8.6 to 2026.12.2 sealed identity@1,
    // without node keys; a node that joins through such an artifact must
    // still know every peer's endpoint, or it refuses the whole mesh.
    // Should: resolve an identity@1 artifact to the frozen v1 spec at
    // ordinal 1, build and verify it against its own hash, and give every
    // node its keys after step 0002.
    #[test]
    fn identity_v1_artifact_builds_against_its_own_hash() {
        let built = build_module_artifact(&crate::db::snapshot::PRE_NODE_KEYS_IDENTITY_SECTION);
        let (nodes, keys): (i64, i64) = built
            .query_row(
                "SELECT (SELECT COUNT(*) FROM nodes), (SELECT COUNT(*) FROM node_keys)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert!(nodes > 0);
        assert_eq!(keys, 2 * nodes);
    }

    // Impact: 2026.12.3 and 2026.12.4 sealed identity@2; a joiner or straggler
    // holding one must still build it, and every user and node commits after.
    // Should: resolve an identity@2 artifact to the frozen v2 spec at
    // ordinal 2, build and verify it against its own hash, keep every key, and
    // leave key_commitments there and empty after step 0003.
    #[test]
    fn identity_v2_artifact_builds_against_its_own_hash() {
        let built = build_module_artifact(&crate::db::snapshot::PRE_COMMITMENTS_IDENTITY_SECTION);
        let counts: (i64, i64, i64) = built
            .query_row(
                "SELECT (SELECT COUNT(*) FROM node_keys), (SELECT COUNT(*) FROM user_keys),
                        (SELECT COUNT(*) FROM key_commitments)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(counts, (4, 2, 0));
    }

    // Impact: 2026.10.14 to 2026.12.2 sealed drive@1, whose pending
    // shares hold raw X25519 wraps; a recipient who accepts after the
    // crossing must still find a grant addressed to them.
    // Should: resolve a drive@1 artifact to the frozen v1 spec at ordinal
    // 1, build and verify it against its own hash, and leave the pending
    // share's file access as a grant to its recipient after step 0002.
    // Should: keep the share's v0 display name as it was.
    #[test]
    fn drive_v1_artifact_builds_against_its_own_hash() {
        let built = build_module_artifact(&hopnet_drive::db::PRE_GRANT_SNAPSHOT_SECTION);
        let user = hopnet_crypto::PublicKeyBundle::x25519_v1([0xBB; 32]).key_id();
        // The seed's ids are not UUIDs, so read the row directly.
        let (file_access, ephemeral, grant): (Vec<u8>, Vec<u8>, Option<Vec<u8>>) = built
            .query_row(
                "SELECT file_access, display_ephemeral_pubkey, display_name_grant
                 FROM incoming_shares WHERE id = 's1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        let (access, _) = bincode::serde::decode_from_slice::<hopnet_storage::BlobAccess, _>(
            &file_access,
            bincode::config::standard(),
        )
        .unwrap();
        assert_eq!(access.recipient(), user);
        assert_eq!(ephemeral, vec![0xAD]);
        assert_eq!(grant, None);
    }

    // Impact: 2026.10.14 to 2026.12.2 sealed photos@1 with raw X25519
    // wraps; members must still open their photos and libraries after the
    // crossing.
    // Should: resolve a photos@1 artifact to the frozen v1 spec at ordinal
    // 1, build and verify it against its own hash, and leave every photo,
    // library and invite wrap as a grant to its user after step 0002.
    #[test]
    fn photos_v1_artifact_builds_against_its_own_hash() {
        let built = build_module_artifact(&hopnet_photos::db::PRE_GRANT_SNAPSHOT_SECTION);
        let user = hopnet_crypto::PublicKeyBundle::x25519_v1([0xBB; 32]).key_id();
        for table in [
            "photo_metadata_access",
            "shared_library_keys",
            "shared_library_invites",
        ] {
            let grant: hopnet_crypto::Grant = built
                .query_row(&format!("SELECT grant FROM {table}"), [], |r| r.get(0))
                .unwrap();
            assert_eq!(grant.recipient(), user, "{table}");
        }
    }

    // Should: refuse artifact headers this binary cannot place — an
    // unmappable pre-split version, an unknown section, an ordinal
    // outside the module's chain.
    #[test]
    fn resolve_import_plan_refuses_unknowns() {
        assert!(
            crate::db::snapshot::resolve_import_plan(&[("host".into(), 2)])
                .unwrap_err()
                .contains("host@2")
        );
        assert!(
            crate::db::snapshot::resolve_import_plan(&[("mystery".into(), 1)])
                .unwrap_err()
                .contains("unknown")
        );
        assert!(
            crate::db::snapshot::resolve_import_plan(&[("identity".into(), 7)])
                .unwrap_err()
                .contains("outside")
        );
    }

    // Impact: the artifact half of the previous-release straggler test
    // in regenesis/boot.rs, isolated: a seal the previous release wrote
    // must build and verify at its own shape in this build.
    // Should: resolve the previous release's artifact and build it
    // against its own hash, then transplant all of it.
    #[test]
    fn previous_release_artifact_builds_against_its_own_hash() {
        let artifact = std::fs::read(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/regenesis/fixtures/previous-release-join/snapshot.bin"
        ))
        .unwrap();
        let headers = hopnet_common::snapshot::read_section_headers(&artifact).unwrap();
        let plan = crate::db::snapshot::resolve_import_plan(&headers).unwrap();
        let scratch = rusqlite::Connection::open_in_memory().unwrap();
        build_artifact_db(
            &scratch,
            &plan,
            &artifact,
            blake3::hash(&artifact).as_bytes(),
        )
        .unwrap();
        assert_transplants_whole(&scratch, &plan);
    }

    /// The oldest ordinal a released binary has sealed for each module:
    /// every ordinal from here to head must stay importable. Identity's
    /// 0 never reached an artifact (steps 0 and 1 both first shipped in
    /// 2026.8.6); consensus's pre-chain label 1 has its own pre-split arm.
    const OLDEST_SEALED: &[(&str, u32)] = &[
        ("identity", 1),
        ("telemetry", 0),
        ("consensus", 2),
        ("storage", 1),
        ("drive", 1),
        ("photos", 1),
        ("takeout", 1),
    ];

    // Impact: the format_version is hashed into the artifact, so a
    // section bump without a frozen predecessor strands every straggler
    // and joiner holding the previous release's seal (consensus-bugs 19:
    // the macbook could not join epoch 10).
    // Should: resolve every chain ordinal from the oldest sealed one to
    // head with a spec of exactly that format_version.
    // Should: list every chain in OLDEST_SEALED, so a new module cannot
    // skip the check.
    #[test]
    fn every_sealed_ordinal_imports_through_a_spec_of_its_own_version() {
        for chain in chains() {
            let floor = OLDEST_SEALED
                .iter()
                .find(|(m, _)| *m == chain.module)
                .map(|(_, o)| *o)
                .unwrap_or_else(|| panic!("{} missing from OLDEST_SEALED", chain.module));
            for ordinal in floor..=chain.head() {
                if !chain.contains(ordinal) {
                    continue;
                }
                let plan = crate::db::snapshot::resolve_import_plan(&[(
                    chain.module.to_string(),
                    ordinal,
                )])
                .unwrap_or_else(|e| panic!("{}@{ordinal}: {e}", chain.module));
                assert_eq!(plan.specs.len(), 1);
                assert_eq!(
                    plan.specs[0].format_version, ordinal,
                    "{}@{ordinal} resolved to a spec of another version",
                    chain.module
                );
                assert_eq!(plan.targets.get(chain.module), Some(&ordinal));
            }
        }
    }

    // Should: refuse, by name, a chain ordinal that has no frozen import
    // spec instead of building it with the live spec.
    #[test]
    fn unfrozen_ordinal_is_refused_at_plan_time() {
        let err = crate::db::snapshot::resolve_import_plan(&[("identity".into(), 0)]).unwrap_err();
        assert!(err.contains("no frozen import spec"), "{err}");
    }

    // Impact: "module names are section names" is load-bearing — the
    // ordinal stamp validates against the section registry, and the
    // artifact manifest's format_version IS the chain position.
    // Should: register exactly the section registry's modules, in its
    // order, with each chain's head at its section's format_version.
    #[test]
    fn chains_mirror_sections_exactly() {
        let chains = chains();
        let sections = crate::db::snapshot::sections();
        assert_eq!(
            chains.iter().map(|c| c.module).collect::<Vec<_>>(),
            sections.iter().map(|s| s.name).collect::<Vec<_>>(),
        );
        for (chain, section) in chains.iter().zip(&sections) {
            chain.validate().unwrap();
            assert_eq!(
                chain.head(),
                section.format_version,
                "chain {} head vs section format_version",
                chain.module
            );
        }
    }
}
