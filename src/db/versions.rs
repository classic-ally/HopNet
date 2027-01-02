//! Node version attestations (RFC-019 S3): reads and the consensus-apply
//! write for the version columns on `nodes`.

use crate::db::DatabaseError;
use hopnet_common::height::{height_from_db, height_to_db};

use crate::upgrade::{NodeStagedVersion, Staged};
use hopnet_crypto::SuiteFloors;

/// Consensus-apply write: overwrite the submitter's version columns.
/// Wholesale overwrite is the semantics — logical idempotence lives here
/// (nonce dedup is per-tx only), and a previously staged version that the
/// deployment can no longer reach disappears with the next attestation.
pub fn set_node_version_tx(
    db_tx: &rusqlite::Transaction,
    report: &NodeStagedVersion,
) -> Result<(), DatabaseError> {
    let suites = report.staged.and_then(|s| s.suites);
    let updated = db_tx
        .execute(
            "UPDATE nodes SET running_version_code = ?1,
                              staged_version_code = ?2,
                              version_attested_height = ?3,
                              staged_kem_write_floor = ?5,
                              staged_kem_read_floor = ?6
             WHERE node_id = ?4",
            rusqlite::params![
                report.running_code,
                report.staged.map(|s| s.code),
                height_to_db(report.attested_height),
                report.node_id,
                suites.map(|s| s.kem_write_floor),
                suites.map(|s| s.kem_read_floor),
            ],
        )
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))?;
    if updated != 1 {
        // Unreachable in practice: the submitter was signature-verified
        // against nodes before dispatch. Fail loud rather than commit a
        // silent no-op.
        return Err(DatabaseError::ProcessingError);
    }
    Ok(())
}

/// A staged version out of its three columns, the first at `at`.
fn staged_at(row: &rusqlite::Row<'_>, at: usize) -> rusqlite::Result<Option<Staged>> {
    let (code, write): (Option<u32>, Option<u16>) = (row.get(at)?, row.get(at + 1)?);
    let read: Option<u16> = row.get(at + 2)?;
    let suites = write.zip(read).map(|(write, read)| SuiteFloors {
        kem_write_floor: write,
        kem_read_floor: read,
    });
    Ok(code.map(|code| Staged { code, suites }))
}

/// One node's committed `(running, staged)` versions; either side is
/// None when unset.
pub type NodeVersions = (Option<u32>, Option<Staged>);

/// The committed (running, staged) codes for one node — attested height
/// deliberately EXCLUDED so the emission job's convergence compare is not
/// poisoned by height motion. None = node row absent.
pub fn read_node_version(
    conn: &rusqlite::Connection,
    node_id: i32,
) -> Result<Option<NodeVersions>, DatabaseError> {
    conn.query_row(
        "SELECT running_version_code, staged_version_code,
                staged_kem_write_floor, staged_kem_read_floor
         FROM nodes WHERE node_id = ?",
        [node_id],
        |row| Ok((row.get(0)?, staged_at(row, 1)?)),
    )
    .map(Some)
    .or_else(|e| match e {
        rusqlite::Error::QueryReturnedNoRows => Ok(None),
        e => Err(DatabaseError::classified(&e, DatabaseError::RecallError)),
    })
}

/// One registered node's committed version claims, for the advisory.
#[derive(Debug, Clone, PartialEq)]
pub struct MeshNodeVersions {
    pub node_id: i32,
    pub name: String,
    pub running_code: Option<u32>,
    pub staged: Option<Staged>,
    pub attested_height: Option<u64>,
}

/// Every registered node with its committed attestation (or Nones for a
/// node that has never attested).
pub fn read_mesh_versions(
    conn: &rusqlite::Connection,
) -> Result<Vec<MeshNodeVersions>, DatabaseError> {
    let mut stmt = conn
        .prepare(
            "SELECT node_id, name, running_version_code, version_attested_height,
                    staged_version_code, staged_kem_write_floor, staged_kem_read_floor
             FROM nodes ORDER BY node_id",
        )
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
    let rows = stmt
        .query_map([], |row| {
            Ok(MeshNodeVersions {
                node_id: row.get(0)?,
                name: row.get(1)?,
                running_code: row.get(2)?,
                staged: staged_at(row, 4)?,
                attested_height: row.get::<_, Option<i64>>(3)?.map(height_from_db),
            })
        })
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
    rows.collect::<Result<_, _>>()
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))
}
