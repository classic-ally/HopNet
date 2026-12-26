use crate::db::{CustomUUID, DatabaseError};
use crate::reference_providers::DataBlockReferenceProvider;
use r2d2;
use r2d2_sqlite::SqliteConnectionManager;

/// Find orphaned data blocks with no references from any provider, ordered by age (oldest first)
/// Returns data block IDs older than the cutoff UUID, limited by batch size
///
/// Stays host: iterates the projection-layer DataBlockReferenceProvider
/// registry, which the storage substrate can never see.
pub fn find_orphaned_data_blocks(
    db_connection: Result<r2d2::PooledConnection<SqliteConnectionManager>, r2d2::Error>,
    cutoff_uuid: &CustomUUID,
    limit: i32,
) -> Result<Vec<CustomUUID>, DatabaseError> {
    match db_connection {
        Ok(conn) => {
            let mut exclusions: Vec<String> = Vec::new();
            for provider in inventory::iter::<&'static dyn DataBlockReferenceProvider> {
                exclusions.push(format!(
                    "AND db.id NOT IN ({})",
                    provider.referenced_data_blocks_subquery()
                ));
            }
            let exclusion_clause = exclusions.join("\n                   ");

            let query = format!(
                "SELECT db.id
                 FROM data_blocks db
                 WHERE db.id < ?
                   {}
                 ORDER BY db.id ASC
                 LIMIT ?",
                exclusion_clause
            );

            let mut stmt = conn
                .prepare(&query)
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;

            let data_blocks = stmt
                .query_map(rusqlite::params![cutoff_uuid, limit], |row| {
                    let data_block_id: CustomUUID = row.get(0)?;
                    Ok(data_block_id)
                })
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;

            data_blocks
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))
        }
        Err(_) => Err(DatabaseError::LockError),
    }
}

// delete_orphaned_data_blocks_consensus moved to
// crate::storage_host::db_apply (RFC-016 Stage 6) — it lives beside its
// consensus-handler caller.

// get_data_blocks_for_rebalancing (+ DataBlockRebalanceInfo/FragmentInfo)
// moved to hopnet_storage::store (RFC-017 Stage 5) — it touches only
// storage-owned tables (data_blocks, fragment_hashes).

/// Batch-update local storage state for multiple fragments in a single transaction.
/// Acquires the write lock once instead of once per fragment, avoiding sustained
/// lock contention with consensus operations.
pub fn mark_fragments_local_state_batch(
    db_connection: Result<r2d2::PooledConnection<SqliteConnectionManager>, r2d2::Error>,
    fragment_hashes: &[crate::types::Blake3Hash],
    stored_locally: bool,
) -> Result<usize, DatabaseError> {
    if fragment_hashes.is_empty() {
        return Ok(0);
    }
    match db_connection {
        Ok(mut db_lock) => {
            let tx = db_lock.transaction().map_err(|e| {
                tracing::error!(
                    "Failed to begin transaction for batch fragment update: {:?}",
                    e
                );
                DatabaseError::classified(&e, DatabaseError::LockError)
            })?;
            // Substrate-owned write (RFC-014 stored_locally invariant) —
            // the host owns only the conn + commit telemetry.
            let total_rows =
                hopnet_storage::store::mark_local_state_batch(&tx, fragment_hashes, stored_locally)
                    .map_err(|e| {
                        tracing::error!("mark_local_state_batch failed: {e}");
                        match e {
                            hopnet_storage::StorageError::Transient(code) => {
                                DatabaseError::Transient(code)
                            }
                            _ => DatabaseError::ProcessingError,
                        }
                    })?;
            crate::db::shared::commit_timed(tx).map_err(|e| {
                tracing::error!("Failed to commit batch fragment update: {:?}", e);
                DatabaseError::classified(&e, DatabaseError::InsertError)
            })?;

            let state_text = if stored_locally {
                "stored locally"
            } else {
                "not stored locally"
            };
            tracing::debug!(
                "Batch-marked {} fragment records ({} hashes) as {}",
                total_rows,
                fragment_hashes.len(),
                state_text
            );
            Ok(total_rows)
        }
        Err(_) => Err(DatabaseError::LockError),
    }
}

/// Get count of fragments stored locally on this node
pub fn get_local_fragment_count(
    db_connection: Result<r2d2::PooledConnection<SqliteConnectionManager>, r2d2::Error>,
) -> Result<i64, DatabaseError> {
    match db_connection {
        Ok(db_lock) => {
            let count = db_lock
                .query_row(
                    "SELECT COUNT(*) FROM fragment_hashes WHERE stored_locally = TRUE",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .map_err(|e| {
                    tracing::error!("Error querying local fragment count: {:?}", e);
                    DatabaseError::classified(&e, DatabaseError::RecallError)
                })?;

            tracing::debug!("Found {} fragments stored locally", count);
            Ok(count)
        }
        Err(_) => Err(DatabaseError::LockError),
    }
}

/// One disk fragment's control-plane facts for eviction classification
/// (RFC-STORAGE-002 S5).
#[derive(Debug)]
pub struct DiskFragmentInfo {
    pub blob_id: String,
    pub local_index: u32,
}

/// Every fragment row's hash and this node's `stored_locally` flag — the
/// epoch join's fragment reconcile reads the whole table once; the
/// rolling sweep reads it shard by shard (`shard_fragment_flags`).
pub fn all_fragment_flags(
    conn: &rusqlite::Connection,
) -> Result<Vec<(crate::types::Blake3Hash, bool)>, DatabaseError> {
    let mut stmt = conn
        .prepare("SELECT fragment_hash, stored_locally FROM fragment_hashes")
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, crate::types::Blake3Hash>(0)?,
                row.get::<_, Option<bool>>(1)?.unwrap_or(false),
            ))
        })
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))
}

/// `all_fragment_flags` for one rolling-sweep shard: the rows whose hash
/// starts with `shard`, a range scan on `idx_fragment_hash`.
pub fn shard_fragment_flags(
    conn: &rusqlite::Connection,
    shard: u8,
) -> Result<Vec<(crate::types::Blake3Hash, bool)>, DatabaseError> {
    let (lo, hi) = hopnet_storage::sweep::shard_bounds(shard);
    let map = |row: &rusqlite::Row<'_>| {
        Ok((
            row.get::<_, crate::types::Blake3Hash>(0)?,
            row.get::<_, Option<bool>>(1)?.unwrap_or(false),
        ))
    };
    let classify = |e: rusqlite::Error| DatabaseError::classified(&e, DatabaseError::RecallError);
    let rows = match hi {
        Some(hi) => {
            let mut stmt = conn
                .prepare(
                    "SELECT fragment_hash, stored_locally FROM fragment_hashes
                     WHERE fragment_hash >= ?1 AND fragment_hash < ?2",
                )
                .map_err(classify)?;
            stmt.query_map(rusqlite::params![lo, hi], map)
                .map_err(classify)?
                .collect::<Result<Vec<_>, _>>()
        }
        None => {
            let mut stmt = conn
                .prepare(
                    "SELECT fragment_hash, stored_locally FROM fragment_hashes
                     WHERE fragment_hash >= ?1",
                )
                .map_err(classify)?;
            stmt.query_map(rusqlite::params![lo], map)
                .map_err(classify)?
                .collect::<Result<Vec<_>, _>>()
        }
    };
    rows.map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))
}

/// Look up (blob, class) for on-disk fragment hashes. Hashes absent from
/// fragment_hashes are orphans — the disk-truth sweep owns those, not
/// eviction.
pub fn lookup_disk_fragments(
    conn: &rusqlite::Connection,
    hashes: &[crate::types::Blake3Hash],
) -> Result<std::collections::HashMap<crate::types::Blake3Hash, DiskFragmentInfo>, DatabaseError> {
    let mut out = std::collections::HashMap::new();
    for chunk in hashes.chunks(500) {
        let placeholders = chunk.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
        let query = format!(
            "SELECT fragment_hash, data_block_id, local_index
             FROM fragment_hashes WHERE fragment_hash IN ({placeholders})"
        );
        let mut stmt = conn
            .prepare(&query)
            .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
        let params: Vec<&dyn rusqlite::ToSql> =
            chunk.iter().map(|h| h as &dyn rusqlite::ToSql).collect();
        let mut rows = stmt
            .query(params.as_slice())
            .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
        while let Some(row) = rows
            .next()
            .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?
        {
            let hash: crate::types::Blake3Hash = row
                .get(0)
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))?;
            out.insert(
                hash,
                DiskFragmentInfo {
                    blob_id: row.get(1).map_err(|e| {
                        DatabaseError::classified(&e, DatabaseError::ProcessingError)
                    })?,
                    local_index: row.get(2).map_err(|e| {
                        DatabaseError::classified(&e, DatabaseError::ProcessingError)
                    })?,
                },
            );
        }
    }
    Ok(out)
}

/// Per-hash count of OTHER member nodes attesting a copy in the replicated
/// inventory — the eviction guard's input. Filtered by the member view:
/// departed nodes' lingering rows must never count as holders.
pub fn member_holder_counts(
    conn: &rusqlite::Connection,
    hashes: &[crate::types::Blake3Hash],
    member_nodes: &std::collections::HashSet<i32>,
    my_node_id: i32,
) -> Result<std::collections::HashMap<crate::types::Blake3Hash, usize>, DatabaseError> {
    holder_counts(conn, hashes, member_nodes, my_node_id, None)
}

/// `member_holder_counts`, counting only rows disk-verified at or after
/// `min_verified_height`: belief alone (a never-verified row, or one verified
/// long ago) does not count. The prompt surplus release demands this — it
/// deletes without disk pressure, so it trusts only recent attestations.
pub fn recent_member_holder_counts(
    conn: &rusqlite::Connection,
    hashes: &[crate::types::Blake3Hash],
    member_nodes: &std::collections::HashSet<i32>,
    my_node_id: i32,
    min_verified_height: u64,
) -> Result<std::collections::HashMap<crate::types::Blake3Hash, usize>, DatabaseError> {
    holder_counts(
        conn,
        hashes,
        member_nodes,
        my_node_id,
        Some(min_verified_height),
    )
}

fn holder_counts(
    conn: &rusqlite::Connection,
    hashes: &[crate::types::Blake3Hash],
    member_nodes: &std::collections::HashSet<i32>,
    my_node_id: i32,
    min_verified_height: Option<u64>,
) -> Result<std::collections::HashMap<crate::types::Blake3Hash, usize>, DatabaseError> {
    // NULL verified_height (never disk-verified) fails `>=`, so it never counts.
    let recency = match min_verified_height {
        Some(h) => format!(" AND verified_height >= {h}"),
        None => String::new(),
    };
    let mut out = std::collections::HashMap::new();
    for chunk in hashes.chunks(500) {
        let placeholders = chunk.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
        let query = format!(
            "SELECT fragment_hash, node_id FROM fragment_inventory
             WHERE fragment_hash IN ({placeholders}) AND suspect = 0{recency}"
        );
        let mut stmt = conn
            .prepare(&query)
            .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
        let params: Vec<&dyn rusqlite::ToSql> =
            chunk.iter().map(|h| h as &dyn rusqlite::ToSql).collect();
        let mut rows = stmt
            .query(params.as_slice())
            .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
        while let Some(row) = rows
            .next()
            .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?
        {
            let hash: crate::types::Blake3Hash = row
                .get(0)
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))?;
            let node: i32 = row
                .get(1)
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))?;
            if node != my_node_id && member_nodes.contains(&node) {
                *out.entry(hash).or_insert(0) += 1;
            }
        }
    }
    Ok(out)
}
