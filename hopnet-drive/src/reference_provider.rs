//! Drive GC reference provider (RFC-015, Stage D3).
//!
//! Moved verbatim from the host's `files::reference_provider` — declares
//! which data blocks (blobs) the drive's inodes and pending shares still use, so orphan
//! cleanup never collects a referenced blob. Registered cross-crate via the
//! hopnet-projection inventory registry.

use hopnet_projection::{DataBlockReferenceProvider, DatabaseError};

pub struct FilesystemReferenceProvider;

impl DataBlockReferenceProvider for FilesystemReferenceProvider {
    fn name(&self) -> &'static str {
        "filesystem"
    }

    fn references_data_block(
        &self,
        db_tx: &rusqlite::Transaction,
        data_block_id: &str,
    ) -> Result<bool, DatabaseError> {
        db_tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM inodes WHERE data_id = ?1)
                     OR EXISTS(SELECT 1 FROM incoming_shares WHERE data_block_id = ?1)",
                rusqlite::params![data_block_id],
                |row| row.get(0),
            )
            .map_err(|_| DatabaseError::RecallError)
    }

    fn referenced_data_blocks_subquery(&self) -> &'static str {
        "SELECT data_id AS data_block_id FROM inodes WHERE data_id IS NOT NULL
         UNION SELECT data_block_id FROM incoming_shares"
    }
}

inventory::submit! { &FilesystemReferenceProvider as &dyn DataBlockReferenceProvider }
