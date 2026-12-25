//! The drive's grants, for re-wrapping: a pending share carries the file's key
//! and its display name's key, both sealed to the recipient. Once accepted,
//! the file's grant is storage's.

use hopnet_common::CustomUUID;
use hopnet_crypto::{Grant, KeyId, WrapDomain};
use hopnet_projection::rekey::{GrantHolder, HeldGrant};
use hopnet_projection::{user_keys, DatabaseError, HandlerResult};
use rusqlite::{Connection, Transaction};

use crate::db::shares::{self, IncomingShareRow};
use crate::display_name::SealedDisplayName;

pub const GRANT_HOLDERS: &[&str] = &["drive_share", "drive_share_name"];

/// Shares pending for the user `from` belongs to.
fn shares_to(conn: &Connection, from: &KeyId) -> Result<Vec<IncomingShareRow>, DatabaseError> {
    match user_keys::kem_key_owner(conn, from)? {
        Some((user_id, _)) => shares::pending_shares_to(conn, user_id),
        None => Ok(Vec::new()),
    }
}

fn share(conn: &Connection, row: &[u8]) -> Result<Option<IncomingShareRow>, DatabaseError> {
    let id = <[u8; 16]>::try_from(row).map_err(|_| DatabaseError::InvalidPayload)?;
    shares::get_incoming_share_by_id(conn, &CustomUUID::from_fixed_bytes(id))
}

fn page(grants: impl Iterator<Item = HeldGrant>, limit: u32, skip: u32) -> Vec<HeldGrant> {
    grants.skip(skip as usize).take(limit as usize).collect()
}

/// `incoming_shares.file_access`.
struct FileAccess;

impl GrantHolder for FileAccess {
    fn name(&self) -> &'static str {
        "drive_share"
    }

    fn list(
        &self,
        conn: &Connection,
        from: &KeyId,
        limit: u32,
        skip: u32,
    ) -> Result<Vec<HeldGrant>, DatabaseError> {
        let held = shares_to(conn, from)?
            .into_iter()
            .filter(|s| s.file_access.recipient() == *from)
            .map(|s| HeldGrant {
                row: s.id.as_bytes().to_vec(),
                id: *s.file_access.blob_id.as_bytes(),
                grant: s.file_access.grant,
                domain: WrapDomain::BLOB,
            });
        Ok(page(held, limit, skip))
    }

    fn get(
        &self,
        conn: &Connection,
        from: &KeyId,
        row: &[u8],
    ) -> Result<Option<Grant>, DatabaseError> {
        Ok(share(conn, row)?
            .map(|s| s.file_access.grant)
            .filter(|g| g.recipient() == *from))
    }

    fn replace(&self, tx: &Transaction, _from: &KeyId, row: &[u8], grant: &Grant) -> HandlerResult {
        let share = share(tx, row)?.ok_or(DatabaseError::NotFound)?;
        let access = hopnet_storage::BlobAccess {
            blob_id: share.file_access.blob_id,
            grant: grant.clone(),
        };
        shares::set_file_access(tx, &share.id, &access)
    }

    fn count(&self, conn: &Connection, from: &KeyId) -> Result<u64, DatabaseError> {
        Ok(self.list(conn, from, u32::MAX, 0)?.len() as u64)
    }
}

/// `incoming_shares.display_name_grant`.
struct DisplayName;

impl GrantHolder for DisplayName {
    fn name(&self) -> &'static str {
        "drive_share_name"
    }

    fn list(
        &self,
        conn: &Connection,
        from: &KeyId,
        limit: u32,
        skip: u32,
    ) -> Result<Vec<HeldGrant>, DatabaseError> {
        let held = shares_to(conn, from)?
            .into_iter()
            .filter_map(|s| match s.display_name {
                SealedDisplayName::Granted { grant, .. } if grant.recipient() == *from => {
                    Some(HeldGrant {
                        row: s.id.as_bytes().to_vec(),
                        id: *s.id.as_bytes(),
                        grant,
                        domain: WrapDomain::DRIVE_DISPLAY_NAME,
                    })
                }
                _ => None,
            });
        Ok(page(held, limit, skip))
    }

    fn get(
        &self,
        conn: &Connection,
        from: &KeyId,
        row: &[u8],
    ) -> Result<Option<Grant>, DatabaseError> {
        Ok(share(conn, row)?.and_then(|s| match s.display_name {
            SealedDisplayName::Granted { grant, .. } if grant.recipient() == *from => Some(grant),
            _ => None,
        }))
    }

    fn replace(&self, tx: &Transaction, _from: &KeyId, row: &[u8], grant: &Grant) -> HandlerResult {
        let share = share(tx, row)?.ok_or(DatabaseError::NotFound)?;
        shares::set_display_name_grant(tx, &share.id, grant)
    }

    /// A v0 name has no grant to move: it is sealed to generation 0's key
    /// itself, and keeps that generation until the share is answered.
    fn count(&self, conn: &Connection, from: &KeyId) -> Result<u64, DatabaseError> {
        let Some((user_id, generation)) = user_keys::kem_key_owner(conn, from)? else {
            return Ok(0);
        };
        let held = shares::pending_shares_to(conn, user_id)?
            .iter()
            .filter(|s| match &s.display_name {
                SealedDisplayName::Granted { grant, .. } => grant.recipient() == *from,
                SealedDisplayName::V0 { .. } => generation == 0,
            })
            .count();
        Ok(held as u64)
    }
}

inventory::submit! { &FileAccess as &dyn GrantHolder }
inventory::submit! { &DisplayName as &dyn GrantHolder }
