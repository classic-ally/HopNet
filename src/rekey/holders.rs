//! The storage substrate's grants. Registered from here because storage sits
//! below the seam that declares holders.

use hopnet_common::CustomUUID;
use hopnet_crypto::{Grant, KeyId, WrapDomain};
use hopnet_projection::rekey::{GrantHolder, HeldGrant};
use hopnet_storage::{BlobAccess, GroupGrant, StorageError, groups, store};
use rusqlite::{Connection, Transaction};

use crate::db::DatabaseError;
use crate::handlers::HandlerResult;

pub const GRANT_HOLDERS: &[&str] = &["blob", "group_key"];

fn recall(e: StorageError) -> DatabaseError {
    DatabaseError::of_storage(e, DatabaseError::RecallError)
}

fn update(e: StorageError) -> DatabaseError {
    DatabaseError::of_storage(e, DatabaseError::ProcessingError)
}

fn blob_id(row: &[u8]) -> Result<CustomUUID, DatabaseError> {
    <[u8; 16]>::try_from(row)
        .map(CustomUUID::from_fixed_bytes)
        .map_err(|_| DatabaseError::InvalidPayload)
}

fn group_key(row: &[u8]) -> Result<KeyId, DatabaseError> {
    <[u8; 32]>::try_from(row)
        .map(KeyId::from_bytes)
        .map_err(|_| DatabaseError::InvalidPayload)
}

/// `blob_access`: rows named by blob id.
struct Blobs;

impl GrantHolder for Blobs {
    fn name(&self) -> &'static str {
        "blob"
    }

    fn list(
        &self,
        conn: &Connection,
        from: &KeyId,
        limit: u32,
        skip: u32,
    ) -> Result<Vec<HeldGrant>, DatabaseError> {
        Ok(store::blob_access_to(conn, from, limit, skip)
            .map_err(recall)?
            .into_iter()
            .map(|access| HeldGrant {
                row: access.blob_id.as_bytes().to_vec(),
                id: *access.blob_id.as_bytes(),
                grant: access.grant,
                domain: WrapDomain::BLOB,
            })
            .collect())
    }

    fn get(
        &self,
        conn: &Connection,
        from: &KeyId,
        row: &[u8],
    ) -> Result<Option<Grant>, DatabaseError> {
        Ok(store::get_blob_access(conn, &blob_id(row)?, from)
            .map_err(recall)?
            .map(|access| access.grant))
    }

    /// The new key may hold a grant already, from a client that sealed to it
    /// directly: that one stays.
    fn replace(&self, tx: &Transaction, from: &KeyId, row: &[u8], grant: &Grant) -> HandlerResult {
        let access = BlobAccess {
            blob_id: blob_id(row)?,
            grant: grant.clone(),
        };
        store::apply_blob_access_add_if_absent(tx, &access).map_err(update)?;
        store::apply_blob_access_remove(tx, &access.blob_id, from).map_err(update)?;
        Ok(())
    }

    fn count(&self, conn: &Connection, from: &KeyId) -> Result<u64, DatabaseError> {
        store::count_blob_access_to(conn, from).map_err(recall)
    }
}

/// `group_key_access`: rows named by the group key's id.
struct GroupKeys;

impl GrantHolder for GroupKeys {
    fn name(&self) -> &'static str {
        "group_key"
    }

    fn list(
        &self,
        conn: &Connection,
        from: &KeyId,
        limit: u32,
        skip: u32,
    ) -> Result<Vec<HeldGrant>, DatabaseError> {
        Ok(groups::grants_to(conn, from)
            .map_err(recall)?
            .into_iter()
            .skip(skip as usize)
            .take(limit as usize)
            .map(|(key, grant)| HeldGrant {
                row: key.public_key.key_id().as_bytes().to_vec(),
                grant,
                domain: key.group.kind.domain(),
                id: key.group.kind.grant_id(&key.public_key),
            })
            .collect())
    }

    fn get(
        &self,
        conn: &Connection,
        from: &KeyId,
        row: &[u8],
    ) -> Result<Option<Grant>, DatabaseError> {
        groups::grant_to(conn, &group_key(row)?, std::slice::from_ref(from)).map_err(recall)
    }

    fn replace(&self, tx: &Transaction, from: &KeyId, row: &[u8], grant: &Grant) -> HandlerResult {
        let group_key = group_key(row)?;
        let present = groups::grant_to(tx, &group_key, &[grant.recipient()]).map_err(recall)?;
        if present.is_none() {
            let grant = GroupGrant {
                group_key,
                grant: grant.clone(),
            };
            groups::insert_grant(tx, &grant).map_err(update)?;
        }
        groups::remove_grant(tx, &group_key, from).map_err(update)
    }

    fn count(&self, conn: &Connection, from: &KeyId) -> Result<u64, DatabaseError> {
        Ok(groups::grants_to(conn, from).map_err(recall)?.len() as u64)
    }
}

inventory::submit! { &Blobs as &dyn GrantHolder }
inventory::submit! { &GroupKeys as &dyn GrantHolder }
