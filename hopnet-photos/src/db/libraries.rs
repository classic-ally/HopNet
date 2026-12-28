//! Shared-library membership DB layer (RFC-011 Phase 3).
//!
//! Two halves: consensus-apply mutations (run inside the handler's block
//! transaction, like `db::photos`) and read-side delta/backfill queries
//! for the convergence worker and the sidecar sync worker.
//!
//! Idempotency is chosen per re-delivery semantics: creations are plain
//! INSERTs (a duplicate is a deterministic ConflictError on every
//! validator), a member's own grant is replaced by the library's only when they
//! have seen that one, and revocations are idempotent DELETEs.

use crate::envelopes::{HandedOverGrant, LibraryGroupKey};
use hopnet_common::CustomUUID;
use hopnet_crypto::{Grant, KemSuite, KeyId, PublicKeyBundle, WrapDomain};
use hopnet_projection::{DatabaseError, user_keys};
use hopnet_storage::groups::{self, GroupKey, GroupRef};
use hopnet_storage::{GroupGrant, StorageError};
use rusqlite::{OptionalExtension, params};

// --- Mutations (consensus apply) ---

/// Insert the library row. Duplicate id → ConflictError (deterministic).
pub fn insert_library(
    db_tx: &rusqlite::Transaction,
    library_id: &CustomUUID,
    encrypted_name: &[u8],
    name_nonce: &[u8; 12],
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "INSERT INTO shared_libraries (id, encrypted_name, name_nonce)
             VALUES (?1, ?2, ?3)",
            params![library_id, encrypted_name, name_nonce],
        )
        .map_err(|e| {
            if is_unique_violation(&e) {
                tracing::warn!("create_shared_library: {} already exists", library_id);
                return DatabaseError::ConflictError;
            }
            tracing::error!("insert shared_libraries {} failed: {e}", library_id);
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    Ok(())
}

pub fn insert_member(
    db_tx: &rusqlite::Transaction,
    library_id: &CustomUUID,
    user_id: i32,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "INSERT INTO shared_library_members (library_id, user_id) VALUES (?1, ?2)",
            params![library_id, user_id],
        )
        .map_err(|e| {
            if is_unique_violation(&e) {
                return DatabaseError::ConflictError;
            }
            tracing::error!("insert member ({}, {user_id}) failed: {e}", library_id);
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    Ok(())
}

pub fn delete_member(
    db_tx: &rusqlite::Transaction,
    library_id: &CustomUUID,
    user_id: i32,
) -> Result<bool, DatabaseError> {
    let n = db_tx
        .execute(
            "DELETE FROM shared_library_members WHERE library_id = ?1 AND user_id = ?2",
            params![library_id, user_id],
        )
        .map_err(|e| {
            tracing::error!("delete member ({}, {user_id}) failed: {e}", library_id);
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    Ok(n > 0)
}

pub fn is_member(
    conn: &rusqlite::Connection,
    library_id: &CustomUUID,
    user_id: i32,
) -> Result<bool, DatabaseError> {
    exists_query(
        conn,
        "SELECT 1 FROM shared_library_members WHERE library_id = ?1 AND user_id = ?2",
        library_id,
        user_id,
    )
}

/// OR IGNORE: accept re-delivery and the invite-wrap-already-promoted
/// case are both no-ops.
pub fn insert_library_key(
    db_tx: &rusqlite::Transaction,
    library_id: &CustomUUID,
    grant: &Grant,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "INSERT OR IGNORE INTO shared_library_keys
               (library_id, recipient_key_id, grant)
             VALUES (?1, ?2, ?3)",
            params![library_id, grant.recipient(), grant],
        )
        .map_err(|e| {
            tracing::error!("insert library key to {library_id} failed: {e}");
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    Ok(())
}

/// Clear a departed user's own grants of the library's key, and take the
/// group's key back from them.
pub fn take_back_keys(
    db_tx: &rusqlite::Transaction,
    library_id: &CustomUUID,
    user_id: i32,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "DELETE FROM shared_library_keys WHERE library_id = ?1 AND recipient_key_id IN
               (SELECT key_id FROM user_keys WHERE user_id = ?2 AND purpose = 'kem')",
            params![library_id, user_id],
        )
        .map_err(|e| {
            tracing::error!("delete library key ({}, {user_id}) failed: {e}", library_id);
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    let keys: Vec<KeyId> = user_keys::kem_keys(db_tx, user_id)?
        .iter()
        .map(|key| key.public_key.key_id())
        .collect();
    groups::remove_member(db_tx, &GroupRef::photo_library(library_id), &keys).map_err(write_error)
}

/// Whoever leaves keeps the group key they had, so nothing should be sealed
/// to it any more. The next member to look mints another.
pub fn retire_group_key(
    db_tx: &rusqlite::Transaction,
    library_id: &CustomUUID,
    height: u64,
) -> Result<(), DatabaseError> {
    groups::retire_keys(db_tx, &GroupRef::photo_library(library_id), height).map_err(write_error)
}

/// Install a new generation of the library's group key, granted to exactly
/// those who belong to it now, and the library's own key sealed to it.
///
/// It is of the weakest suite among those it is granted to: hybrid as soon as
/// everyone can open it, and never granted under a weaker one (RFC-028 I9).
///
/// `ConflictError` if the library moved on since the key was minted: another
/// member was faster, someone joined, was invited, or left, or changed their
/// own key.
pub fn install_group_key(
    db_tx: &rusqlite::Transaction,
    library_id: &CustomUUID,
    key: &LibraryGroupKey,
    height: u64,
) -> Result<(), DatabaseError> {
    let group = GroupRef::photo_library(library_id);
    let newest = groups::newest_key(db_tx, &group).map_err(read_error)?;
    let next = newest.map_or(Some(0), |newest| newest.generation.checked_add(1));
    if next != Some(key.generation) {
        return Err(DatabaseError::ConflictError);
    }
    let id = key.public_key.key_id();
    if key.library_key.recipient() != id {
        return Err(DatabaseError::InvalidPayload);
    }
    if user_keys::is_taken(db_tx, &id)? || groups::key(db_tx, &id).map_err(read_error)?.is_some() {
        return Err(DatabaseError::ConflictError);
    }
    let targets = assertion_targets(db_tx, library_id)?;
    let suite = KemSuite::weakest(targets.iter().map(|(_, key)| key));
    if suite.is_none() || key.public_key.suite().kem() != suite {
        return Err(DatabaseError::ConflictError);
    }
    if key
        .member_grants
        .iter()
        .any(|grant| Some(grant.suite()) < suite)
    {
        return Err(DatabaseError::InvalidPayload);
    }
    if key.member_grants.len() != targets.len() {
        return Err(DatabaseError::ConflictError);
    }
    for (user_id, _) in &targets {
        let held = user_keys::kem_key_ids(db_tx, *user_id)?;
        let granted = |grant: &Grant| held.contains(&grant.recipient());
        if !key.member_grants.iter().any(granted) {
            return Err(DatabaseError::ConflictError);
        }
    }

    groups::retire_keys(db_tx, &group, height).map_err(write_error)?;
    groups::insert_key(db_tx, &group, key.generation, &key.public_key, height)
        .map_err(write_error)?;
    for grant in &key.member_grants {
        let grant = GroupGrant {
            group_key: id,
            grant: grant.clone(),
        };
        groups::insert_grant(db_tx, &grant).map_err(write_error)?;
    }
    // The grants to earlier generations go; a member's own goes when they
    // have seen that this one opens to the same key.
    db_tx
        .execute(
            "DELETE FROM shared_library_keys WHERE library_id = ?1 AND recipient_key_id IN
               (SELECT key_id FROM group_keys)",
            params![library_id],
        )
        .map_err(|e| {
            tracing::error!("replace library key of {library_id} failed: {e}");
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    insert_library_key(db_tx, library_id, &key.library_key)
}

/// The generation of this library's group key that `key` names, if it is one.
pub fn group_key(
    conn: &rusqlite::Connection,
    library_id: &CustomUUID,
    key: &KeyId,
) -> Result<Option<GroupKey>, DatabaseError> {
    let found = groups::key(conn, key).map_err(read_error)?;
    Ok(found.filter(|k| k.group == GroupRef::photo_library(library_id)))
}

/// Whether `key` is a generation of this library's group key.
pub fn is_group_key(
    conn: &rusqlite::Connection,
    library_id: &CustomUUID,
    key: &KeyId,
) -> Result<bool, DatabaseError> {
    Ok(group_key(conn, library_id, key)?.is_some())
}

/// The key to seal the library's photos to. None = it has none yet, or its
/// last holder set changed and no member has minted the next one.
pub fn current_group_key(
    conn: &rusqlite::Connection,
    library_id: &CustomUUID,
) -> Result<Option<GroupKey>, DatabaseError> {
    let newest =
        groups::newest_key(conn, &GroupRef::photo_library(library_id)).map_err(read_error)?;
    Ok(newest.filter(|key| key.retired_height.is_none()))
}

/// What a member can hold in their own name, and hand over to the library.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Held {
    PhotoMetadata,
    Blob,
    LibraryKey,
}

impl Held {
    /// The table, and the column that names what the grant is for.
    fn table(self) -> (&'static str, &'static str) {
        match self {
            Held::PhotoMetadata => ("photo_metadata_access", "photo_id"),
            Held::Blob => ("blob_access", "blob_id"),
            Held::LibraryKey => ("shared_library_keys", "library_id"),
        }
    }

    /// The domain its grants are sealed under.
    pub fn domain(self) -> WrapDomain {
        match self {
            Held::PhotoMetadata => WrapDomain::PHOTO_METADATA,
            Held::Blob => WrapDomain::BLOB,
            Held::LibraryKey => WrapDomain::PHOTO_LIBRARY,
        }
    }

    fn grant_to(
        self,
        conn: &rusqlite::Connection,
        id: &CustomUUID,
        recipient: &KeyId,
    ) -> Result<Option<Grant>, DatabaseError> {
        let (table, column) = self.table();
        conn.prepare_cached(&format!(
            "SELECT grant FROM {table} WHERE {column} = ?1 AND recipient_key_id = ?2"
        ))
        .and_then(|mut stmt| {
            stmt.query_row(params![id, recipient], |r| r.get(0))
                .optional()
        })
        .map_err(|e| {
            tracing::error!("grant of {id} in {table} failed: {e}");
            DatabaseError::classified(&e, DatabaseError::RecallError)
        })
    }

    fn insert(
        self,
        db_tx: &rusqlite::Transaction,
        id: &CustomUUID,
        grant: &Grant,
    ) -> Result<(), DatabaseError> {
        if self == Held::Blob {
            let access = hopnet_storage::BlobAccess {
                blob_id: id.clone(),
                grant: grant.clone(),
            };
            return hopnet_storage::store::apply_blob_access_add_if_absent(db_tx, &access)
                .map_err(write_error);
        }
        let (table, column) = self.table();
        db_tx
            .execute(
                &format!(
                    "INSERT INTO {table} ({column}, recipient_key_id, grant) VALUES (?1, ?2, ?3)"
                ),
                params![id, grant.recipient(), grant],
            )
            .map(|_| ())
            .map_err(|e| {
                tracing::error!("insert grant of {id} in {table} failed: {e}");
                DatabaseError::classified(&e, DatabaseError::InsertError)
            })
    }

    fn delete(
        self,
        db_tx: &rusqlite::Transaction,
        id: &CustomUUID,
        recipient: &KeyId,
    ) -> Result<(), DatabaseError> {
        if self == Held::Blob {
            return delete_blob_access(db_tx, id, recipient);
        }
        let (table, column) = self.table();
        db_tx
            .execute(
                &format!("DELETE FROM {table} WHERE {column} = ?1 AND recipient_key_id = ?2"),
                params![id, recipient],
            )
            .map(|_| ())
            .map_err(|e| {
                tracing::error!("delete grant of {id} in {table} failed: {e}");
                DatabaseError::classified(&e, DatabaseError::InsertError)
            })
    }
}

/// Replace a member's own grant by the library's. True = the library had
/// none, and now has this one.
///
/// The member's own goes only if the library's is exactly the one they sent:
/// either they made it, or they have opened it. Anything else, like content
/// replaced meanwhile, leaves both alone, and their worker looks again.
pub fn hand_over(
    db_tx: &rusqlite::Transaction,
    held: Held,
    member_keys: &[KeyId],
    entry: &HandedOverGrant,
) -> Result<bool, DatabaseError> {
    let mut own = None;
    for key in member_keys {
        let grant = held.grant_to(db_tx, &entry.id, key)?;
        if grant.is_some_and(|grant| grant.digest() == entry.was) {
            own = Some(key);
        }
    }
    let Some(own) = own else {
        return Ok(false);
    };
    let shared = held.grant_to(db_tx, &entry.id, &entry.grant.recipient())?;
    let is_new = shared.is_none();
    match shared {
        None => held.insert(db_tx, &entry.id, &entry.grant)?,
        Some(shared) if shared == entry.grant => {}
        Some(_) => return Ok(false),
    }
    held.delete(db_tx, &entry.id, own)?;
    Ok(is_new)
}

/// Members, other than `by`, who could not read this photo before it was
/// sealed to `new`.
pub fn members_gaining(
    conn: &rusqlite::Connection,
    library_id: &CustomUUID,
    photo_id: &CustomUUID,
    new: &KeyId,
    by: i32,
) -> Result<Vec<i32>, DatabaseError> {
    collect_query(
        conn,
        &format!(
            "SELECT m.user_id FROM shared_library_members m
             WHERE m.library_id = ?1 AND m.user_id != ?4
               AND NOT EXISTS (SELECT 1 FROM photo_metadata_access a
                               WHERE a.photo_id = ?2 AND a.recipient_key_id != ?3
                                 AND a.recipient_key_id IN {})
             ORDER BY m.user_id",
            user_keys::openable_by("m.user_id")
        ),
        params![library_id, photo_id, new, by],
        |r| r.get(0),
    )
}

/// Plain INSERT — a duplicate invite is a deterministic ConflictError.
pub fn insert_invite(
    db_tx: &rusqlite::Transaction,
    library_id: &CustomUUID,
    user_id: i32,
    invited_by: i32,
    operation_id: &CustomUUID,
    grant: &Grant,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "INSERT INTO shared_library_invites
               (library_id, user_id, invited_by, operation_id, grant)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![library_id, user_id, invited_by, operation_id, grant],
        )
        .map_err(|e| {
            if is_unique_violation(&e) {
                return DatabaseError::ConflictError;
            }
            tracing::error!("insert invite ({}, {user_id}) failed: {e}", library_id);
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    Ok(())
}

/// The invitee's library-key wrap parked on the invite row.
pub fn get_invite_wrap(
    conn: &rusqlite::Connection,
    library_id: &CustomUUID,
    user_id: i32,
) -> Result<Option<Grant>, DatabaseError> {
    conn.query_row(
        "SELECT grant FROM shared_library_invites
         WHERE library_id = ?1 AND user_id = ?2",
        params![library_id, user_id],
        |r| r.get(0),
    )
    .optional()
    .map_err(|e| {
        tracing::error!("get invite wrap ({}, {user_id}) failed: {e}", library_id);
        DatabaseError::classified(&e, DatabaseError::RecallError)
    })
}

pub fn delete_invite(
    db_tx: &rusqlite::Transaction,
    library_id: &CustomUUID,
    user_id: i32,
) -> Result<bool, DatabaseError> {
    let n = db_tx
        .execute(
            "DELETE FROM shared_library_invites WHERE library_id = ?1 AND user_id = ?2",
            params![library_id, user_id],
        )
        .map_err(|e| {
            tracing::error!("delete invite ({}, {user_id}) failed: {e}", library_id);
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    Ok(n > 0)
}

pub fn is_invitee(
    conn: &rusqlite::Connection,
    library_id: &CustomUUID,
    user_id: i32,
) -> Result<bool, DatabaseError> {
    exists_query(
        conn,
        "SELECT 1 FROM shared_library_invites WHERE library_id = ?1 AND user_id = ?2",
        library_id,
        user_id,
    )
}

pub fn delete_metadata_access(
    db_tx: &rusqlite::Transaction,
    photo_id: &CustomUUID,
    user_id: i32,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "DELETE FROM photo_metadata_access WHERE photo_id = ?1 AND recipient_key_id IN
               (SELECT key_id FROM user_keys WHERE user_id = ?2 AND purpose = 'kem')",
            params![photo_id, user_id],
        )
        .map_err(|e| {
            tracing::error!("revoke metadata access ({photo_id}, {user_id}) failed: {e}");
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    Ok(())
}

pub fn delete_blob_access(
    db_tx: &rusqlite::Transaction,
    data_block_id: &CustomUUID,
    recipient: &KeyId,
) -> Result<(), DatabaseError> {
    hopnet_storage::store::apply_blob_access_remove(db_tx, data_block_id, recipient)
        .map(|_| ())
        .map_err(|e| {
            tracing::error!("revoke blob access ({data_block_id}) failed: {e}");
            DatabaseError::InsertError
        })
}

/// UPSERT the per-user view-change signal: "your visibility into this
/// library changed at height h." Same height convention as
/// `photo_changes` (`current_height + 1` — the block being applied).
pub fn upsert_view_change(
    db_tx: &rusqlite::Transaction,
    user_id: i32,
    library_id: &CustomUUID,
) -> Result<(), DatabaseError> {
    let height = hopnet_projection::current_height(db_tx)? + 1;
    db_tx
        .execute(
            "INSERT OR REPLACE INTO photo_view_changes (user_id, library_id, changed_at_height)
             VALUES (?1, ?2, ?3)",
            params![
                user_id,
                library_id,
                hopnet_common::height::height_to_db(height)
            ],
        )
        .map_err(|e| {
            tracing::error!("upsert view change ({user_id}, {library_id}) failed: {e}");
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    Ok(())
}

pub fn delete_view_change(
    db_tx: &rusqlite::Transaction,
    user_id: i32,
    library_id: &CustomUUID,
) -> Result<(), DatabaseError> {
    db_tx
        .execute(
            "DELETE FROM photo_view_changes WHERE user_id = ?1 AND library_id = ?2",
            params![user_id, library_id],
        )
        .map_err(|e| {
            tracing::error!("delete view change ({user_id}, {library_id}) failed: {e}");
            DatabaseError::classified(&e, DatabaseError::InsertError)
        })?;
    Ok(())
}

// --- Grant-validation helpers (handler-side, deterministic) ---

/// A photo of this library, in the trash or not.
pub fn photo_in_library(
    conn: &rusqlite::Connection,
    photo_id: &CustomUUID,
    library_id: &CustomUUID,
) -> Result<bool, DatabaseError> {
    exists_query(
        conn,
        "SELECT 1 FROM photos WHERE id = ?1 AND library_id = ?2",
        photo_id,
        library_id,
    )
}

/// The data block backs some resource of a photo in this library.
pub fn block_in_library(
    conn: &rusqlite::Connection,
    data_block_id: &CustomUUID,
    library_id: &CustomUUID,
) -> Result<bool, DatabaseError> {
    exists_query(
        conn,
        "SELECT 1 FROM photo_resources r
         JOIN photos p ON p.id = r.photo_id
         WHERE r.data_block_id = ?1 AND p.library_id = ?2",
        data_block_id,
        library_id,
    )
}

// --- Delta queries (convergence worker) ---

/// Libraries the user belongs to.
pub fn libraries_for_member(
    conn: &rusqlite::Connection,
    user_id: i32,
) -> Result<Vec<CustomUUID>, DatabaseError> {
    collect_query(
        conn,
        "SELECT library_id FROM shared_library_members WHERE user_id = ?1 ORDER BY library_id",
        params![user_id],
        |r| r.get(0),
    )
}

/// The assertion set: members ∪ pending invitees, each with the key to seal
/// to them with: who SHOULD hold access rows for this library's photos.
pub fn assertion_targets(
    conn: &rusqlite::Connection,
    library_id: &CustomUUID,
) -> Result<Vec<(i32, PublicKeyBundle)>, DatabaseError> {
    collect_query(
        conn,
        "SELECT t.user_id, k.public_key FROM (
             SELECT user_id FROM shared_library_members WHERE library_id = ?1
             UNION
             SELECT user_id FROM shared_library_invites WHERE library_id = ?1
         ) t JOIN user_keys k ON k.user_id = t.user_id AND k.purpose = 'kem'
         WHERE k.generation = (SELECT MAX(generation) FROM user_keys
                               WHERE user_id = t.user_id AND purpose = 'kem')
         ORDER BY t.user_id",
        params![library_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
}

/// Users holding metadata-access rows on this library's photos while
/// being neither member nor invitee — the revoke set.
pub fn stale_access_users(
    conn: &rusqlite::Connection,
    library_id: &CustomUUID,
) -> Result<Vec<i32>, DatabaseError> {
    collect_query(
        conn,
        "SELECT DISTINCT k.user_id FROM photo_metadata_access a
         JOIN user_keys k ON k.key_id = a.recipient_key_id AND k.purpose = 'kem'
         JOIN photos p ON p.id = a.photo_id
         WHERE p.library_id = ?1
           AND k.user_id NOT IN
               (SELECT user_id FROM shared_library_members WHERE library_id = ?1)
           AND k.user_id NOT IN
               (SELECT user_id FROM shared_library_invites WHERE library_id = ?1)
         ORDER BY k.user_id",
        params![library_id],
        |r| r.get(0),
    )
}

/// The concrete rows to revoke for one stale user: photo ids with a
/// metadata wrap, and this library's data blocks any of the user's keys holds
/// a blob wrap for.
pub fn stale_access_rows(
    conn: &rusqlite::Connection,
    library_id: &CustomUUID,
    user_id: i32,
    limit: u32,
) -> Result<(Vec<CustomUUID>, Vec<CustomUUID>), DatabaseError> {
    let photos = collect_query(
        conn,
        "SELECT DISTINCT p.id FROM photos p
         JOIN photo_metadata_access a ON a.photo_id = p.id
         JOIN user_keys k ON k.key_id = a.recipient_key_id
                         AND k.user_id = ?2 AND k.purpose = 'kem'
         WHERE p.library_id = ?1
         ORDER BY p.id LIMIT ?3",
        params![library_id, user_id, limit],
        |r| r.get(0),
    )?;
    let blocks = collect_query(
        conn,
        "SELECT DISTINCT r.data_block_id FROM photo_resources r
         JOIN photos p ON p.id = r.photo_id
         JOIN blob_access b ON b.blob_id = r.data_block_id
         JOIN user_keys k ON k.key_id = b.recipient_key_id
                         AND k.user_id = ?2 AND k.purpose = 'kem'
         WHERE p.library_id = ?1
         ORDER BY r.data_block_id LIMIT ?3",
        params![library_id, user_id, limit],
        |r| r.get(0),
    )?;
    Ok((photos, blocks))
}

/// A grant a member holds in their own name, for something of a library's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnGrant {
    pub id: CustomUUID,
    pub grant: Grant,
    /// The library's grant of the same thing, if it has one.
    pub shared: Option<Grant>,
}

/// What `user_id` still holds in their own name of this library's: up to
/// `limit` grants, passing over the first `skip`. `group_key` is where they
/// should be.
pub fn own_grants(
    conn: &rusqlite::Connection,
    held: Held,
    library_id: &CustomUUID,
    user_id: i32,
    group_key: &KeyId,
    limit: u32,
    skip: u32,
) -> Result<Vec<OwnGrant>, DatabaseError> {
    let (table, column) = held.table();
    let of_library = match held {
        Held::PhotoMetadata => "SELECT id FROM photos WHERE library_id = ?1",
        Held::Blob => {
            "SELECT r.data_block_id FROM photo_resources r
             JOIN photos p ON p.id = r.photo_id WHERE p.library_id = ?1"
        }
        Held::LibraryKey => "SELECT ?1",
    };
    collect_query(
        conn,
        &format!(
            "SELECT a.{column}, a.grant,
                    (SELECT s.grant FROM {table} s
                     WHERE s.{column} = a.{column} AND s.recipient_key_id = ?3)
             FROM {table} a
             JOIN user_keys k ON k.key_id = a.recipient_key_id
             WHERE k.user_id = ?2 AND k.purpose = 'kem' AND a.{column} IN ({of_library})
             ORDER BY a.{column}, k.generation LIMIT ?4 OFFSET ?5"
        ),
        params![library_id, user_id, group_key, limit, skip],
        |r| {
            Ok(OwnGrant {
                id: r.get(0)?,
                grant: r.get(1)?,
                shared: r.get(2)?,
            })
        },
    )
}

// --- Backfill queries (sidecar sync worker) ---

/// Per-user view-change signals: which libraries changed for this user,
/// and at what height. Consumed by the sync worker's membership-diff
/// pre-phase; a height above the sidecar's stored value triggers a
/// targeted re-backfill.
pub fn read_view_changes(
    conn: &rusqlite::Connection,
    user_id: i32,
) -> Result<Vec<(CustomUUID, i64)>, DatabaseError> {
    collect_query(
        conn,
        "SELECT library_id, changed_at_height FROM photo_view_changes WHERE user_id = ?1",
        params![user_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
}

/// Paged library backfill for a joined member: live photos of the library
/// the user holds a metadata wrap for, in `ChangeRow` shape so the
/// sidecar's ordinary batch apply consumes it unchanged. Keyset-paged by
/// photo id; `changed_at_height` carries 0 (the backfill is outside the
/// height cursor — concurrent genuine changes arrive via photo_changes).
pub fn library_photos_for_member(
    conn: &rusqlite::Connection,
    library_id: &CustomUUID,
    user_id: i32,
    after_photo_id: Option<&CustomUUID>,
    limit: u32,
) -> Result<Vec<super::photos::ChangeRow>, DatabaseError> {
    let after = after_photo_id.map(|id| id.to_string()).unwrap_or_default();
    let mut stmt = conn
        .prepare(&format!(
            "SELECT p.id, 0,
                    p.id, p.library_id, p.uploaded_by, p.encrypted_metadata,
                    p.metadata_nonce, p.deleted_at, p.deleted_by,
                    (SELECT a.grant FROM photo_metadata_access a
                     WHERE a.photo_id = p.id AND a.recipient_key_id IN {}
                     LIMIT 1) AS metadata_grant
             FROM photos p
             WHERE p.library_id = ?1 AND p.id > ?3
               AND p.deleted_at IS NULL
               AND metadata_grant IS NOT NULL
             ORDER BY p.id ASC LIMIT ?4",
            user_keys::openable_by("?2")
        ))
        .map_err(|e| {
            tracing::error!("library_photos_for_member prepare: {e}");
            DatabaseError::classified(&e, DatabaseError::RecallError)
        })?;
    let rows = stmt
        .query_map(
            params![library_id, user_id, after, limit],
            super::photos::map_change_row,
        )
        .map_err(|e| {
            tracing::error!("library_photos_for_member: {e}");
            DatabaseError::classified(&e, DatabaseError::RecallError)
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            tracing::error!("library_photos_for_member collect: {e}");
            DatabaseError::classified(&e, DatabaseError::RecallError)
        })?;
    Ok(rows)
}

// --- Private helpers ---

fn read_error(e: StorageError) -> DatabaseError {
    tracing::error!("library group key: {e}");
    DatabaseError::of_storage(e, DatabaseError::RecallError)
}

fn write_error(e: StorageError) -> DatabaseError {
    tracing::error!("library group key: {e}");
    DatabaseError::of_storage(e, DatabaseError::InsertError)
}

fn is_unique_violation(e: &rusqlite::Error) -> bool {
    matches!(
        e,
        rusqlite::Error::SqliteFailure(err, _)
            if err.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
                || err.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY
    )
}

fn exists_query(
    conn: &rusqlite::Connection,
    sql: &str,
    a: impl rusqlite::ToSql,
    b: impl rusqlite::ToSql,
) -> Result<bool, DatabaseError> {
    conn.query_row(sql, params![a, b], |_| Ok(()))
        .optional()
        .map(|r| r.is_some())
        .map_err(|e| {
            tracing::error!("exists query failed: {e}");
            DatabaseError::classified(&e, DatabaseError::RecallError)
        })
}

fn collect_query<T>(
    conn: &rusqlite::Connection,
    sql: &str,
    params: impl rusqlite::Params,
    map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>, DatabaseError> {
    let mut stmt = conn.prepare(sql).map_err(|e| {
        tracing::error!("collect prepare: {e}");
        DatabaseError::classified(&e, DatabaseError::RecallError)
    })?;
    let rows = stmt
        .query_map(params, map)
        .map_err(|e| {
            tracing::error!("collect query: {e}");
            DatabaseError::classified(&e, DatabaseError::RecallError)
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            tracing::error!("collect rows: {e}");
            DatabaseError::classified(&e, DatabaseError::RecallError)
        })?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envelopes::tests::test_grant;
    use hopnet_projection::user_keys::test_support;

    fn fixture() -> rusqlite::Connection {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE users (user_id INTEGER PRIMARY KEY, x25519_pubkey BLOB);
             CREATE TABLE consensus_meta (key TEXT PRIMARY KEY, value BLOB);",
        )
        .unwrap();
        test_support::create_table(&conn);
        hopnet_storage::store::CHAIN.install(&conn).unwrap();
        super::super::CHAIN.install(&conn).unwrap();
        for uid in 1..=3 {
            conn.execute(
                "INSERT INTO users (user_id, x25519_pubkey) VALUES (?1, ?2)",
                params![uid, vec![uid as u8; 32]],
            )
            .unwrap();
            test_support::add_kem_key(&conn, uid, 0, &test_support::test_kem_key(uid));
        }
        conn
    }

    fn add_library(conn: &rusqlite::Connection, id: &str) {
        conn.execute(
            "INSERT INTO shared_libraries (id, encrypted_name, name_nonce)
             VALUES (?1, x'00', x'00')",
            [id],
        )
        .unwrap();
    }

    fn add_photo(conn: &rusqlite::Connection, id: &str, lib: &str, deleted: bool) {
        conn.execute(
            "INSERT INTO photos (id, library_id, uploaded_by, encrypted_metadata, metadata_nonce, deleted_at)
             VALUES (?1, ?2, 1, x'00', x'00', ?3)",
            params![id, lib, deleted.then_some("2026-01-01T00:00:00Z")],
        )
        .unwrap();
    }

    fn add_resource(conn: &rusqlite::Connection, photo: &str, block: &str) {
        conn.execute(
            "INSERT INTO data_blocks (id, file_hash, fragment_count, added_bytes, file_size)
             VALUES (?1, x'00', 1, 0, 10)",
            [block],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO photo_resources (photo_id, resource_type, data_block_id)
             VALUES (?1, 0, ?2)",
            params![photo, block],
        )
        .unwrap();
    }

    fn add_meta_access(conn: &rusqlite::Connection, photo: &str, user: i32) {
        conn.execute(
            "INSERT INTO photo_metadata_access (photo_id, recipient_key_id, grant)
             VALUES (?1, ?2, ?3)",
            params![
                photo,
                test_support::test_kem_key(user).key_id(),
                test_grant(user, 0, 0)
            ],
        )
        .unwrap();
    }

    const LIB: &str = "00000000-0000-0000-0000-0000000000a1";
    const P1: &str = "00000000-0000-0000-0000-0000000000b1";
    const P2: &str = "00000000-0000-0000-0000-0000000000b2";

    // Should: include members and pending invitees, with their pubkeys,
    // in the assertion set; exclude everyone else.
    // Impact: this set IS the convergence target — an over-broad set
    // grants access to strangers, an under-broad one starves invitees.
    #[test]
    fn assertion_targets_are_members_union_invitees() {
        let conn = fixture();
        add_library(&conn, LIB);
        let lib: CustomUUID = LIB.parse().unwrap();
        conn.execute(
            "INSERT INTO shared_library_members (library_id, user_id) VALUES (?1, 1)",
            params![lib],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO shared_library_invites
               (library_id, user_id, invited_by, operation_id, grant)
             VALUES (?1, 2, 1, 'op', x'00')",
            params![lib],
        )
        .unwrap();

        let targets = assertion_targets(&conn, &lib).unwrap();
        assert_eq!(
            targets,
            vec![
                (1, test_support::test_kem_key(1)),
                (2, test_support::test_kem_key(2))
            ],
            "member + invitee, their newest keys, user 3 excluded"
        );
    }

    // Should: seal new grants to a target's newest key.
    #[test]
    fn assertion_targets_have_the_newest_key() {
        let conn = fixture();
        add_library(&conn, LIB);
        let lib: CustomUUID = LIB.parse().unwrap();
        conn.execute(
            "INSERT INTO shared_library_members (library_id, user_id) VALUES (?1, 2)",
            params![lib],
        )
        .unwrap();
        let newest = test_support::test_kem_key(9);
        test_support::add_kem_key(&conn, 2, 1, &newest);
        assert_eq!(assertion_targets(&conn, &lib).unwrap(), [(2, newest)]);
    }

    // Impact: what this misses stays in the member's own name, and is lost to
    // the library's later members.
    // Should: list a member's own grants of the library's photos and blobs,
    // the trash included, each with the library's grant if there is one.
    // Should not: list other members' grants, or those of other libraries.
    #[test]
    fn own_grants_are_the_members_and_the_librarys() {
        let conn = fixture();
        let other = "00000000-0000-0000-0000-0000000000a2";
        let elsewhere = "00000000-0000-0000-0000-0000000000b3";
        add_library(&conn, LIB);
        add_library(&conn, other);
        let lib: CustomUUID = LIB.parse().unwrap();
        add_photo(&conn, P1, LIB, false);
        add_photo(&conn, P2, LIB, true);
        add_photo(&conn, elsewhere, other, false);
        let group = test_support::test_kem_key(0xA0).key_id();
        for (photo, user) in [(P1, 1), (P1, 2), (P2, 1), (elsewhere, 1), (P2, 0xA0)] {
            add_meta_access(&conn, photo, user);
        }

        let list =
            |held, limit, skip| own_grants(&conn, held, &lib, 1, &group, limit, skip).unwrap();
        let own = |photo: &str, shared| OwnGrant {
            id: photo.parse().unwrap(),
            grant: test_grant(1, 0, 0),
            shared,
        };
        let expected = [own(P1, None), own(P2, Some(test_grant(0xA0, 0, 0)))];
        assert_eq!(list(Held::PhotoMetadata, 10, 0), expected);
        assert_eq!(list(Held::PhotoMetadata, 1, 1), expected[1..]);
        assert_eq!(list(Held::Blob, 10, 0), []);
        assert_eq!(list(Held::LibraryKey, 10, 0), []);
    }

    // Should: report users holding access rows who are neither member nor
    // invitee, with the exact rows to revoke.
    // Impact: the revoke half of convergence — a member or invitee
    // appearing here would be stealth-revoked by their own peers' workers.
    #[test]
    fn stale_access_users_excludes_members_and_invitees() {
        let conn = fixture();
        add_library(&conn, LIB);
        let lib: CustomUUID = LIB.parse().unwrap();
        add_photo(&conn, P1, LIB, false);
        add_resource(&conn, P1, "00000000-0000-0000-0000-0000000000e1");
        conn.execute(
            "INSERT INTO shared_library_members (library_id, user_id) VALUES (?1, 1)",
            params![lib],
        )
        .unwrap();
        add_meta_access(&conn, P1, 1); // member — must not appear
        add_meta_access(&conn, P1, 3); // kicked user — stale
        let kicked = test_support::test_kem_key(3).key_id();
        conn.execute(
            "INSERT INTO blob_access (blob_id, recipient_key_id, grant) VALUES (?1, ?2, x'00')",
            params![
                "00000000-0000-0000-0000-0000000000e1"
                    .parse::<CustomUUID>()
                    .unwrap(),
                kicked
            ],
        )
        .unwrap();

        assert_eq!(stale_access_users(&conn, &lib).unwrap(), vec![3]);
        let (photos, blocks) = stale_access_rows(&conn, &lib, 3, 500).unwrap();
        assert_eq!(photos, vec![P1.parse::<CustomUUID>().unwrap()]);
        assert_eq!(
            blocks,
            vec![
                "00000000-0000-0000-0000-0000000000e1"
                    .parse::<CustomUUID>()
                    .unwrap()
            ]
        );
    }

    // Should: page the member backfill by photo id and only return photos
    // the user holds a wrap for.
    // Impact: this is the join-time rematerialization source — the sidecar
    // hydrates a library from it without touching the photo_changes cursor.
    #[test]
    fn library_backfill_pages_and_requires_wrap() {
        let conn = fixture();
        add_library(&conn, LIB);
        let lib: CustomUUID = LIB.parse().unwrap();
        add_photo(&conn, P1, LIB, false);
        add_photo(&conn, P2, LIB, false);
        add_meta_access(&conn, P1, 2);
        add_meta_access(&conn, P2, 2);
        add_photo(&conn, "00000000-0000-0000-0000-0000000000b3", LIB, false); // no wrap yet

        let page1 = library_photos_for_member(&conn, &lib, 2, None, 1).unwrap();
        assert_eq!(page1.len(), 1);
        assert_eq!(page1[0].photo_id, P1.parse::<CustomUUID>().unwrap());
        let page2 =
            library_photos_for_member(&conn, &lib, 2, Some(&page1[0].photo_id), 500).unwrap();
        assert_eq!(page2.len(), 1, "unwrapped photo must be absent");
        assert_eq!(page2[0].photo_id, P2.parse::<CustomUUID>().unwrap());
    }

    // Should: report the latest view-change height per library and allow
    // the remove path to clear it.
    #[test]
    fn view_change_upsert_read_delete_round_trip() {
        let conn = fixture();
        add_library(&conn, LIB);
        let lib: CustomUUID = LIB.parse().unwrap();
        conn.execute(
            "INSERT INTO consensus_meta (key, value) VALUES ('height', ?1)",
            params![7i64.to_le_bytes().to_vec()],
        )
        .ok(); // height source varies; fall back to manual insert below
        let tx = conn.unchecked_transaction().unwrap();
        // Bypass current_height coupling: insert directly at a known height.
        tx.execute(
            "INSERT OR REPLACE INTO photo_view_changes (user_id, library_id, changed_at_height)
             VALUES (2, ?1, 41)",
            params![lib],
        )
        .unwrap();
        tx.commit().unwrap();
        assert_eq!(
            read_view_changes(&conn, 2).unwrap(),
            vec![(lib.clone(), 41)]
        );
        let tx = conn.unchecked_transaction().unwrap();
        delete_view_change(&tx, 2, &lib).unwrap();
        tx.commit().unwrap();
        assert!(read_view_changes(&conn, 2).unwrap().is_empty());
    }

    // Should: gate a handover on the photo being in the library, trash or not.
    #[test]
    fn grant_validation_helpers() {
        let conn = fixture();
        add_library(&conn, LIB);
        add_library(&conn, "00000000-0000-0000-0000-0000000000a2");
        let lib: CustomUUID = LIB.parse().unwrap();
        let other: CustomUUID = "00000000-0000-0000-0000-0000000000a2".parse().unwrap();
        add_photo(&conn, P1, LIB, false);
        add_photo(&conn, P2, LIB, true);
        add_resource(&conn, P1, "00000000-0000-0000-0000-0000000000e1");
        let p1: CustomUUID = P1.parse().unwrap();
        let p2: CustomUUID = P2.parse().unwrap();
        let blk: CustomUUID = "00000000-0000-0000-0000-0000000000e1".parse().unwrap();

        assert!(photo_in_library(&conn, &p1, &lib).unwrap());
        assert!(photo_in_library(&conn, &p2, &lib).unwrap(), "in the trash");
        assert!(
            !photo_in_library(&conn, &p1, &other).unwrap(),
            "wrong library"
        );
        assert!(block_in_library(&conn, &blk, &lib).unwrap());
        assert!(!block_in_library(&conn, &blk, &other).unwrap());
    }
}
