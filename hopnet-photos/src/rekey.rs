//! Photos' grants, for re-wrapping: each photo's metadata key, each library's
//! key, and the library key an invite carries. The blobs' grants are
//! storage's.

use hopnet_common::CustomUUID;
use hopnet_crypto::{Grant, KeyId, WrapDomain};
use hopnet_projection::rekey::{GrantHolder, HeldGrant};
use hopnet_projection::{DatabaseError, HandlerResult, user_keys};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

pub const GRANT_HOLDERS: &[&str] = &["photo_metadata", "photo_library", "photo_library_invite"];

fn recall(e: rusqlite::Error) -> DatabaseError {
    tracing::error!("photos grants: {e}");
    DatabaseError::classified(&e, DatabaseError::RecallError)
}

fn update(e: rusqlite::Error) -> DatabaseError {
    tracing::error!("photos grants: {e}");
    DatabaseError::classified(&e, DatabaseError::ProcessingError)
}

fn uuid(row: &[u8]) -> Result<CustomUUID, DatabaseError> {
    <[u8; 16]>::try_from(row)
        .map(CustomUUID::from_fixed_bytes)
        .map_err(|_| DatabaseError::InvalidPayload)
}

/// A page of a query over `(id, grant)`, whose id both names the row and
/// binds the grant.
fn page(
    conn: &Connection,
    sql: &str,
    params: &[&dyn rusqlite::ToSql],
    domain: WrapDomain,
) -> Result<Vec<HeldGrant>, DatabaseError> {
    conn.prepare_cached(sql)
        .and_then(|mut stmt| {
            stmt.query_map(params, |r| {
                let id: CustomUUID = r.get(0)?;
                Ok(HeldGrant {
                    row: id.as_bytes().to_vec(),
                    id: *id.as_bytes(),
                    grant: r.get(1)?,
                    domain,
                })
            })?
            .collect()
        })
        .map_err(recall)
}

/// A table of `(id, recipient_key_id, grant)`.
struct ByRecipient {
    name: &'static str,
    table: &'static str,
    id: &'static str,
    domain: WrapDomain,
}

impl GrantHolder for ByRecipient {
    fn name(&self) -> &'static str {
        self.name
    }

    fn list(
        &self,
        conn: &Connection,
        from: &KeyId,
        limit: u32,
        skip: u32,
    ) -> Result<Vec<HeldGrant>, DatabaseError> {
        let sql = format!(
            "SELECT {}, grant FROM {} WHERE recipient_key_id = ?1 ORDER BY rowid LIMIT ?2 OFFSET ?3",
            self.id, self.table
        );
        page(conn, &sql, params![from, limit, skip], self.domain)
    }

    fn get(
        &self,
        conn: &Connection,
        from: &KeyId,
        row: &[u8],
    ) -> Result<Option<Grant>, DatabaseError> {
        conn.prepare_cached(&format!(
            "SELECT grant FROM {} WHERE {} = ?1 AND recipient_key_id = ?2",
            self.table, self.id
        ))
        .map_err(recall)?
        .query_row(params![uuid(row)?, from], |r| r.get(0))
        .optional()
        .map_err(recall)
    }

    fn replace(&self, tx: &Transaction, from: &KeyId, row: &[u8], grant: &Grant) -> HandlerResult {
        let id = uuid(row)?;
        tx.prepare_cached(&format!(
            "INSERT OR IGNORE INTO {} ({}, recipient_key_id, grant) VALUES (?1, ?2, ?3)",
            self.table, self.id
        ))
        .and_then(|mut stmt| stmt.execute(params![id, grant.recipient(), grant]))
        .map_err(update)?;
        tx.prepare_cached(&format!(
            "DELETE FROM {} WHERE {} = ?1 AND recipient_key_id = ?2",
            self.table, self.id
        ))
        .and_then(|mut stmt| stmt.execute(params![id, from]))
        .map_err(update)?;
        Ok(())
    }

    fn count(&self, conn: &Connection, from: &KeyId) -> Result<u64, DatabaseError> {
        conn.query_row(
            &format!(
                "SELECT COUNT(*) FROM {} WHERE recipient_key_id = ?1",
                self.table
            ),
            [from],
            |r| r.get::<_, i64>(0),
        )
        .map(|count| count.max(0) as u64)
        .map_err(recall)
    }
}

/// `shared_library_invites`: one row per library and invitee, whose grant is
/// replaced in place. Rows are named by the library's id.
struct Invites;

impl Invites {
    /// The invites of whoever `from` belongs to that are sealed to it.
    fn sealed_to(&self, conn: &Connection, from: &KeyId) -> Result<Vec<HeldGrant>, DatabaseError> {
        let Some((user_id, _)) = user_keys::kem_key_owner(conn, from)? else {
            return Ok(Vec::new());
        };
        let mut invites = page(
            conn,
            "SELECT library_id, grant FROM shared_library_invites WHERE user_id = ?1
             ORDER BY library_id",
            params![user_id],
            WrapDomain::PHOTO_LIBRARY,
        )?;
        invites.retain(|invite| invite.grant.recipient() == *from);
        Ok(invites)
    }
}

impl GrantHolder for Invites {
    fn name(&self) -> &'static str {
        "photo_library_invite"
    }

    fn list(
        &self,
        conn: &Connection,
        from: &KeyId,
        limit: u32,
        skip: u32,
    ) -> Result<Vec<HeldGrant>, DatabaseError> {
        let invites = self.sealed_to(conn, from)?.into_iter();
        Ok(invites.skip(skip as usize).take(limit as usize).collect())
    }

    fn get(
        &self,
        conn: &Connection,
        from: &KeyId,
        row: &[u8],
    ) -> Result<Option<Grant>, DatabaseError> {
        let id = uuid(row)?;
        let invites = self.sealed_to(conn, from)?;
        Ok(invites
            .into_iter()
            .find(|invite| invite.id == *id.as_bytes())
            .map(|invite| invite.grant))
    }

    fn replace(&self, tx: &Transaction, from: &KeyId, row: &[u8], grant: &Grant) -> HandlerResult {
        let (user_id, _) = user_keys::kem_key_owner(tx, from)?.ok_or(DatabaseError::NotFound)?;
        tx.execute(
            "UPDATE shared_library_invites SET grant = ?1 WHERE library_id = ?2 AND user_id = ?3",
            params![grant, uuid(row)?, user_id],
        )
        .map(|_| ())
        .map_err(update)
    }

    fn count(&self, conn: &Connection, from: &KeyId) -> Result<u64, DatabaseError> {
        Ok(self.sealed_to(conn, from)?.len() as u64)
    }
}

inventory::submit! {
    &ByRecipient {
        name: "photo_metadata",
        table: "photo_metadata_access",
        id: "photo_id",
        domain: WrapDomain::PHOTO_METADATA,
    } as &dyn GrantHolder
}
inventory::submit! {
    &ByRecipient {
        name: "photo_library",
        table: "shared_library_keys",
        id: "library_id",
        domain: WrapDomain::PHOTO_LIBRARY,
    } as &dyn GrantHolder
}
inventory::submit! { &Invites as &dyn GrantHolder }
