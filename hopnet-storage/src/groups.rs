//! Group keys (RFC-028 §Wraps and Recipients): key pairs whose private half
//! is granted to each member, so that one blob grant reaches all of them.
//! The mesh key is one group; each shared photo library is another.
//!
//! - A group has generations. Senders seal to the newest; a member who is
//!   removed never gets the next one.
//! - `group_key_access` holds one grant of a generation's private key per
//!   member key. Rows are replicated and written only by handlers.

use hopnet_common::height::height_to_db;
use hopnet_crypto::{Custody, Grant, GroupCustody, GroupKind, KeyId, PublicKeyBundle};
use rusqlite::{params, Connection, OptionalExtension};

use crate::error::StorageError;
use crate::store::db_err;
use crate::types::GroupGrant;

/// `group_keys.kind`.
fn kind_name(kind: GroupKind) -> &'static str {
    match kind {
        GroupKind::Mesh => "mesh",
        GroupKind::PhotoLibrary => "photo_library",
    }
}

fn kind_at(row: &rusqlite::Row<'_>, at: usize) -> rusqlite::Result<GroupKind> {
    match row.get_ref(at)?.as_str()? {
        "mesh" => Ok(GroupKind::Mesh),
        "photo_library" => Ok(GroupKind::PhotoLibrary),
        _ => Err(rusqlite::Error::InvalidQuery),
    }
}

/// A group: what it is for, and which one (`""` for the mesh).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GroupRef {
    pub kind: GroupKind,
    pub id: String,
}

impl GroupRef {
    pub fn mesh() -> Self {
        GroupRef {
            kind: GroupKind::Mesh,
            id: String::new(),
        }
    }

    /// The members of one shared photo library.
    pub fn photo_library(library_id: &hopnet_common::CustomUUID) -> Self {
        GroupRef {
            kind: GroupKind::PhotoLibrary,
            id: library_id.to_string(),
        }
    }
}

/// One generation of a group's key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupKey {
    pub group: GroupRef,
    pub generation: u32,
    pub public_key: PublicKeyBundle,
    pub retired_height: Option<u64>,
}

const COLUMNS: &str = "kind, group_id, generation, public_key, retired_height";

fn group_key_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<GroupKey> {
    Ok(GroupKey {
        group: GroupRef {
            kind: kind_at(row, 0)?,
            id: row.get(1)?,
        },
        generation: row.get(2)?,
        public_key: row.get(3)?,
        retired_height: row
            .get::<_, Option<i64>>(4)?
            .map(hopnet_common::height::height_from_db),
    })
}

/// Record a new generation of a group's key.
pub fn insert_key(
    conn: &Connection,
    group: &GroupRef,
    generation: u32,
    public_key: &PublicKeyBundle,
    height: u64,
) -> Result<(), StorageError> {
    conn.execute(
        "INSERT INTO group_keys (key_id, kind, group_id, generation, public_key, created_height)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            public_key.key_id(),
            kind_name(group.kind),
            group.id,
            generation,
            public_key,
            height_to_db(height)
        ],
    )
    .map(|_| ())
    .map_err(db_err("insert group key"))
}

/// Grant a group key to a member, replacing any grant to the same key.
pub fn insert_grant(conn: &Connection, grant: &GroupGrant) -> Result<(), StorageError> {
    conn.execute(
        "INSERT OR REPLACE INTO group_key_access (group_key_id, recipient_key_id, grant)
         VALUES (?1, ?2, ?3)",
        params![grant.group_key, grant.grant.recipient(), grant.grant],
    )
    .map(|_| ())
    .map_err(db_err("insert group grant"))
}

/// The newest generation of a group's key: the one to seal to.
pub fn newest_key(conn: &Connection, group: &GroupRef) -> Result<Option<GroupKey>, StorageError> {
    conn.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM group_keys
         WHERE kind = ?1 AND group_id = ?2 ORDER BY generation DESC LIMIT 1"
    ))
    .and_then(|mut stmt| {
        stmt.query_row(params![kind_name(group.kind), group.id], group_key_row)
            .optional()
    })
    .map_err(db_err("newest group key"))
}

/// Every key of every group, retired ones too.
pub fn keys(conn: &Connection) -> Result<Vec<GroupKey>, StorageError> {
    conn.prepare_cached(&format!("SELECT {COLUMNS} FROM group_keys"))
        .and_then(|mut stmt| stmt.query_map([], group_key_row)?.collect())
        .map_err(db_err("list group keys"))
}

/// The group key `id` names.
pub fn key(conn: &Connection, id: &KeyId) -> Result<Option<GroupKey>, StorageError> {
    conn.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM group_keys WHERE key_id = ?1"
    ))
    .and_then(|mut stmt| stmt.query_row([id], group_key_row).optional())
    .map_err(db_err("group key"))
}

/// The grant of `group_key` to the first of `recipients` that has one.
pub fn grant_to(
    conn: &Connection,
    group_key: &KeyId,
    recipients: &[KeyId],
) -> Result<Option<Grant>, StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT grant FROM group_key_access WHERE group_key_id = ?1 AND recipient_key_id = ?2",
        )
        .map_err(db_err("group grant"))?;
    for recipient in recipients {
        let grant = stmt
            .query_row([group_key, recipient], |r| r.get(0))
            .optional()
            .map_err(db_err("group grant"))?;
        if grant.is_some() {
            return Ok(grant);
        }
    }
    Ok(None)
}

/// The group keys granted to `recipient`, with their grants.
pub fn grants_to(
    conn: &Connection,
    recipient: &KeyId,
) -> Result<Vec<(GroupKey, Grant)>, StorageError> {
    conn.prepare_cached(
        "SELECT k.kind, k.group_id, k.generation, k.public_key, k.retired_height, a.grant
         FROM group_key_access a JOIN group_keys k ON k.key_id = a.group_key_id
         WHERE a.recipient_key_id = ?1 ORDER BY a.rowid",
    )
    .and_then(|mut stmt| {
        stmt.query_map([recipient], |r| Ok((group_key_row(r)?, r.get(5)?)))?
            .collect()
    })
    .map_err(db_err("group grants"))
}

/// Take back the grant of `group_key` to `recipient`.
pub fn remove_grant(
    conn: &Connection,
    group_key: &KeyId,
    recipient: &KeyId,
) -> Result<(), StorageError> {
    conn.execute(
        "DELETE FROM group_key_access WHERE group_key_id = ?1 AND recipient_key_id = ?2",
        [group_key, recipient],
    )
    .map(|_| ())
    .map_err(db_err("remove group grant"))
}

/// Retire every generation of a group's key: someone who holds them has left.
/// What is sealed to them stays readable, but nothing should be sealed to
/// them any more, and the group needs a new generation.
pub fn retire_keys(conn: &Connection, group: &GroupRef, height: u64) -> Result<(), StorageError> {
    conn.execute(
        "UPDATE group_keys SET retired_height = ?3
         WHERE kind = ?1 AND group_id = ?2 AND retired_height IS NULL",
        params![kind_name(group.kind), group.id, height_to_db(height)],
    )
    .map(|_| ())
    .map_err(db_err("retire group keys"))
}

/// Take back every generation of a group's key from the holder of
/// `recipients`.
pub fn remove_member(
    conn: &Connection,
    group: &GroupRef,
    recipients: &[KeyId],
) -> Result<(), StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "DELETE FROM group_key_access WHERE recipient_key_id = ?3 AND group_key_id IN
               (SELECT key_id FROM group_keys WHERE kind = ?1 AND group_id = ?2)",
        )
        .map_err(db_err("remove group member"))?;
    for recipient in recipients {
        stmt.execute(params![kind_name(group.kind), group.id, recipient])
            .map_err(db_err("remove group member"))?;
    }
    Ok(())
}

/// The ids of the group keys granted to any of `recipients`.
pub fn granted_ids(conn: &Connection, recipients: &[KeyId]) -> Result<Vec<KeyId>, StorageError> {
    let mut stmt = conn
        .prepare_cached("SELECT group_key_id FROM group_key_access WHERE recipient_key_id = ?1")
        .map_err(db_err("granted group ids"))?;
    let mut ids = Vec::new();
    for recipient in recipients {
        let rows = stmt
            .query_map([recipient], |r| r.get(0))
            .and_then(Iterator::collect::<Result<Vec<KeyId>, _>>)
            .map_err(db_err("granted group ids"))?;
        ids.extend(rows);
    }
    Ok(ids)
}

/// Every group key granted to one of `member`'s keys, opened. A grant that
/// does not open is left out: it is another grant's loss, not this one's.
pub fn open_granted(
    conn: &Connection,
    member: &dyn Custody,
) -> Result<Vec<GroupCustody>, StorageError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT k.kind, k.public_key, a.grant FROM group_key_access a
             JOIN group_keys k ON k.key_id = a.group_key_id
             WHERE a.recipient_key_id = ?1",
        )
        .map_err(db_err("granted groups"))?;
    let mut groups = Vec::new();
    for recipient in member.key_ids() {
        let rows: Vec<(GroupKind, PublicKeyBundle, Grant)> = stmt
            .query_map([recipient], |r| Ok((kind_at(r, 0)?, r.get(1)?, r.get(2)?)))
            .and_then(Iterator::collect)
            .map_err(db_err("granted groups"))?;
        for (kind, public_key, grant) in rows {
            match GroupCustody::open(kind, member, &grant, &public_key) {
                Ok(group) => groups.push(group),
                Err(e) => tracing::debug!(
                    "group key {:?} granted to {recipient:?} does not open: {e}",
                    public_key.key_id()
                ),
            }
        }
    }
    Ok(groups)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hopnet_crypto::UserCustody;

    fn conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        crate::store::CHAIN.install(&conn).unwrap();
        conn
    }

    // Impact: a user's sessions read everything a group shares through the
    // keys this returns.
    // Should: open every generation granted to any of the member's keys, and
    // name the newest as the one to seal to.
    // Should not: open a generation granted only to someone else, or fail
    // over a grant that does not open.
    #[test]
    fn a_member_opens_the_generations_granted_to_them() {
        let conn = conn();
        let (alice, bob) = (UserCustody::generate(), UserCustody::generate());
        let library = GroupRef {
            kind: GroupKind::PhotoLibrary,
            id: "lib".into(),
        };
        let generations: Vec<GroupCustody> = (0..3)
            .map(|generation| {
                let group = GroupCustody::generate(library.kind, hopnet_crypto::KemSuite::X25519V1);
                insert_key(&conn, &library, generation, &group.public_key(), 4).unwrap();
                let grant = GroupGrant {
                    group_key: group.public_key().key_id(),
                    grant: group.grant_to(&alice.kem_key()).unwrap(),
                };
                insert_grant(&conn, &grant).unwrap();
                group
            })
            .collect();
        let id = |i: usize| generations[i].public_key().key_id();
        // Bob got generation 0 only; his grant of generation 1 is Alice's
        // relabelled, which he cannot open.
        let to_bob = generations[0].grant_to(&bob.kem_key()).unwrap();
        for i in [0, 1] {
            let grant = GroupGrant {
                group_key: id(i),
                grant: to_bob.clone(),
            };
            insert_grant(&conn, &grant).unwrap();
        }

        let opened = |member: &UserCustody| {
            let mut ids: Vec<KeyId> = open_granted(&conn, member)
                .unwrap()
                .iter()
                .map(|g| g.public_key().key_id())
                .collect();
            ids.sort_by_key(|k| (0..3).position(|i| id(i) == *k));
            ids
        };
        assert_eq!(opened(&alice), [id(0), id(1), id(2)]);
        assert_eq!(opened(&bob), [id(0)]);

        let newest = newest_key(&conn, &library).unwrap().unwrap();
        assert_eq!((newest.generation, newest.public_key.key_id()), (2, id(2)));
        assert_eq!(key(&conn, &id(1)).unwrap().unwrap().group, library);
        assert_eq!(newest_key(&conn, &GroupRef::mesh()).unwrap(), None);
        let held = grant_to(&conn, &id(0), &[alice.kem_key().key_id()]).unwrap();
        assert_eq!(held.unwrap().recipient(), alice.kem_key().key_id());
        assert_eq!(
            grant_to(&conn, &id(2), &[bob.kem_key().key_id()]).unwrap(),
            None
        );
    }
}
