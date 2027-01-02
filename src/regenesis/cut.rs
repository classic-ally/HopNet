//! Who an upgrade would cut off (RFC-028 §Suite Floor).
//!
//! A release that retires an encryption suite says so (`hopnet --suites`), and
//! each node attests what its staged version says. `regenesis_start` refuses
//! such a target until the transaction names exactly who is affected, signed by
//! the owner of the node that submits it.
//!
//! Every input is replicated, so all validators compute the same list. It can't
//! grow once the start is decided: nothing new is admitted, and new users have
//! hybrid keys.

use std::collections::BTreeMap;

use hopnet_crypto::{GroupKind, KemSuite, PublicKeyBundle, SuiteFloors};
use hopnet_projection::{rekey, user_keys};
use hopnet_storage::groups;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::db::DatabaseError;
use crate::db::versions::read_mesh_versions;

/// What can hold a key that data is sealed to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AffectedKind {
    User,
    Mesh,
    PhotoLibrary,
}

/// Someone, or a group, that an upgrade would cut off.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Affected {
    pub kind: AffectedKind,
    /// User or library id; empty for the mesh.
    pub id: String,
}

/// The keys of one user or group.
pub(crate) struct KeyHolder {
    pub who: Affected,
    pub username: Option<String>,
    /// Newest first, never empty.
    pub keys: Vec<PublicKeyBundle>,
    /// Whether anything new is sealed to the newest.
    pub in_use: bool,
}

/// Every user and group with a key, in the order of [`Affected`].
pub(crate) fn key_holders(conn: &Connection) -> Result<Vec<KeyHolder>, DatabaseError> {
    let recall = |e: rusqlite::Error| DatabaseError::classified(&e, DatabaseError::RecallError);
    let users: Vec<(i32, String)> = conn
        .prepare("SELECT user_id, username FROM users")
        .and_then(|mut stmt| {
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect()
        })
        .map_err(recall)?;
    let mut holders = Vec::new();
    for (user_id, username) in users {
        let keys = user_keys::kem_keys(conn, user_id)?;
        holders.push(KeyHolder {
            who: Affected {
                kind: AffectedKind::User,
                id: user_id.to_string(),
            },
            username: Some(username),
            in_use: keys.first().is_some_and(|key| key.live),
            keys: keys.into_iter().map(|key| key.public_key).collect(),
        });
    }

    let mut groups: BTreeMap<Affected, Vec<groups::GroupKey>> = BTreeMap::new();
    for key in
        groups::keys(conn).map_err(|e| DatabaseError::of_storage(e, DatabaseError::RecallError))?
    {
        let kind = match key.group.kind {
            GroupKind::Mesh => AffectedKind::Mesh,
            GroupKind::PhotoLibrary => AffectedKind::PhotoLibrary,
        };
        let id = key.group.id.clone();
        groups.entry(Affected { kind, id }).or_default().push(key);
    }
    for (who, mut keys) in groups {
        keys.sort_by_key(|key| std::cmp::Reverse(key.generation));
        holders.push(KeyHolder {
            who,
            username: None,
            in_use: keys.first().is_some_and(|key| key.retired_height.is_none()),
            keys: keys.into_iter().map(|key| key.public_key).collect(),
        });
    }
    holders.retain(|holder| !holder.keys.is_empty());
    holders.sort_by(|a, b| a.who.cmp(&b.who));
    Ok(holders)
}

/// Who loses something when a mesh on `current` moves to a release with the
/// floors `targets`. Several, if validators disagree: then the strictest count.
///
/// - The write floor: whose newest key nothing could be sealed to any more.
/// - The read floor: who has something sealed to a key that would stop opening
///   it.
///
/// What `current` already retired is not a loss.
pub fn affected(
    conn: &Connection,
    current: &SuiteFloors,
    targets: &[SuiteFloors],
) -> Result<Vec<Affected>, DatabaseError> {
    let retires = |works: fn(&SuiteFloors, KemSuite) -> bool, key: &PublicKeyBundle| {
        key.suite()
            .kem()
            .is_some_and(|kem| works(current, kem) && targets.iter().any(|t| !works(t, kem)))
    };
    let mut affected = Vec::new();
    for holder in key_holders(conn)? {
        let mut loses = holder.in_use && retires(SuiteFloors::writes, &holder.keys[0]);
        for key in &holder.keys {
            if loses {
                break;
            }
            if retires(SuiteFloors::reads, key) {
                loses = holds_anything(conn, key)?;
            }
        }
        if loses {
            affected.push(holder.who);
        }
    }
    Ok(affected)
}

fn holds_anything(conn: &Connection, key: &PublicKeyBundle) -> Result<bool, DatabaseError> {
    for holder in rekey::holders() {
        if holder.count(conn, &key.key_id())? > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The floors of version `target`, as the seated validators report them, once
/// all of them have it (running counts as staged). Empty if it is what they
/// run.
///
/// The precondition of a start (RFC-019): a mesh cannot decide an upgrade it
/// visibly cannot complete, nor one whose effect nobody knows.
pub fn target_floors(conn: &Connection, target: u32) -> Result<Vec<SuiteFloors>, DatabaseError> {
    let height = crate::db::consensus::get_current_consensus_height(conn)?;
    let seated = hopnet_consensus::validators::get_validators(conn, height)
        .map_err(|_| DatabaseError::RecallError)?;
    let versions: BTreeMap<i32, _> = read_mesh_versions(conn)?
        .into_iter()
        .map(|v| (v.node_id, (v.running_code, v.staged)))
        .collect();
    let mut floors = Vec::new();
    for validator in &seated {
        let (running, staged) = versions
            .get(&validator.node_id)
            .copied()
            .unwrap_or((None, None));
        if running == Some(target) {
            continue;
        }
        let Some(staged) = staged.filter(|staged| staged.code == target) else {
            tracing::warn!(
                "regenesis_start refused: seated validator {} has not staged target {target}",
                validator.node_id,
            );
            return Err(DatabaseError::ProcessingError);
        };
        match staged.suites {
            Some(suites) => floors.push(suites),
            None if running.is_none_or(|running| target > running) => {
                tracing::warn!(
                    "regenesis_start refused: seated validator {} doesn't say which suites \
                     target {target} works with",
                    validator.node_id,
                );
                return Err(DatabaseError::ProcessingError);
            }
            None => {}
        }
    }
    Ok(floors)
}
