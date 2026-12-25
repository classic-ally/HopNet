use super::*;

use crate::db::Inode;
use bincode::serde::decode_from_slice;
use either::Either;
use hopnet_comms::PeerRef;
use hopnet_consensus::validators::has_node_keys;
use rusqlite::OptionalExtension;
use tokio::io::Error;
use tokio::sync::oneshot;

pub fn get_nodes(
    db_connection: Result<r2d2::PooledConnection<SqliteConnectionManager>, r2d2::Error>,
) -> Result<Vec<Node>, DatabaseError> {
    match db_connection {
        Ok(db_lock) => {
            let mut stmt = db_lock
                .prepare("SELECT node_id, name, owner, pubkey FROM nodes")
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
            let results = stmt.query_map([], |row| {
                Ok(Node {
                    node_id: row.get(0)?,
                    name: row.get(1)?,
                    owner: row.get(2)?,
                    pubkey: row.get::<_, crate::types::PubKey>(3)?.bundle(),
                })
            });

            match results {
                Ok(users) => Ok(users
                    .collect::<Result<_, _>>()
                    .map_err(|e| DatabaseError::classified(&e, DatabaseError::ProcessingError))?),
                Err(e) => {
                    tracing::error!("Failed to execute query in get_nodes: {:?}", e);
                    Err(DatabaseError::classified(&e, DatabaseError::RecordError))
                }
            }
        }
        Err(e) => {
            tracing::error!("Failed to execute query in get_nodes: {:?}", e);
            Err(DatabaseError::LockError)
        }
    }
}

pub fn get_next_node_id(
    db_connection: Result<r2d2::PooledConnection<SqliteConnectionManager>, r2d2::Error>,
) -> Result<i32, DatabaseError> {
    match db_connection {
        Ok(db_lock) => get_next_node_id_conn(&db_lock),
        Err(_) => Err(DatabaseError::LockError),
    }
}

/// Same as `get_next_node_id` but takes an already-open `&Connection`
/// so callers managing their own connection lifecycle can avoid a second checkout.
pub fn get_next_node_id_conn(conn: &rusqlite::Connection) -> Result<i32, DatabaseError> {
    conn.query_row(
        "SELECT next_id FROM sequences WHERE name = 'nodes'",
        [],
        |row| row.get::<_, i32>(0),
    )
    .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))
}

pub fn node_exists(
    db_connection: Result<r2d2::PooledConnection<SqliteConnectionManager>, r2d2::Error>,
    node_id: i32,
) -> Result<bool, DatabaseError> {
    match db_connection {
        Ok(db_lock) => {
            let count: i32 = db_lock
                .query_row(
                    "SELECT COUNT(*) FROM nodes WHERE node_id = ?",
                    params![node_id],
                    |row| row.get(0),
                )
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;
            Ok(count > 0)
        }
        Err(_) => Err(DatabaseError::LockError),
    }
}

/// True if any node row already holds this pubkey.
/// Takes `&Connection` so both pooled connections and transactions pass through.
pub fn pubkey_exists(conn: &rusqlite::Connection, key: &hopnet_crypto::PublicKeyBundle) -> bool {
    let Some(pubkey) = crate::types::PubKey::from_bundle(key) else {
        return false;
    };
    conn.query_row(
        "SELECT 1 FROM nodes WHERE pubkey = ?",
        params![pubkey],
        |_| Ok(()),
    )
    .is_ok()
}

/// Register a node under `node_id` with the key it signs with and dials
/// from: the only writer of `nodes` rows and of their generation-0 keys.
pub fn insert_node_row(
    conn: &rusqlite::Connection,
    node_id: i32,
    name: &str,
    owner: i32,
    pubkey: &crate::types::PubKey,
) -> Result<(), rusqlite::Error> {
    conn.execute(
        "INSERT INTO nodes (node_id, name, owner, pubkey) VALUES (?, ?, ?, ?)",
        params![node_id, name, owner, pubkey],
    )?;
    let key = pubkey.bundle();
    for purpose in ["sig", "transport"] {
        conn.execute(
            "INSERT INTO node_keys (node_id, generation, purpose, key_id, public_key)
             VALUES (?, 0, ?, ?, ?)",
            params![node_id, purpose, key.key_id(), key],
        )?;
    }
    Ok(())
}

/// A node's transport identity: the raw key iroh knows its endpoint by.
/// Every dial target comes from here, never from a signing key. `None` for
/// an unknown node.
pub fn transport_endpoint_id(
    conn: &rusqlite::Connection,
    node_id: i32,
) -> Result<Option<[u8; 32]>, rusqlite::Error> {
    if !has_node_keys(conn)? {
        return conn
            .prepare_cached("SELECT pubkey FROM nodes WHERE node_id = ?")?
            .query_row([node_id], |row| row.get::<_, crate::types::PubKey>(0))
            .optional()
            .map(|key| key.map(|k| k.0.to_bytes()));
    }
    conn.prepare_cached(
        "SELECT public_key FROM node_keys WHERE node_id = ? AND purpose = 'transport'
         ORDER BY generation DESC LIMIT 1",
    )?
    .query_row([node_id], |row| endpoint_id(row, 0))
    .optional()
}

/// The iroh endpoint a transport key names. Endpoints are Ed25519 keys and
/// nothing else.
pub fn endpoint_of(key: &hopnet_crypto::PublicKeyBundle) -> Option<[u8; 32]> {
    match key.suite() {
        hopnet_crypto::Suite::Ed25519V1 => key.as_legacy_bytes().copied(),
        _ => None,
    }
}

/// Read a transport key column as the endpoint id it names.
fn endpoint_id(row: &rusqlite::Row<'_>, column: usize) -> Result<[u8; 32], rusqlite::Error> {
    let key: hopnet_crypto::PublicKeyBundle = row.get(column)?;
    endpoint_of(&key).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            column,
            rusqlite::types::Type::Blob,
            "transport key is not an iroh endpoint id".into(),
        )
    })
}

/// Dial targets for `node_ids`, in their order. An unknown node is an error:
/// callers hold ids read from the same database.
pub fn dial_targets(
    conn: &rusqlite::Connection,
    node_ids: impl IntoIterator<Item = i32>,
) -> Result<Vec<PeerRef>, rusqlite::Error> {
    node_ids
        .into_iter()
        .map(|node_id| {
            let pubkey = transport_endpoint_id(conn, node_id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            Ok(PeerRef { node_id, pubkey })
        })
        .collect()
}

/// Dial targets for every registered node but `exclude`, by node id.
pub fn other_nodes(
    conn: &rusqlite::Connection,
    exclude: i32,
) -> Result<Vec<PeerRef>, rusqlite::Error> {
    let ids: Vec<i32> = conn
        .prepare_cached("SELECT node_id FROM nodes WHERE node_id != ? ORDER BY node_id")?
        .query_map([exclude], |row| row.get(0))?
        .collect::<Result<_, _>>()?;
    dial_targets(conn, ids)
}

/// The node a transport endpoint belongs to.
pub fn node_by_endpoint(
    conn: &rusqlite::Connection,
    endpoint: &[u8; 32],
) -> Result<Option<i32>, rusqlite::Error> {
    let key = hopnet_crypto::PublicKeyBundle::ed25519_v1(*endpoint);
    if !has_node_keys(conn)? {
        let Some(pubkey) = crate::types::PubKey::from_bundle(&key) else {
            return Ok(None);
        };
        return conn
            .prepare_cached("SELECT node_id FROM nodes WHERE pubkey = ?")?
            .query_row([pubkey], |row| row.get(0))
            .optional();
    }
    conn.prepare_cached("SELECT node_id FROM node_keys WHERE purpose = 'transport' AND key_id = ?")?
        .query_row([key.key_id()], |row| row.get(0))
        .optional()
}

/// The node a transport endpoint belongs to, as it is registered.
pub fn get_node_by_endpoint(
    conn: &rusqlite::Connection,
    endpoint: &[u8; 32],
) -> Result<Option<Node>, DatabaseError> {
    let recall = |e| DatabaseError::classified(&e, DatabaseError::RecallError);
    let Some(node_id) = node_by_endpoint(conn, endpoint).map_err(recall)? else {
        return Ok(None);
    };
    conn.query_row(
        "SELECT node_id, name, owner, pubkey FROM nodes WHERE node_id = ?",
        [node_id],
        |row| {
            Ok(Node {
                node_id: row.get(0)?,
                name: row.get(1)?,
                owner: row.get(2)?,
                pubkey: row.get::<_, crate::types::PubKey>(3)?.bundle(),
            })
        },
    )
    .optional()
    .map_err(recall)
}

/// Core node insertion logic - operates within provided transaction for atomicity
/// Returns the assigned node_id
/// Node is registered but not yet active (no validators table entry)
pub fn insert_node_tx(tx: &rusqlite::Transaction, node: Node) -> Result<i32, DatabaseError> {
    // Ed25519 is the only suite nodes sign and dial with (RFC-028 Phase 4
    // adds the next one).
    let pubkey = crate::types::PubKey::from_bundle(&node.pubkey).ok_or_else(|| {
        tracing::warn!(
            "Rejecting node {}: unusable key {:?}",
            node.name,
            node.pubkey
        );
        DatabaseError::InvalidPayload
    })?;

    // Get next node ID from sequence
    let next_id = tx
        .query_row(
            "SELECT next_id FROM sequences WHERE name = 'nodes'",
            [],
            |row| row.get::<_, i32>(0),
        )
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::RecallError))?;

    insert_node_row(tx, next_id, &node.name, node.owner, &pubkey)
        .map_err(|e| DatabaseError::classified(&e, DatabaseError::InsertError))?;

    // Update the sequence for the next node
    tx.execute(
        "UPDATE sequences SET next_id = next_id + 1 WHERE name = 'nodes'",
        [],
    )
    .map_err(|e| DatabaseError::classified(&e, DatabaseError::InsertError))?;

    Ok(next_id)
}

/// Wrapper that manages connection and transaction - for backward compatibility
pub fn insert_node_consensus(
    db_connection: Result<r2d2::PooledConnection<SqliteConnectionManager>, r2d2::Error>,
    node: Node,
    execute: bool,
) -> Result<(), DatabaseError> {
    // Consensus-safe node insertion - just adds node to DB
    // Node is registered but not yet active (no validators table entry)
    // Node will activate itself via activation transaction after catching up
    match db_connection {
        Ok(mut db_lock) => {
            let tx = db_lock
                .transaction()
                .map_err(|e| DatabaseError::classified(&e, DatabaseError::LockError))?;

            let node_id = insert_node_tx(&tx, node)?;

            // Commit or rollback based on execute flag
            if execute {
                crate::db::shared::commit_timed(tx)
                    .map_err(|e| DatabaseError::classified(&e, DatabaseError::InsertError))?;
                tracing::info!(
                    "Node {} registered via consensus (inactive, will activate after catch-up)",
                    node_id
                );
            } else {
                tx.rollback()
                    .map_err(|e| DatabaseError::classified(&e, DatabaseError::LockError))?;
                tracing::debug!(
                    "Node {} insertion validated successfully (rolled back)",
                    node_id
                );
            }

            Ok(())
        }
        Err(_) => Err(DatabaseError::LockError),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Impact: a node parked at the boundary onto this release runs on the
    // previous release's database until it has rebuilt from its peers; if it
    // cannot name their endpoints there, it can neither dial nor admit them.
    // Should: resolve endpoints, their nodes, and the validators' keys the
    // same on a database from before node_keys as on a current one.
    #[test]
    fn keys_resolve_on_the_previous_schema() {
        let key = |seed: u8| {
            crate::types::PubKey(ed25519_dalek::SigningKey::from_bytes(&[seed; 32]).verifying_key())
        };
        let open = |identity: u32| {
            let conn = rusqlite::Connection::open_in_memory().unwrap();
            for chain in crate::db::chains::chains() {
                let to = if chain.module == "identity" {
                    identity
                } else {
                    chain.head()
                };
                hopnet_common::chain::replay(&conn, chain, to).unwrap();
            }
            crate::consensus::tests::insert_test_user(&conn, 1);
            conn
        };
        let old = open(1);
        let new = open(crate::db::chains::IDENTITY_CHAIN.head());
        for id in [1, 2] {
            old.execute(
                "INSERT INTO nodes (node_id, name, owner, pubkey) VALUES (?, 'n', 1, ?)",
                params![id, key(id as u8)],
            )
            .unwrap();
            insert_node_row(&new, id, "n", 1, &key(id as u8)).unwrap();
        }

        for conn in [&old, &new] {
            hopnet_consensus::validators::activate_validator(conn, 2, 1).unwrap();
            let second = key(2).0.to_bytes();
            assert_eq!(transport_endpoint_id(conn, 2).unwrap(), Some(second));
            assert_eq!(transport_endpoint_id(conn, 3).unwrap(), None);
            assert_eq!(node_by_endpoint(conn, &second).unwrap(), Some(2));
            assert_eq!(node_by_endpoint(conn, &[9; 32]).unwrap(), None);
            let others = other_nodes(conn, 1).unwrap();
            assert_eq!(
                others,
                [PeerRef {
                    node_id: 2,
                    pubkey: second
                }]
            );
            let seated = hopnet_consensus::validators::get_validators(conn, 5).unwrap();
            assert_eq!(seated.len(), 1);
            assert_eq!(seated[0].pubkey, key(2));
        }
    }
}
