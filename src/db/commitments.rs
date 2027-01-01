//! Recorded commitments to post-quantum keys (`key_commitments`, RFC-028
//! Phase 4b). One per subject and generation, never changed.

use hopnet_common::height::height_to_db;
use hopnet_crypto::KeyCommitment;
use rusqlite::{Connection, OptionalExtension, params};

use super::DatabaseError;

/// Whose keys a commitment is to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Subject {
    User(i32),
    Node(i32),
}

impl Subject {
    fn columns(self) -> (&'static str, i32) {
        match self {
            Subject::User(id) => ("user", id),
            Subject::Node(id) => ("node", id),
        }
    }
}

fn recall(e: &rusqlite::Error) -> DatabaseError {
    tracing::error!("key commitments failed: {e}");
    DatabaseError::classified(e, DatabaseError::RecallError)
}

/// What `subject` committed to for `generation` of their keys.
pub fn get(
    conn: &Connection,
    subject: Subject,
    generation: u32,
) -> Result<Option<KeyCommitment>, DatabaseError> {
    let (kind, id) = subject.columns();
    conn.prepare_cached(
        "SELECT commitment FROM key_commitments
         WHERE subject_kind = ?1 AND subject_id = ?2 AND generation = ?3",
    )
    .and_then(|mut stmt| {
        stmt.query_row(params![kind, id, generation], |r| r.get(0))
            .optional()
    })
    .map_err(|e| recall(&e))
}

/// Record a commitment. Its caller has checked that there is none yet.
pub fn insert(
    tx: &rusqlite::Transaction<'_>,
    subject: Subject,
    generation: u32,
    commitment: &KeyCommitment,
    height: u64,
) -> Result<(), DatabaseError> {
    let (kind, id) = subject.columns();
    tx.execute(
        "INSERT INTO key_commitments
             (subject_kind, subject_id, generation, commitment, committed_height)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![kind, id, generation, commitment, height_to_db(height)],
    )
    .map(|_| ())
    .map_err(|e| {
        tracing::error!("key commitment of {subject:?} failed: {e}");
        DatabaseError::classified(&e, DatabaseError::InsertError)
    })
}

/// The newest generation of the key a node signs with. None = unknown node.
pub fn node_generation(conn: &Connection, node_id: i32) -> Result<Option<u32>, DatabaseError> {
    conn.prepare_cached(
        "SELECT MAX(generation) FROM node_keys WHERE node_id = ?1 AND purpose = 'sig'",
    )
    .and_then(|mut stmt| stmt.query_row([node_id], |r| r.get(0)))
    .map_err(|e| recall(&e))
}

/// The users whose newest keys nobody committed to, by name.
pub fn uncommitted_users(conn: &Connection) -> Result<Vec<String>, DatabaseError> {
    names(
        conn,
        "SELECT username FROM users u WHERE NOT EXISTS (
             SELECT 1 FROM key_commitments c
             WHERE c.subject_kind = 'user' AND c.subject_id = u.user_id
               AND c.generation = (SELECT MAX(generation) FROM user_keys
                                   WHERE user_id = u.user_id AND purpose = 'sig'))
         ORDER BY username",
    )
}

/// The nodes that have not committed to their keys, by name.
pub fn uncommitted_nodes(conn: &Connection) -> Result<Vec<String>, DatabaseError> {
    names(
        conn,
        "SELECT name FROM nodes n WHERE NOT EXISTS (
             SELECT 1 FROM key_commitments c
             WHERE c.subject_kind = 'node' AND c.subject_id = n.node_id
               AND c.generation = (SELECT MAX(generation) FROM node_keys
                                   WHERE node_id = n.node_id AND purpose = 'sig'))
         ORDER BY name",
    )
}

fn names(conn: &Connection, sql: &str) -> Result<Vec<String>, DatabaseError> {
    conn.prepare(sql)
        .and_then(|mut stmt| stmt.query_map([], |r| r.get(0))?.collect())
        .map_err(|e| recall(&e))
}
