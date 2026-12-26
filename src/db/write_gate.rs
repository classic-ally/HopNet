use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

use crate::db::DatabaseError;
use crate::types::Blake3Hash;

/// Async-aware gate that gives consensus writers priority over background tasks.
///
/// Consensus acquires a guard (closing the gate) before each Immediate transaction.
/// Background tasks call `wait_for_open()` and block until consensus finishes.
/// Maximum background delay is bounded to one in-flight batch UPDATE.
pub struct WriteGate {
    consensus_pending: AtomicBool,
    gate_open: Notify,
}

impl Default for WriteGate {
    fn default() -> Self {
        Self::new()
    }
}

impl WriteGate {
    pub fn new() -> Self {
        Self {
            consensus_pending: AtomicBool::new(false),
            gate_open: Notify::new(),
        }
    }

    /// Acquire the gate — background writers will wait until the guard is dropped.
    pub fn guard(self: &Arc<Self>) -> WriteGateGuard {
        self.consensus_pending.store(true, Ordering::Release);
        WriteGateGuard {
            gate: Arc::clone(self),
        }
    }

    /// Wait until no consensus write is pending. Called by background tasks.
    pub async fn wait_for_open(&self) {
        while self.consensus_pending.load(Ordering::Acquire) {
            self.gate_open.notified().await;
        }
    }
}

/// RAII guard — clears the consensus-pending flag and notifies waiters on drop.
pub struct WriteGateGuard {
    gate: Arc<WriteGate>,
}

impl Drop for WriteGateGuard {
    fn drop(&mut self) {
        self.gate.consensus_pending.store(false, Ordering::Release);
        self.gate.gate_open.notify_waiters();
    }
}

/// Updates queued for the drain task. `done` (RFC-STORAGE-003 S3) is
/// acknowledged after the batch containing the update is written, so an
/// awaited mark resolves once belief holds it.
pub enum LocalStateUpdate {
    /// Fragment is now on local disk.
    MarkLocal {
        fragment_hash: Blake3Hash,
        done: Option<tokio::sync::oneshot::Sender<()>>,
    },
    /// Fragments no longer on local disk (eviction, scrub).
    MarkRemoteBatch {
        fragment_hashes: Vec<Blake3Hash>,
        done: Option<tokio::sync::oneshot::Sender<()>>,
    },
}

/// Long-lived task that batches `LocalStateUpdate` messages and flushes them
/// through the write gate. Spawned once at startup.
pub async fn drain_local_state_queue(
    mut rx: tokio::sync::mpsc::Receiver<LocalStateUpdate>,
    db_pool: r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>,
    write_gate: Arc<WriteGate>,
) {
    loop {
        // Block until at least one item arrives
        let Some(first) = rx.recv().await else {
            tracing::debug!("Local state queue closed, drain task shutting down");
            return;
        };

        // Drain any additional queued items (non-blocking)
        let mut mark_local: Vec<Blake3Hash> = Vec::new();
        let mut mark_remote: Vec<Blake3Hash> = Vec::new();
        let mut acks: Vec<tokio::sync::oneshot::Sender<()>> = Vec::new();

        let mut classify = |item: LocalStateUpdate| match item {
            LocalStateUpdate::MarkLocal {
                fragment_hash,
                done,
            } => {
                mark_local.push(fragment_hash);
                acks.extend(done);
            }
            LocalStateUpdate::MarkRemoteBatch {
                fragment_hashes,
                done,
            } => {
                mark_remote.extend(fragment_hashes);
                acks.extend(done);
            }
        };

        classify(first);
        while let Ok(item) = rx.try_recv() {
            classify(item);
        }

        mark_batch(&db_pool, &write_gate, &mark_local, true).await;
        mark_batch(&db_pool, &write_gate, &mark_remote, false).await;

        // Acknowledge the batch (a dropped receiver is a caller that
        // stopped waiting — fine).
        for done in acks {
            let _ = done.send(());
        }
    }
}

/// Waits between attempts at a batch that met a busy database. A lost mark
/// makes the node forget a fragment it has until the sweep finds the file.
const MARK_RETRY_WAITS: [std::time::Duration; 5] = [
    std::time::Duration::from_millis(100),
    std::time::Duration::from_millis(250),
    std::time::Duration::from_millis(500),
    std::time::Duration::from_secs(1),
    std::time::Duration::from_secs(2),
];

/// Write one batch of marks, retrying while the database is only busy. Each
/// attempt waits for consensus to finish first.
async fn mark_batch(
    db_pool: &r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>,
    write_gate: &WriteGate,
    hashes: &[Blake3Hash],
    stored_locally: bool,
) {
    if hashes.is_empty() {
        return;
    }
    let mut waits = MARK_RETRY_WAITS.iter();
    loop {
        write_gate.wait_for_open().await;
        let Err(e) =
            super::files::mark_fragments_local_state_batch(db_pool.get(), hashes, stored_locally)
        else {
            return;
        };
        let busy = matches!(e, DatabaseError::Transient(_) | DatabaseError::LockError);
        match waits.next().filter(|_| busy) {
            Some(wait) => tokio::time::sleep(*wait).await,
            None => {
                tracing::warn!(
                    "Failed to batch-mark {} fragments as {}: {e:?}",
                    hashes.len(),
                    if stored_locally { "local" } else { "remote" },
                );
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    /// A database holding one unmarked fragment, a pool that gives up on a
    /// lock quickly, and the fragment's hash.
    fn one_fragment(
        dir: &std::path::Path,
    ) -> (
        std::path::PathBuf,
        r2d2::Pool<r2d2_sqlite::SqliteConnectionManager>,
        Blake3Hash,
    ) {
        let path = dir.join("marks.db");
        let hash = Blake3Hash::new(blake3::hash(b"fragment"));
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE fragment_hashes (fragment_hash BLOB, stored_locally BOOLEAN);",
        )
        .unwrap();
        conn.execute("INSERT INTO fragment_hashes VALUES (?, 0)", [&hash])
            .unwrap();
        let manager = r2d2_sqlite::SqliteConnectionManager::file(&path)
            .with_init(|c| c.execute_batch("PRAGMA busy_timeout = 5"));
        let pool = r2d2::Pool::builder().max_size(1).build(manager).unwrap();
        (path, pool, hash)
    }

    fn marked(path: &std::path::Path) -> bool {
        Connection::open(path)
            .unwrap()
            .query_row("SELECT stored_locally FROM fragment_hashes", [], |r| {
                r.get(0)
            })
            .unwrap()
    }

    // Impact: the Synology's first join (2026-12-25) dropped 14 batches of
    // marks to "database is locked", so it forgot fragments it had just
    // fetched until a sweep found the files.
    // Should: write a mark that met a locked database once the lock clears,
    // and acknowledge it only then.
    #[tokio::test(start_paused = true)]
    async fn a_mark_that_meets_a_locked_database_lands_once_it_clears() {
        let dir = tempfile::tempdir().unwrap();
        let (path, pool, hash) = one_fragment(dir.path());
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tokio::spawn(drain_local_state_queue(
            rx,
            pool,
            Arc::new(WriteGate::new()),
        ));

        let locker = Connection::open(&path).unwrap();
        locker.execute_batch("BEGIN IMMEDIATE").unwrap();
        let (done, mut acked) = tokio::sync::oneshot::channel();
        tx.send(LocalStateUpdate::MarkLocal {
            fragment_hash: hash,
            done: Some(done),
        })
        .await
        .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        assert!(acked.try_recv().is_err(), "still locked: not acknowledged");

        locker.execute_batch("ROLLBACK").unwrap();
        acked.await.unwrap();
        assert!(marked(&path));
    }

    // Should: give up on a database that stays locked and release the
    // caller, so the queue behind it moves.
    #[tokio::test(start_paused = true)]
    async fn a_database_that_stays_locked_does_not_hold_the_queue() {
        let dir = tempfile::tempdir().unwrap();
        let (path, pool, hash) = one_fragment(dir.path());
        let gate = WriteGate::new();
        let locker = Connection::open(&path).unwrap();
        locker.execute_batch("BEGIN IMMEDIATE").unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            mark_batch(&pool, &gate, &[hash], true),
        )
        .await
        .expect("gave up");
        locker.execute_batch("ROLLBACK").unwrap();
        assert!(!marked(&path));
    }
}
