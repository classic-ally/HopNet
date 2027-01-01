use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;
use rusqlite::TransactionBehavior;
use std::collections::HashSet;
use std::fmt;
use tokio::sync::{mpsc, oneshot};

use super::types::Transaction;
use crate::AppState;
use crate::DISPATCH_TABLE;
use crate::db::consensus as db;

// ============================================================================
// Public Types
// ============================================================================

/// Error type returned to callers submitting transactions through the queue.
#[derive(Debug)]
pub enum ConsensusSubmitError {
    /// Transaction content is permanently invalid (business logic rejection)
    Rejected(String),
    /// Timed out waiting for consensus (120s elapsed)
    Timeout,
    /// Queue is at capacity — caller should retry later
    QueueFull,
    /// Mesh-global admission is closed (RFC-019 S5): a regenesis boundary
    /// is in progress. Retryable — routes map it to 503 + Retry-After.
    Moratorium {
        phase: &'static str,
        target_version_code: Option<u32>,
    },
    /// Unexpected internal failure
    InternalError(String),
}

impl fmt::Display for ConsensusSubmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(reason) => write!(f, "rejected: {}", reason),
            Self::Timeout => write!(f, "consensus timeout"),
            Self::QueueFull => write!(f, "queue full"),
            Self::Moratorium { phase, .. } => {
                write!(f, "regenesis in progress ({phase}): admission closed")
            }
            Self::InternalError(msg) => write!(f, "internal error: {}", msg),
        }
    }
}

/// Result sent back to callers via oneshot channel.
#[derive(Debug, Clone)]
pub(crate) enum ConsensusResult {
    /// Decided AND applied on THIS node. `height` is an upper bound on
    /// the applying block: the nonce row's presence proves local
    /// application at some height ≤ this one, so any read anchored at
    /// `height` observes the transaction's effects (read-your-writes).
    Committed {
        height: u64,
    },
    Rejected(String),
    Failed(String),
    /// The proposer refused the forward because a regenesis boundary is in
    /// progress on its committed state (`moratorium_phase`): retryable,
    /// surfaced as `ConsensusSubmitError::Moratorium`. Local only — the wire
    /// carries it as a `Retry` reason older nodes still decode.
    Moratorium {
        phase: &'static str,
    },
}

/// The regenesis phase a forward refusal names, when its reason is a
/// moratorium refusal (`ConsensusSubmitError::Moratorium`'s Display, as the
/// receiver sends it in `TransactionForwardResult::Retry`).
pub(crate) fn moratorium_phase(reason: &str) -> Option<&'static str> {
    ["moratorium", "sealed"].into_iter().find(|phase| {
        reason
            == ConsensusSubmitError::Moratorium {
                phase,
                target_version_code: None,
            }
            .to_string()
    })
}

/// Every submitter waiting on one queued transaction. Normally one; a
/// re-forwarded copy of a transaction the pool already holds joins the
/// pooled entry instead of duplicating it (`PendingPool::push`), so the
/// entry's outcome fans out to each waiter. Dropped receivers (a client that
/// gave up) are ignored.
pub(crate) struct Notifiers(Vec<oneshot::Sender<ConsensusResult>>);

impl Notifiers {
    fn one(sender: oneshot::Sender<ConsensusResult>) -> Self {
        Self(vec![sender])
    }

    /// Take over another entry's waiters (its transaction is ours).
    fn join(&mut self, other: Notifiers) {
        self.0.extend(other.0);
    }

    /// Resolve every waiter with the same result. Returns whether at least
    /// one waiter was still listening.
    pub(crate) fn send(self, result: ConsensusResult) -> bool {
        let mut waiters = self.0.into_iter();
        let Some(last) = waiters.next_back() else {
            return false;
        };
        let mut delivered = false;
        for waiter in waiters {
            delivered |= waiter.send(result.clone()).is_ok();
        }
        delivered | last.send(result).is_ok()
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.0.len()
    }
}

/// A transaction waiting in the queue.
pub struct QueuedTransaction {
    tx: Transaction,
    notifier: Notifiers,
    /// Node IDs of leaders that have explicitly rejected this transaction.
    rejecting_leaders: HashSet<i32>,
    /// Preflight restages consumed by transient storage contention. Bounded
    /// by [`MAX_TRANSIENT_RESTAGES`]: an immortal entry would block the
    /// regenesis drain invariant and age past MAX_TRANSACTION_AGE into a
    /// spurious permanent rejection.
    transient_attempts: u32,
}

/// Preflight verdict for a candidate dropped from a proposal — typed so the
/// engine routes each class correctly (resolve / reject / restage) instead
/// of string-matching reasons.
#[derive(Debug)]
pub enum RejectReason {
    /// Nonce already in committed_tx_nonces — success for the submitter.
    AlreadyCommitted,
    /// Semantically invalid — permanent; the submitter sees Rejected (409).
    Permanent(String),
    /// Node-local transient storage contention — not a verdict on the
    /// transaction; restage it for a later height.
    Transient(String),
}

/// Restage budget for transient preflight failures before the submitter is
/// told to back off (ConsensusResult::Failed -> 503, never a 409).
pub(crate) const MAX_TRANSIENT_RESTAGES: u32 = 5;

/// Buckets produced by [`resolve_preflight_verdicts`]; the caller applies
/// them to the pool (kept separate so the routing is unit-testable).
pub(crate) struct ResolvedVerdicts {
    pub inflight: Vec<QueuedTransaction>,
    pub restage: Vec<QueuedTransaction>,
    pub reject: Vec<(QueuedTransaction, String)>,
    pub fail: Vec<(QueuedTransaction, String)>,
    pub committed: Vec<QueuedTransaction>,
}

/// Route build_value's preflight verdicts to pool outcomes: deferred and
/// transiently-failed entries restage (the latter bounded), permanent
/// rejections notify the submitter, already-committed entries resolve as
/// success, and everything else is inflight in the proposed block.
pub(crate) fn resolve_preflight_verdicts(
    entries: Vec<QueuedTransaction>,
    rejected: Vec<(usize, RejectReason)>,
    deferred: Vec<usize>,
    max_transient_restages: u32,
) -> ResolvedVerdicts {
    let mut rejected_by_idx: std::collections::HashMap<usize, RejectReason> =
        rejected.into_iter().collect();
    let deferred_idx: HashSet<usize> = deferred.into_iter().collect();
    let mut out = ResolvedVerdicts {
        inflight: Vec::new(),
        restage: Vec::new(),
        reject: Vec::new(),
        fail: Vec::new(),
        committed: Vec::new(),
    };
    for (i, mut entry) in entries.into_iter().enumerate() {
        if deferred_idx.contains(&i) {
            out.restage.push(entry);
            continue;
        }
        match rejected_by_idx.remove(&i) {
            Some(RejectReason::AlreadyCommitted) => out.committed.push(entry),
            Some(RejectReason::Permanent(reason)) => out.reject.push((entry, reason)),
            Some(RejectReason::Transient(reason)) => {
                entry.transient_attempts += 1;
                if entry.transient_attempts > max_transient_restages {
                    tracing::warn!(
                        attempts = entry.transient_attempts,
                        "transient preflight failure exhausted its restage budget: {reason}"
                    );
                    out.fail.push((
                        entry,
                        format!(
                            "transient storage contention persisted after \
                             {max_transient_restages} restage attempts: {reason}"
                        ),
                    ));
                } else {
                    tracing::warn!(
                        attempt = entry.transient_attempts,
                        "restaging transaction after transient preflight failure: {reason}"
                    );
                    out.restage.push(entry);
                }
            }
            None => out.inflight.push(entry),
        }
    }
    out
}

// ============================================================================
// PendingPool (malachite engine path)
// ============================================================================

/// A queued transaction that made it into one of our proposals; resolved
/// against `committed_tx_nonces` when the decided watch advances.
struct InflightTransaction {
    entry: QueuedTransaction,
    /// The height we proposed it at. Once a later height decides without the
    /// nonce landing, the proposal lost its round — re-pool for retry.
    proposed_at: u64,
}

/// Shared staging area between the queue's intake and the engine driver.
///
/// The batch processor drains the submit channel here when this node is the
/// proposer; the driver empties it on `NeedValue` (build_value → Propose) and
/// resolves submitter notifiers when heights decide. Everything is sync-locked
/// — touched only at proposal/decide frequency, never on hot paths.
#[derive(Default)]
pub struct PendingPool {
    queued: std::sync::Mutex<Vec<QueuedTransaction>>,
    inflight: std::sync::Mutex<Vec<InflightTransaction>>,
    /// Wake signal for the engine driver (on-demand heights): staged work
    /// means the pending height should start. `notify_one` stores a permit,
    /// so a push before the driver listens is not lost.
    work: tokio::sync::Notify,
    /// Wake signal for the SETTLER (RFC-018 S6): fired when
    /// remote-committed entries are staged after the decide tick that
    /// applied their block — without it they'd wait for an unrelated
    /// later decide. `notify_one` stores a permit (same non-lost
    /// discipline as `work`).
    settle_kick: tokio::sync::Notify,
}

impl PendingPool {
    /// Stage a transaction for the next proposal this node makes.
    ///
    /// The pool is nonce-unique: if the transaction is already staged or in
    /// flight here, the newcomer's waiters join the pooled entry and nothing
    /// is pushed. A forwarder retries a forward the moment a height decides
    /// without its transaction (the proposer had pooled it for a later
    /// block), so the retry MUST land on the same entry — two copies in one
    /// pool would both pass the committed-nonce check at preflight, the
    /// first would apply and the second be rejected as a semantic
    /// duplicate, and the submitter would be told its committed transaction
    /// failed. Across proposers the committed-nonce table still owns
    /// idempotency (`AlreadyCommitted` at preflight, `settle`'s second pass).
    pub fn push(&self, entry: QueuedTransaction) {
        let nonce = &entry.tx.nonce;
        {
            let mut inflight = self.inflight.lock().unwrap();
            if let Some(pooled) = inflight.iter_mut().find(|i| &i.entry.tx.nonce == nonce) {
                tracing::debug!("pool: nonce {nonce} already in flight — joined its waiters");
                pooled.entry.notifier.join(entry.notifier);
                return;
            }
        }
        let mut queued = self.queued.lock().unwrap();
        if let Some(pooled) = queued.iter_mut().find(|q| &q.tx.nonce == nonce) {
            tracing::debug!("pool: nonce {nonce} already staged — joined its waiters");
            pooled.notifier.join(entry.notifier);
            return;
        }
        queued.push(entry);
        drop(queued);
        self.work.notify_one();
    }

    /// Whether a transaction with `nonce` is staged or in flight here.
    pub fn contains_nonce(&self, nonce: &hopnet_common::CustomUUID) -> bool {
        self.inflight
            .lock()
            .unwrap()
            .iter()
            .any(|i| &i.entry.tx.nonce == nonce)
            || self
                .queued
                .lock()
                .unwrap()
                .iter()
                .any(|q| &q.tx.nonce == nonce)
    }

    /// Wait for staged work (engine driver wake rule 1). Consumes at most one
    /// stored permit; callers loop.
    pub async fn work_available(&self) {
        self.work.notified().await;
    }

    /// Number of staged (not yet proposed) transactions.
    pub fn staged_len(&self) -> usize {
        self.queued.lock().unwrap().len()
    }

    /// Number of proposed-but-undecided transactions. Drain-complete
    /// (RFC-019 S5, OQ4) = staged 0 AND inflight 0 AND tip applied.
    pub fn inflight_len(&self) -> usize {
        self.inflight.lock().unwrap().len()
    }

    /// Take up to `max` staged transactions, and at most `max_bytes` of
    /// them by [`tx_wire_bytes`] (never fewer than one), for a proposal.
    /// Returns the bare transactions for `build_value`; entries are parked
    /// in a caller-held ticket to be resolved by [`Self::settle`].
    pub fn take_for_proposal(&self, max: usize, max_bytes: usize) -> Vec<QueuedTransaction> {
        let mut queued = self.queued.lock().unwrap();
        let n = budgeted_prefix_len(queued.iter().map(|q| tx_wire_bytes(&q.tx)), max, max_bytes);
        queued.drain(..n).collect()
    }

    /// Return unproposed entries to the front of the staging area (build
    /// failure — nothing was proposed).
    pub fn restage(&self, entries: Vec<QueuedTransaction>) {
        {
            let mut queued = self.queued.lock().unwrap();
            let rest = std::mem::take(&mut *queued);
            *queued = entries.into_iter().chain(rest).collect();
        }
        self.work.notify_one();
    }

    /// Park entries that made it into a proposal at `height`, awaiting decide.
    pub fn mark_inflight(&self, entries: Vec<QueuedTransaction>, height: u64) {
        let mut inflight = self.inflight.lock().unwrap();
        inflight.extend(entries.into_iter().map(|entry| InflightTransaction {
            entry,
            proposed_at: height,
        }));
    }

    /// Return entries proposed at `height` or below to the front of staging.
    /// For a proposer asked again at `height`: its earlier round there failed.
    /// If that older proposal decides after all, the committed-nonce check at
    /// preflight and at settle keeps the entries from applying twice.
    pub fn reclaim_undecided(&self, height: u64) {
        let mut inflight = self.inflight.lock().unwrap();
        let (lost, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut *inflight)
            .into_iter()
            .partition(|item| item.proposed_at <= height);
        *inflight = keep;
        if !lost.is_empty() {
            // Still under the inflight lock: a duplicate push must find the
            // entries in one list or the other.
            self.restage(lost.into_iter().map(|item| item.entry).collect());
        }
    }

    /// Resolve a rejected candidate (preflight refusal) — notifies the
    /// submitter immediately.
    pub fn reject(&self, entry: QueuedTransaction, reason: String) {
        let _ = entry.notifier.send(ConsensusResult::Rejected(reason));
    }

    /// Resolve an entry whose outcome could not be determined (transient
    /// restage budget exhausted) — Failed, NOT Rejected: the submitter sees
    /// a retryable 503, never a semantic 409.
    pub fn fail(&self, entry: QueuedTransaction, reason: String) {
        let _ = entry.notifier.send(ConsensusResult::Failed(reason));
    }

    /// Resolve an entry whose nonce is already committed (duplicate submit or
    /// a retry that raced its own earlier commit) — success for the submitter.
    /// `current_height` = the local decided height at check time (a valid
    /// upper bound; see ConsensusResult::Committed).
    pub fn resolve_committed(&self, entry: QueuedTransaction, current_height: u64) {
        let _ = entry.notifier.send(ConsensusResult::Committed {
            height: current_height,
        });
    }

    /// Stage entries whose commit was asserted by a REMOTE proposer: the
    /// submitter must not resolve until the block lands locally, so they
    /// join the queued set and the settler resolves them from the local
    /// committed_tx_nonces (RFC-018 S6 — decided means applied HERE).
    pub fn stage_for_settle(&self, entries: Vec<QueuedTransaction>) {
        self.queued.lock().unwrap().extend(entries);
        self.settle_kick.notify_one();
    }

    /// Have the settler run again at the current decided height, for entries
    /// that reached the pool after that height's own settle.
    pub fn kick_settle(&self) {
        self.settle_kick.notify_one();
    }

    /// Await a settle kick (remote-committed entries staged after the
    /// local decide tick may already be applied — the settler selects on
    /// this alongside the decided watch).
    pub async fn settle_kicked(&self) {
        self.settle_kick.notified().await;
    }

    /// Settle inflight entries after `decided_height` landed: nonces present
    /// in `committed_tx_nonces` resolve as committed; entries whose proposal
    /// height has passed without committing go back to staging for a retry.
    ///
    /// QUEUED entries are settled too: a forwarded copy of a staged tx can
    /// commit via ANOTHER node's proposal while the local entry waits for our
    /// next NeedValue (forward → transient retry → local stage → lost round →
    /// repool). Without this pass those notifiers strand until client timeout
    /// even though the tx committed.
    pub fn settle(
        &self,
        conn: &r2d2::PooledConnection<SqliteConnectionManager>,
        decided_height: u64,
    ) {
        let mut inflight = self.inflight.lock().unwrap();
        if !inflight.is_empty() {
            let nonces: Vec<_> = inflight.iter().map(|i| i.entry.tx.nonce.clone()).collect();
            let committed = match db::check_committed_nonces(conn, &nonces) {
                Ok(c) => c,
                Err(e) => {
                    tracing::error!("PendingPool::settle nonce check failed: {:?}", e);
                    return;
                }
            };
            let mut keep = Vec::new();
            let mut repool = Vec::new();
            for item in inflight.drain(..) {
                if committed.contains(&item.entry.tx.nonce.to_string()) {
                    let _ = item.entry.notifier.send(ConsensusResult::Committed {
                        height: decided_height,
                    });
                } else if item.proposed_at <= decided_height {
                    // Our proposal lost the round — retry in a later proposal.
                    repool.push(item.entry);
                } else {
                    keep.push(item);
                }
            }
            *inflight = keep;
            drop(inflight);
            if !repool.is_empty() {
                tracing::debug!(
                    "PendingPool: re-staging {} transaction(s) after lost round",
                    repool.len()
                );
                self.queued.lock().unwrap().extend(repool);
            }
        } else {
            drop(inflight);
        }

        // Second pass: resolve queued entries whose nonces already committed
        // (via another proposer), and re-arm the driver wake while work
        // remains — the Resume that the original stage/repool fired may have
        // been consumed mid-height, leaving the next height paused forever.
        let mut queued = self.queued.lock().unwrap();
        if queued.is_empty() {
            return;
        }
        let nonces: Vec<_> = queued.iter().map(|q| q.tx.nonce.clone()).collect();
        match db::check_committed_nonces(conn, &nonces) {
            Ok(committed) => {
                let mut keep = Vec::new();
                for entry in queued.drain(..) {
                    if committed.contains(&entry.tx.nonce.to_string()) {
                        let _ = entry.notifier.send(ConsensusResult::Committed {
                            height: decided_height,
                        });
                    } else {
                        keep.push(entry);
                    }
                }
                *queued = keep;
            }
            Err(e) => {
                tracing::error!("PendingPool::settle queued nonce check failed: {:?}", e);
            }
        }
        let still_has_work = !queued.is_empty();
        drop(queued);
        if still_has_work {
            self.work.notify_one();
        }
    }
}

impl QueuedTransaction {
    /// A fresh entry for `transaction` with one waiter; the receiver is the
    /// submitter's end.
    pub(crate) fn new(transaction: Transaction) -> (Self, oneshot::Receiver<ConsensusResult>) {
        let (result_tx, result_rx) = oneshot::channel();
        (
            Self {
                tx: transaction,
                notifier: Notifiers::one(result_tx),
                rejecting_leaders: HashSet::new(),
                transient_attempts: 0,
            },
            result_rx,
        )
    }

    /// The wrapped transaction (for building proposals / forwarding).
    pub fn transaction(&self) -> &Transaction {
        &self.tx
    }
}

// ============================================================================
// ConsensusQueue (submit handle)
// ============================================================================

/// Cloneable handle for submitting transactions to the consensus queue.
/// Stored in AppState; all route handlers use this instead of calling consensus_middleware directly.
///
/// Holds only the mpsc sender and a DB pool for pre-validation (no AppState reference,
/// which avoids recursive type issues since AppState contains this struct).
#[derive(Clone)]
pub struct ConsensusQueue {
    sender: mpsc::Sender<QueuedTransaction>,
    db_pool: Pool<SqliteConnectionManager>,
    /// Staging area shared with the malachite engine driver (proposer path).
    pending: std::sync::Arc<PendingPool>,
}

impl ConsensusQueue {
    /// Create a new ConsensusQueue. Returns the queue handle and the receiver for the batch processor.
    pub fn new(
        db_pool: Pool<SqliteConnectionManager>,
        capacity: usize,
    ) -> (Self, mpsc::Receiver<QueuedTransaction>) {
        let (tx, rx) = mpsc::channel(capacity);
        (
            ConsensusQueue {
                sender: tx,
                db_pool,
                pending: std::sync::Arc::new(PendingPool::default()),
            },
            rx,
        )
    }

    /// The staging pool the engine driver drains on `NeedValue`.
    pub fn pending_pool(&self) -> std::sync::Arc<PendingPool> {
        self.pending.clone()
    }

    /// Submit a single transaction. Pre-validates against committed state first.
    /// Returns when the transaction is committed, rejected, or times out.
    pub async fn submit(&self, transaction: Transaction) -> Result<(), ConsensusSubmitError> {
        self.pre_validate(&transaction)?;
        self.enqueue_one(transaction).await.map(|_| ())
    }

    /// Submit a pre-built batch. Per-transaction results; success carries
    /// the decided height (decided AND applied locally — RFC-018 S6).
    pub async fn submit_batch(
        &self,
        transactions: Vec<Transaction>,
    ) -> Vec<Result<u64, ConsensusSubmitError>> {
        let mut results = Vec::with_capacity(transactions.len());
        let mut receivers = Vec::new();

        for transaction in transactions {
            // Pre-validate each transaction
            if let Err(e) = self.pre_validate(&transaction) {
                results.push(Err(e));
                continue;
            }

            match self.enqueue_with_receiver(transaction).await {
                Ok((_, rx)) => {
                    receivers.push((results.len(), rx));
                    results.push(Ok(0)); // placeholder
                }
                Err(e) => {
                    results.push(Err(e));
                }
            }
        }

        // Await all receivers with timeout
        for (idx, rx) in receivers {
            results[idx] = await_result(rx).await;
        }

        results
    }

    /// Enqueue forwarded transactions (from another node). Skips pre-validation:
    /// the receiver (`rpc::handle_transaction_forward`) has already checked each
    /// signature against this epoch, and the leader's preflight does the rest.
    /// The moratorium gate runs before this, at the receiver
    /// (`rpc::handle_transaction_forward`): a forwarder's own gate reads its
    /// own committed phase, which is stale while it syncs toward the tip.
    /// Stage forwarded transactions DIRECTLY into the PendingPool, bypassing
    /// the submit channel. The batch was already drained and batched by the
    /// forwarding peer's processor, and it was sent HERE because this node is
    /// the proposer — re-queueing it behind the local channel backlog under
    /// load rots it past its round (near-empty blocks, NotProposer
    /// ping-pong). The pool push fires the driver's work signal, which
    /// resumes the engine (wake rule 1).
    pub async fn enqueue_forwarded(
        &self,
        transactions: Vec<Transaction>,
    ) -> Vec<Result<(), ConsensusSubmitError>> {
        let mut receivers = Vec::with_capacity(transactions.len());
        for transaction in transactions {
            let (queued, result_rx) = QueuedTransaction::new(transaction);
            self.pending_pool().push(queued);
            receivers.push(result_rx);
        }
        let mut results = Vec::with_capacity(receivers.len());
        for rx in receivers {
            results.push(await_result(rx).await.map(|_| ()));
        }
        results
    }

    /// Pre-validate a transaction against current committed state: the
    /// handler must exist, and mesh-global admission must be open (the
    /// RFC-019 S5 moratorium gate — this chokepoint covers every client
    /// route AND every internal cron; the forwarded path deliberately
    /// bypasses it, because already-accepted work drains through the
    /// moratorium). Full preflight (execute=false dry-run) happens on
    /// the leader.
    fn pre_validate(&self, transaction: &Transaction) -> Result<(), ConsensusSubmitError> {
        if transaction.rpc.payload.len() > MAX_TX_PAYLOAD_BYTES {
            return Err(ConsensusSubmitError::Rejected(format!(
                "transaction too large: {} payload is {} bytes (limit {})",
                transaction.rpc.function,
                transaction.rpc.payload.len(),
                MAX_TX_PAYLOAD_BYTES
            )));
        }
        if DISPATCH_TABLE
            .get(transaction.rpc.function.as_str())
            .is_none()
        {
            return Err(ConsensusSubmitError::Rejected(format!(
                "no handler for function: {}",
                transaction.rpc.function
            )));
        }

        let conn = self.db_pool.get().map_err(|e| {
            ConsensusSubmitError::InternalError(format!("admission gate conn: {e}"))
        })?;
        match crate::regenesis::gate::admission_refusal(&conn, &transaction.rpc.function) {
            Ok(None) => Ok(()),
            Ok(Some(state)) => Err(ConsensusSubmitError::Moratorium {
                phase: crate::regenesis::gate::phase_str(state.phase),
                target_version_code: state.target_version_code,
            }),
            Err(e) => Err(ConsensusSubmitError::InternalError(format!(
                "admission gate read: {e:?}"
            ))),
        }
    }

    async fn enqueue_one(&self, transaction: Transaction) -> Result<u64, ConsensusSubmitError> {
        let (queued, result_rx) = QueuedTransaction::new(transaction);

        self.sender
            .send(queued)
            .await
            .map_err(|_| ConsensusSubmitError::InternalError("queue closed".into()))?;

        await_result(result_rx).await
    }

    async fn enqueue_with_receiver(
        &self,
        transaction: Transaction,
    ) -> Result<((), oneshot::Receiver<ConsensusResult>), ConsensusSubmitError> {
        let (queued, result_rx) = QueuedTransaction::new(transaction);

        self.sender
            .send(queued)
            .await
            .map_err(|_| ConsensusSubmitError::InternalError("queue closed".into()))?;

        Ok(((), result_rx))
    }
}

/// Await a consensus result with 120s timeout. Success carries the
/// decided height the submitter may anchor reads at (upper-bound
/// semantic — see ConsensusResult::Committed).
async fn await_result(rx: oneshot::Receiver<ConsensusResult>) -> Result<u64, ConsensusSubmitError> {
    match tokio::time::timeout(std::time::Duration::from_secs(120), rx).await {
        Ok(Ok(ConsensusResult::Committed { height })) => Ok(height),
        Ok(Ok(ConsensusResult::Rejected(reason))) => Err(ConsensusSubmitError::Rejected(reason)),
        Ok(Ok(ConsensusResult::Failed(msg))) => Err(ConsensusSubmitError::InternalError(msg)),
        Ok(Ok(ConsensusResult::Moratorium { phase })) => Err(ConsensusSubmitError::Moratorium {
            phase,
            target_version_code: None,
        }),
        Ok(Err(_)) => Err(ConsensusSubmitError::InternalError(
            "result channel dropped".into(),
        )),
        Err(_) => Err(ConsensusSubmitError::Timeout),
    }
}

// ============================================================================
// Batch Processor Task
// ============================================================================

const MAX_BATCH_SIZE: usize = 100;
const RETRY_DELAY_SECS: u64 = 5;

/// Byte budget for one proposal's queue entries and for one forward batch.
/// A proposal travels as a single gossip frame and a forward batch as a
/// single RPC frame; the transport refuses frames over 8 MiB on RECEIVE
/// only, so an oversized one is silently dropped by every peer and retried
/// forever. Count caps alone allowed it: a hundred photo_add / attestation
/// pages of a few hundred KB each is tens of MB. 5 MiB leaves room for the
/// transactions `build_value` appends after the queue entries (nonce
/// cleanup, staleness declare pages) and for the block envelope.
pub(crate) const BATCH_BYTE_BUDGET: usize = 5 * 1024 * 1024;

/// Largest transaction payload admitted. One transaction must always fit a
/// proposal on its own; today's largest (a multi-GB video's photo_add, an
/// attestation page) are a few hundred KB.
pub(crate) const MAX_TX_PAYLOAD_BYTES: usize = 4 * 1024 * 1024;

// Admission and proposal limits must agree: one maximum-size transaction,
// plus room for what build_value appends, fits a proposal, and a proposal
// fits the transport's 8 MiB receive limit.
const _: () = assert!(MAX_TX_PAYLOAD_BYTES + 512 * 1024 <= BATCH_BYTE_BUDGET);
const _: () = assert!(BATCH_BYTE_BUDGET < 8 * 1024 * 1024);

/// Allowance per transaction for everything but the payload: function name,
/// two signed identities, nonce, and bincode framing. Generous on purpose.
const TX_OVERHEAD_BYTES: usize = 512;

/// Bytes a transaction contributes to an encoded block or forward frame.
pub(crate) fn tx_wire_bytes(tx: &Transaction) -> usize {
    tx.rpc.payload.len() + tx.rpc.function.len() + TX_OVERHEAD_BYTES
}

/// Length of the longest prefix of `sizes` with at most `max_count` items
/// and at most `budget` bytes — never fewer than one item when there is
/// any, so a lone oversized entry still moves (and is judged) rather than
/// wedging the queue behind it.
pub(crate) fn budgeted_prefix_len(
    sizes: impl Iterator<Item = usize>,
    max_count: usize,
    budget: usize,
) -> usize {
    let mut total = 0usize;
    let mut kept = 0usize;
    for size in sizes {
        if kept >= max_count || (kept > 0 && total + size > budget) {
            break;
        }
        total += size;
        kept += 1;
    }
    kept
}

/// Outcome from a dispatch attempt, determines how the batch processor gates
/// before the next drain cycle.
pub(crate) enum DispatchOutcome {
    /// Batch fully resolved (staged locally or answered) — no gate needed.
    Resolved,
    /// Network-level failure (proposer unreachable). Retry after a short delay.
    RetryAfterDelay,
    /// Proposer acknowledged but can't resolve yet, or refused as
    /// not-proposer. Wait for the engine to make progress before retrying.
    WaitForProgress,
    /// State already changed (a decide raced the proposer's result) — the
    /// wait-for-progress trigger has ALREADY fired; retry immediately.
    RetryNow,
}

/// Long-lived task that drains the queue and routes batches toward the
/// current proposer. Spawned once at startup; runs until the channel closes.
///
/// Dedicated runtime for the consensus DRIVE plane: the batch processor, the
/// engine driver (NeedValue → build_value → propose, sync client, Resume
/// signalling) and the settler.
///
/// WHY: these tasks are what make the engine ADVANCE. On the shared main
/// runtime they starve under API burst load right along with the HTTP
/// handlers — engines sat idle-paused with full pools because the driver's
/// Resume send never got polled. Unlike the iroh net runtime (see
/// hopnet_comms::net_rt), blocking DB work is ALLOWED here — these tasks
/// own dedicated connections and do SAVEPOINT preflights by design; they get
/// their own threads precisely so that blocking never competes with anything
/// liveness-critical.
pub fn queue_rt() -> &'static tokio::runtime::Runtime {
    static QUEUE_RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    QUEUE_RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("consensus-queue")
            .enable_all()
            .build()
            .expect("failed to build consensus queue runtime")
    })
}

/// Malachite path: if WE are the proposer for the engine's current (or
/// pending, when paused on-demand) round, stage the batch in the PendingPool
/// — pushing wakes the engine driver, which builds and proposes on NeedValue.
/// Otherwise forward to the proposer with the two-phase ACK protocol and
/// resolve notifiers from its per-transaction results.
pub async fn batch_processor(mut rx: mpsc::Receiver<QueuedTransaction>, app_state: AppState) {
    // Dedicated connection for the batch processor — checked out once, held for lifetime.
    // Makes consensus throughput independent of pool contention from background tasks.
    let mut conn = app_state
        .db_pool
        .get()
        .expect("batch_processor: failed to check out dedicated connection");

    let pool = app_state.consensus_queue.pending_pool();
    let mut retry_holdback: Vec<QueuedTransaction> = Vec::new();

    loop {
        // ── Drain: merge held-back retries with new channel items ──
        let mut batch: Vec<QueuedTransaction> = std::mem::take(&mut retry_holdback);

        if batch.is_empty() {
            // Nothing held back — block until at least one new tx arrives
            let Some(first) = rx.recv().await else {
                tracing::info!("Consensus queue channel closed, batch processor shutting down");
                break;
            };
            batch.push(first);
        }

        // Bound the batch by bytes as well as count: a forward is one RPC
        // frame. Held-back retries beyond the budget wait for the next cycle,
        // ahead of anything newer.
        let keep = budgeted_prefix_len(
            batch.iter().map(|q| tx_wire_bytes(&q.tx)),
            usize::MAX,
            BATCH_BYTE_BUDGET,
        );
        let mut overflow = batch.split_off(keep);
        let mut batch_bytes: usize = batch.iter().map(|q| tx_wire_bytes(&q.tx)).sum();

        // Drain any additional queued transactions (non-blocking)
        while overflow.is_empty() && batch.len() < MAX_BATCH_SIZE {
            match rx.try_recv() {
                Ok(queued) => {
                    let size = tx_wire_bytes(&queued.tx);
                    if !batch.is_empty() && batch_bytes + size > BATCH_BYTE_BUDGET {
                        overflow.push(queued);
                        break;
                    }
                    batch_bytes += size;
                    batch.push(queued);
                }
                Err(_) => break,
            }
        }

        tracing::debug!("Processing batch of {} transactions", batch.len());

        let my_node_id = match app_state.get_node_id() {
            Ok(id) => id,
            Err(_) => {
                for queued in batch {
                    let _ = queued
                        .notifier
                        .send(ConsensusResult::Failed("node not initialized".into()));
                }
                retry_holdback = overflow;
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                continue;
            }
        };

        // Engine not started yet (setup or join bootstrap in progress) —
        // hold the batch and re-check shortly.
        let Some(engine) = app_state.malachite.get().cloned() else {
            batch.append(&mut overflow);
            retry_holdback = batch;
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            continue;
        };

        let Some((height, round, proposer)) = super::malachite::engine::proposal_target(&app_state)
        else {
            batch.append(&mut overflow);
            retry_holdback = batch;
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            continue;
        };

        // ── Dispatch ──
        let (holdback, outcome) = if proposer == my_node_id {
            // We propose: stage everything — the push wakes the engine driver
            // (on-demand Resume), which lingers, builds, and proposes.
            for queued in batch {
                pool.push(queued);
            }
            (Vec::new(), DispatchOutcome::Resolved)
        } else {
            handle_as_forwarder(
                &app_state, &engine, batch, height, round, proposer, &mut conn,
            )
            .await
        };
        // Failed entries retry first, then whatever the budget held back.
        retry_holdback = holdback;
        retry_holdback.append(&mut overflow);

        // ── Gate before the next cycle ──
        match outcome {
            DispatchOutcome::Resolved => {}
            // Both gates wake on engine progress (round advance or decide),
            // with a delay backstop so a stalled engine can't wedge the
            // queue. RetryAfterDelay (transport failure to the proposer) must
            // NOT sleep blindly: after resume_own_engine the round can rotate
            // to US within one propose timeout, and a blind sleep would leave
            // the pool empty at our own NeedValue — deciding an empty block
            // and wasting the height.
            // A raced decide IS the progress signal — gating here re-waits
            // for the NEXT decide and costs whole heights on an idle mesh.
            DispatchOutcome::RetryNow => {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
            DispatchOutcome::WaitForProgress | DispatchOutcome::RetryAfterDelay => {
                let mut round_rx = engine.round.clone();
                let mut decided_rx = engine.decided.clone();
                round_rx.borrow_and_update();
                decided_rx.borrow_and_update();
                tokio::select! {
                    _ = round_rx.changed() => {}
                    _ = decided_rx.changed() => {}
                    _ = tokio::time::sleep(std::time::Duration::from_secs(RETRY_DELAY_SECS)) => {}
                }
            }
        }
    }
}

/// Non-proposer path: forward the batch to the proposer with two-phase ACK.
/// Returns (retries, outcome). Any undeliverable outcome ALSO resumes our own
/// engine (on-demand wake rule: we hold work we can't deliver — starting our
/// height advances rounds past a dead proposer).
async fn handle_as_forwarder(
    app_state: &AppState,
    engine: &super::malachite::EngineHandle,
    batch: Vec<QueuedTransaction>,
    height: u64,
    round: u32,
    proposer: i32,
    conn: &mut r2d2::PooledConnection<SqliteConnectionManager>,
) -> (Vec<QueuedTransaction>, DispatchOutcome) {
    let pubkey = match crate::db::nodes::transport_endpoint_id(conn, proposer) {
        Ok(Some(pubkey)) => pubkey,
        Ok(None) => {
            tracing::error!("proposer node {} not in nodes table", proposer);
            return (batch, DispatchOutcome::RetryAfterDelay);
        }
        Err(_) => return (batch, DispatchOutcome::RetryAfterDelay),
    };
    let proposer_ref = hopnet_comms::PeerRef {
        node_id: proposer,
        pubkey,
    };

    let transactions: Vec<Transaction> = batch.iter().map(|q| q.tx.clone()).collect();

    tracing::debug!(
        "Forwarding {} transactions to proposer node {} (height {}, round {})",
        transactions.len(),
        proposer,
        height,
        round
    );

    // Wake rule 1: we HOLD work, so start our pending height now, in
    // parallel with the forward (Resume is idempotent — a no-op on a running
    // height). A responsive proposer still proposes at round 0 and we are
    // simply ready to vote; a wedged one gets rotated past by OUR timeouts
    // while the forward RPC is still in flight. Resuming only on hard forward
    // failure (the previous shape) left every engine paused for the full
    // connect+ack+result timeout budget under load, stalling all heights.
    let resume_own_engine = || {
        let input_tx = engine.input_tx.clone();
        tokio::spawn(async move {
            let _ = input_tx
                .send(hopnet_consensus::shell::HostInput::Resume)
                .await;
        });
    };
    resume_own_engine();

    let mut decided_rx = engine.decided.clone();
    let forward_result = super::rpc::forward_transactions_with_ack(
        &app_state.comms,
        &proposer_ref,
        transactions,
        height,
        &mut decided_rx,
    )
    .await;

    // Reachability evidence (RFC-CONSENSUS-002): any reply — including a
    // NotProposer rejection — proves an authenticated exchange with the
    // proposer. NoAck and transport errors prove nothing.
    if !matches!(
        forward_result,
        Err(_) | Ok(super::rpc::ForwardAckResult::NoAck)
    ) {
        app_state.evidence.record_contact(proposer);
    }

    match forward_result {
        Ok(super::rpc::ForwardAckResult::NoAck) => {
            tracing::warn!(
                "No ACK from proposer node {} — evicting connection and retrying",
                proposer
            );
            app_state.comms.remove_connection(proposer).await;
            resume_own_engine();
            (batch, DispatchOutcome::RetryAfterDelay)
        }
        Ok(super::rpc::ForwardAckResult::AckedWithResult(results)) => process_forward_results(
            batch,
            results,
            proposer,
            conn,
            &app_state.consensus_queue.pending_pool(),
        ),
        Ok(super::rpc::ForwardAckResult::AckedDecided) => {
            // A height decided before the proposer's result — the nonce table
            // already knows which of ours landed. Anything still pending
            // retries IMMEDIATELY: the decide that raced us is the very
            // progress the WaitForProgress gate would sit waiting for.
            tracing::debug!(
                "Proposer node {} ACKed, height decided — resolving via nonce table",
                proposer
            );
            let results = synthesize_results_from_nonces(&batch, conn);
            let (retries, outcome) = process_forward_results(
                batch,
                results,
                proposer,
                conn,
                &app_state.consensus_queue.pending_pool(),
            );
            let outcome = match outcome {
                DispatchOutcome::WaitForProgress => DispatchOutcome::RetryNow,
                other => other,
            };
            (retries, outcome)
        }
        Ok(super::rpc::ForwardAckResult::AckedNoResult) => {
            tracing::debug!(
                "Proposer node {} ACKed but safety timeout — waiting for progress",
                proposer
            );
            (batch, DispatchOutcome::WaitForProgress)
        }
        Ok(super::rpc::ForwardAckResult::NotProposer {
            height: their_height,
            round: their_round,
        }) => {
            // Target disagrees about who proposes — either we're stale or it
            // is. The receiver kicks a decided-value sync when it's the one
            // behind (kick_sync_if_behind fires on the forward we just sent),
            // so it catches up within tens of ms — retry promptly instead of
            // camping in the 5s progress gate while live heights decide
            // empty around the held batch.
            tracing::debug!(
                "Node {} says not proposer (at {}/{}, we targeted {}/{}) — retargeting",
                proposer,
                their_height,
                their_round,
                height,
                round
            );
            // Symmetric wake rule: a HIGHER height in the reply means WE are
            // the stale side — kick our own decided-value sync toward it.
            // Without this, a node that missed a decide (e.g. fresh join that
            // raced its own activation block) retargets the same stale height
            // every 250ms until malachite's slow internal sync timer fires
            // (~minutes), stranding the forwarded batch.
            if their_height > height {
                crate::consensus::malachite::engine::kick_sync_if_behind(
                    app_state,
                    their_height,
                    proposer,
                );
            }
            resume_own_engine();
            (batch, DispatchOutcome::RetryNow)
        }
        // Structural refusals (RFC-025): the retry cadence is still
        // right — the proposer may rotate next height — but the cause
        // gets named instead of dissolving into the generic warn.
        Err(hopnet_comms::CommsError::Refused(hopnet_comms::RefusalError::AlpnRejected)) => {
            crate::consensus::defuse::defuse_alpn_rejection(app_state, proposer_ref);
            resume_own_engine();
            (batch, DispatchOutcome::RetryAfterDelay)
        }
        Err(hopnet_comms::CommsError::Refused(hopnet_comms::RefusalError::CompatRetired {
            floor,
            node_version,
        })) => {
            tracing::error!(
                peer = proposer,
                peer_floor = floor,
                peer_version = %crate::version::format_code(node_version),
                "compat generation retired by proposer — fresh join required (RFC-025)"
            );
            resume_own_engine();
            (batch, DispatchOutcome::RetryAfterDelay)
        }
        Err(e) => {
            tracing::warn!("Failed to forward transactions to proposer: {:?}", e);
            resume_own_engine();
            (batch, DispatchOutcome::RetryAfterDelay)
        }
    }
}

/// Synthesize forward results from the nonce table when no proposer result is
/// available. Committed nonces → Committed, uncommitted → Retry.
fn synthesize_results_from_nonces(
    batch: &[QueuedTransaction],
    conn: &r2d2::PooledConnection<SqliteConnectionManager>,
) -> Vec<super::rpc::TransactionForwardResult> {
    let nonces: Vec<_> = batch.iter().map(|q| q.tx.nonce.clone()).collect();
    let committed = db::check_committed_nonces(conn, &nonces).unwrap_or_default();
    batch
        .iter()
        .map(|q| {
            if committed.contains(&q.tx.nonce.to_string()) {
                super::rpc::TransactionForwardResult::Committed
            } else {
                super::rpc::TransactionForwardResult::Retry {
                    reason: "height decided before proposer result".into(),
                }
            }
        })
        .collect()
}

/// Process per-transaction results from the proposer's forward response.
/// Route the proposer's per-transaction verdicts: committed entries wait for
/// the local settler, rejections count toward the Byzantine threshold, and
/// transient misses retry. A rejection for a nonce THIS node has already
/// committed is treated as committed — a committed transaction cannot be
/// rejected, whatever a stale verdict says.
pub(crate) fn process_forward_results(
    batch: Vec<QueuedTransaction>,
    results: Vec<super::rpc::TransactionForwardResult>,
    proposer: i32,
    conn: &mut r2d2::PooledConnection<SqliteConnectionManager>,
    pool: &PendingPool,
) -> (Vec<QueuedTransaction>, DispatchOutcome) {
    let mut retries = Vec::new();
    let mut settle_locally = Vec::new();

    // One indexed read for the rejected subset: a verdict formed before the
    // block that carried our transaction is stale by the time it arrives.
    let rejected_nonces: Vec<_> = batch
        .iter()
        .zip(&results)
        .filter(|(_, r)| matches!(r, super::rpc::TransactionForwardResult::Rejected { .. }))
        .map(|(q, _)| q.tx.nonce.clone())
        .collect();
    let committed_here = if rejected_nonces.is_empty() {
        HashSet::new()
    } else {
        db::check_committed_nonces(conn, &rejected_nonces).unwrap_or_default()
    };

    for (queued, result) in batch.into_iter().zip(results) {
        match result {
            super::rpc::TransactionForwardResult::Committed => {
                // The PROPOSER's word — its local commit, not necessarily
                // ours. Submitters are promised decided-AND-applied-HERE
                // (RFC-018 S6), so resolution waits for the settler to see
                // the nonce in OUR committed_tx_nonces.
                settle_locally.push(queued);
            }
            super::rpc::TransactionForwardResult::Rejected { .. }
                if committed_here.contains(&queued.tx.nonce.to_string()) =>
            {
                tracing::debug!(
                    "proposer node {proposer} rejected nonce {} that is committed here — resolving as committed",
                    queued.tx.nonce
                );
                settle_locally.push(queued);
            }
            super::rpc::TransactionForwardResult::Rejected { reason } => {
                let mut rejecting_leaders = queued.rejecting_leaders;
                rejecting_leaders.insert(proposer);

                // Byzantine rejection threshold: one proposer's word isn't
                // final — retry via other proposers until f+1 agree.
                let current_height = {
                    let tx = conn.transaction().ok();
                    tx.and_then(|t| db::get_current_consensus_height(&t).ok())
                        .unwrap_or(0)
                };
                let validator_count = match db::get_validators_with_conn(conn, current_height) {
                    Ok(v) => v.len(),
                    Err(_) => {
                        let _ = queued
                            .notifier
                            .send(ConsensusResult::Failed("failed to get validators".into()));
                        continue;
                    }
                };

                let max_byzantine = max_byzantine_faults(validator_count);
                if rejecting_leaders.len() > max_byzantine {
                    let _ = queued.notifier.send(ConsensusResult::Rejected(reason));
                } else {
                    retries.push(QueuedTransaction {
                        tx: queued.tx,
                        notifier: queued.notifier,
                        rejecting_leaders,
                        transient_attempts: queued.transient_attempts,
                    });
                }
            }
            super::rpc::TransactionForwardResult::Retry { reason } => {
                // The proposer's committed state is past a regenesis start
                // this node has not caught up to: re-forwarding would only be
                // refused again until the boundary resolves. Hand the
                // submitter the retryable 503 now instead.
                if let Some(phase) = moratorium_phase(&reason) {
                    tracing::debug!(
                        "proposer node {proposer} refused a forward: regenesis {phase} in progress"
                    );
                    let _ = queued.notifier.send(ConsensusResult::Moratorium { phase });
                    continue;
                }
                tracing::debug!(
                    "Transient forward failure from proposer node {}: {}",
                    proposer,
                    reason
                );
                retries.push(QueuedTransaction {
                    tx: queued.tx,
                    notifier: queued.notifier,
                    rejecting_leaders: queued.rejecting_leaders,
                    transient_attempts: queued.transient_attempts,
                });
            }
        }
    }

    if !settle_locally.is_empty() {
        pool.stage_for_settle(settle_locally);
    }

    let outcome = if retries.is_empty() {
        DispatchOutcome::Resolved
    } else {
        DispatchOutcome::WaitForProgress
    };

    (retries, outcome)
}

/// Maximum number of Byzantine faults the network can tolerate.
/// For n ≤ 6: n/2 - 1 (relaxed mode)
/// For n > 6: (n-1)/3 (full BFT mode)
/// Need f+1 distinct leader rejections to confirm permanent rejection.
fn max_byzantine_faults(validator_count: usize) -> usize {
    if validator_count <= 6 {
        (validator_count / 2).saturating_sub(1)
    } else {
        (validator_count - 1) / 3
    }
}

#[cfg(test)]
mod preflight_resolution_tests {
    use super::*;

    fn entry() -> (QueuedTransaction, oneshot::Receiver<ConsensusResult>) {
        entry_with_attempts(0)
    }

    fn entry_with_attempts(
        attempts: u32,
    ) -> (QueuedTransaction, oneshot::Receiver<ConsensusResult>) {
        entry_with_nonce(hopnet_common::CustomUUID::new(None), attempts)
    }

    fn entry_with_nonce(
        nonce: hopnet_common::CustomUUID,
        attempts: u32,
    ) -> (QueuedTransaction, oneshot::Receiver<ConsensusResult>) {
        let tx = Transaction {
            rpc: crate::consensus::types::RpcCall {
                function: "test.noop".into(),
                payload: Vec::new(),
            },
            nonce,
            auth: crate::consensus::types::TxAuth::V1 {
                submitter: crate::consensus::types::SignedIdentity {
                    id: 1,
                    signature: ed25519_dalek::Signature::from_bytes(&[0u8; 64]),
                },
                user: None,
            },
        };
        let (mut queued, result_rx) = QueuedTransaction::new(tx);
        queued.transient_attempts = attempts;
        (queued, result_rx)
    }

    // Impact: a forwarder retries the moment a height decides without its
    // transaction, while the proposer still holds the original in its pool
    // (regenesis-cutover, 2026-09-27: the fourth node's join committed at
    // height 32 and the API answered 500). Two copies in one pool means the
    // second is a semantic duplicate at preflight.
    // Should: fold a same-nonce push into the staged entry, and into an
    // in-flight one, so the pool holds each nonce once.
    // Should: resolve every joined waiter with the entry's one outcome.
    // Should not: join entries whose nonces differ.
    #[tokio::test]
    async fn duplicate_nonce_joins_the_pooled_entry() {
        let pool = PendingPool::default();
        let nonce = hopnet_common::CustomUUID::new(None);
        let (first, first_rx) = entry_with_nonce(nonce.clone(), 0);
        let (retry, retry_rx) = entry_with_nonce(nonce.clone(), 0);
        let (other, other_rx) = entry();

        pool.push(first);
        pool.push(retry);
        pool.push(other);
        assert_eq!(
            pool.staged_len(),
            2,
            "the retry joined; the other nonce did not"
        );

        let mut taken = pool.take_for_proposal(10, usize::MAX);
        assert_eq!(taken.len(), 2);
        let joined = taken.remove(0);
        assert_eq!(joined.notifier.len(), 2);
        assert_eq!(taken[0].notifier.len(), 1);

        // In flight now; a third copy joins the in-flight entry.
        pool.mark_inflight(vec![joined], 7);
        let (late, late_rx) = entry_with_nonce(nonce, 0);
        pool.push(late);
        assert_eq!(pool.staged_len(), 0);
        assert_eq!(pool.inflight_len(), 1);

        let inflight = pool.inflight.lock().unwrap().drain(..).next().unwrap();
        assert_eq!(inflight.entry.notifier.len(), 3);
        pool.resolve_committed(inflight.entry, 9);
        for rx in [first_rx, retry_rx, late_rx] {
            assert!(matches!(
                rx.await.unwrap(),
                ConsensusResult::Committed { height: 9 }
            ));
        }
        pool.reject(taken.remove(0), "no".into());
        assert!(matches!(other_rx.await.unwrap(), ConsensusResult::Rejected(r) if r == "no"));
    }

    // Should: deliver one result to every waiter and report delivery even
    // when some receivers were dropped; report none when all were.
    #[tokio::test]
    async fn notifiers_fan_out_and_ignore_dropped_receivers() {
        let (a_tx, a_rx) = oneshot::channel();
        let (b_tx, b_rx) = oneshot::channel();
        let (c_tx, c_rx) = oneshot::channel();
        drop(b_rx);
        let mut n = Notifiers::one(a_tx);
        n.join(Notifiers::one(b_tx));
        n.join(Notifiers::one(c_tx));
        assert!(n.send(ConsensusResult::Failed("x".into())));
        assert!(matches!(a_rx.await.unwrap(), ConsensusResult::Failed(_)));
        assert!(matches!(c_rx.await.unwrap(), ConsensusResult::Failed(_)));

        let (d_tx, d_rx) = oneshot::channel();
        drop(d_rx);
        assert!(!Notifiers::one(d_tx).send(ConsensusResult::Rejected("y".into())));
    }

    // Impact: this routing is what keeps a transient SQLITE_BUSY during the
    // proposer's preflight from reaching an rsync client as 409 -> EEXIST
    // (observed data loss: silently dropped files during a live migration).
    // Should: restage a transiently-failed transaction instead of rejecting it.
    // Should: count the restage against the entry's transient budget.
    // Should not: notify the submitter while restages remain available.
    #[test]
    fn transient_preflight_failure_restages() {
        let (e, mut rx) = entry();
        let resolved = resolve_preflight_verdicts(
            vec![e],
            vec![(0, RejectReason::Transient("DatabaseBusy".into()))],
            vec![],
            MAX_TRANSIENT_RESTAGES,
        );
        assert_eq!(resolved.restage.len(), 1);
        assert_eq!(resolved.restage[0].transient_attempts, 1);
        assert!(resolved.reject.is_empty() && resolved.fail.is_empty());
        assert!(rx.try_recv().is_err(), "submitter must still be waiting");
    }

    // Impact: an immortal restaged entry would block the regenesis drain
    // invariant and age into a spurious staleness rejection ~50min later.
    // Should: fail (not reject) an entry whose restage budget is exhausted,
    // so the submitter sees a retryable 503, never a semantic 409.
    #[test]
    fn exhausted_transient_budget_fails_instead_of_rejecting() {
        let (e, mut rx) = entry_with_attempts(MAX_TRANSIENT_RESTAGES);
        let resolved = resolve_preflight_verdicts(
            vec![e],
            vec![(0, RejectReason::Transient("DatabaseBusy".into()))],
            vec![],
            MAX_TRANSIENT_RESTAGES,
        );
        assert!(resolved.restage.is_empty());
        assert_eq!(resolved.fail.len(), 1);
        let (entry, reason) = resolved.fail.into_iter().next().unwrap();
        assert!(reason.contains("transient storage contention"));
        drop(entry);
        assert!(rx.try_recv().is_err(), "resolution is the caller's job");
    }

    // Should: reject a permanently-failed transaction with its reason.
    // Should: resolve an already-committed nonce as committed, not rejected.
    // Should: route untouched entries to inflight.
    #[test]
    fn permanent_committed_and_clean_entries_route_correctly() {
        let (a, _rx_a) = entry();
        let (b, _rx_b) = entry();
        let (c, _rx_c) = entry();
        let resolved = resolve_preflight_verdicts(
            vec![a, b, c],
            vec![
                (0, RejectReason::Permanent("membership guard: nope".into())),
                (1, RejectReason::AlreadyCommitted),
            ],
            vec![],
            MAX_TRANSIENT_RESTAGES,
        );
        assert_eq!(resolved.reject.len(), 1);
        assert_eq!(resolved.reject[0].1, "membership guard: nope");
        assert_eq!(resolved.committed.len(), 1);
        assert_eq!(resolved.inflight.len(), 1);
        assert!(resolved.restage.is_empty() && resolved.fail.is_empty());
    }

    // Should: restage solo-block deferrals without consuming transient budget.
    #[test]
    fn deferred_entries_restage_without_budget_charge() {
        let (e, _rx) = entry();
        let resolved = resolve_preflight_verdicts(vec![e], vec![], vec![0], MAX_TRANSIENT_RESTAGES);
        assert_eq!(resolved.restage.len(), 1);
        assert_eq!(resolved.restage[0].transient_attempts, 0);
    }

    // Should: report Failed (503 path) to the submitter when the pool fails an
    // entry, and Rejected (409 path) when it rejects one.
    #[tokio::test]
    async fn pool_fail_and_reject_send_distinct_results() {
        let pool = PendingPool::default();
        let (e1, rx1) = entry();
        let (e2, rx2) = entry();
        pool.fail(e1, "contention".into());
        pool.reject(e2, "occupied".into());
        assert!(matches!(rx1.await, Ok(ConsensusResult::Failed(_))));
        assert!(matches!(rx2.await, Ok(ConsensusResult::Rejected(_))));
    }

    // Impact: restaged entries must retry at the very next height — appended
    // entries would starve behind a deep queue and time out at the client.
    // Should: prepend restaged entries ahead of already-queued work.
    #[test]
    fn restage_prepends_to_the_front_of_the_queue() {
        let pool = PendingPool::default();
        let (queued_first, _r1) = entry();
        let (restaged, _r2) = entry();
        let marker = restaged.tx.nonce.to_string();
        pool.push(queued_first);
        pool.restage(vec![restaged]);
        let taken = pool.take_for_proposal(2, usize::MAX);
        assert_eq!(taken.len(), 2);
        assert_eq!(taken[0].tx.nonce.to_string(), marker);
    }

    fn entry_with_payload(bytes: usize) -> QueuedTransaction {
        let (mut queued, _rx) = entry();
        queued.tx.rpc.payload = vec![0u8; bytes];
        queued
    }

    // Should: keep the longest prefix within both the count and the byte
    // budget.
    // Should: keep a lone oversized first item rather than nothing, so one
    // big entry is judged instead of wedging everything behind it.
    #[test]
    fn budgeted_prefix_respects_count_and_bytes() {
        assert_eq!(budgeted_prefix_len([3, 3, 3].into_iter(), 10, 7), 2);
        assert_eq!(budgeted_prefix_len([3, 3, 3].into_iter(), 1, 100), 1);
        assert_eq!(budgeted_prefix_len([50, 1].into_iter(), 10, 7), 1);
        assert_eq!(budgeted_prefix_len(std::iter::empty(), 10, 7), 0);
    }

    // Impact: a proposal travels as one gossip frame that every peer
    // refuses above 8 MiB on receive; a count-only take let a hundred
    // multi-hundred-KB entries build an unsendable block, re-proposed
    // forever.
    // Should: take staged entries only up to the byte budget, in order,
    // leaving the rest staged for the next height.
    #[test]
    fn proposal_take_stops_at_the_byte_budget() {
        let pool = PendingPool::default();
        for _ in 0..3 {
            pool.push(entry_with_payload(2 * 1024 * 1024));
        }
        let taken = pool.take_for_proposal(MAX_BATCH_SIZE, BATCH_BYTE_BUDGET);
        assert_eq!(taken.len(), 2);
        assert_eq!(pool.staged_len(), 1);
        assert!(
            taken.iter().map(|q| tx_wire_bytes(&q.tx)).sum::<usize>() <= BATCH_BYTE_BUDGET,
            "taken entries exceed the budget"
        );
    }
}
