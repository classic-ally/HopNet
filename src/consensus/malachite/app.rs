//! `HopNetApplication`: the application seam between the Malachite host and
//! HopNet's transaction dispatch, plus the proposer's value builder.

use std::collections::HashMap;
use std::ops::DerefMut;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior};

use hopnet_consensus::Round;
use hopnet_consensus::codec::WireCommitCertificate;
use hopnet_consensus::context::{Height, HopNetValidatorSet, Validator};
use hopnet_consensus::store::SqliteStorage;
use hopnet_consensus::traits::{Application, ApplyError, ValidationOrigin, ValidationVerdict};
use hopnet_consensus::types as engine;

use crate::AppState;
use crate::DISPATCH_TABLE;
use crate::consensus::dispatch::{
    MAX_TRANSACTION_AGE, PROPOSAL_AGE_MARGIN, process_transaction, process_transactions,
};
use crate::consensus::types::{Transaction, Transactions};
use crate::db::consensus as db;

// ---------------------------------------------------------------------------
// Application impl

/// The application seam. Deterministic by construction: every verdict is a
/// function of the block and committed DB state (the same on every node).
pub struct HopNetApplication {
    app_state: AppState,
    /// Dedicated connection for shell-thread reads (validator sets). The
    /// engine must NEVER compete for a pool checkout: validator_set runs on
    /// the shell thread, where a missed checkout is fatal (the shell aborts
    /// the process on panic — that was the image-11 crash under burst load).
    conn: r2d2::PooledConnection<r2d2_sqlite::SqliteConnectionManager>,
}

impl HopNetApplication {
    pub fn new(
        app_state: AppState,
        conn: r2d2::PooledConnection<r2d2_sqlite::SqliteConnectionManager>,
    ) -> Self {
        Self { app_state, conn }
    }

    /// Rule-8 validation: structural checks, parent linkage, per-transaction
    /// signatures (node + user), then the execute=false handler dry-run — the
    /// same checks the bespoke engine's Ballot verification performed.
    ///
    /// Time-dependent checks (nonce staleness, committed-nonce dedup) run
    /// only for LIVE proposals: a syncing node replaying old history would
    /// otherwise reject every block past the staleness window.
    fn validate_inner(
        &self,
        height: Height,
        block: &engine::Block,
        db_tx: &rusqlite::Transaction<'_>,
        origin: ValidationOrigin,
    ) -> Result<(), ValidateFailure> {
        block.verify().map_err(|e| format!("block hash: {e:?}"))?;
        if block.data.height != height.0 {
            return Err(format!(
                "height mismatch: block {} vs consensus {}",
                block.data.height, height.0
            )
            .into());
        }

        // Solo-block rule (RFC-CONSENSUS-002 membership transitions;
        // RFC-019 S5 regenesis commit): structural, both origins.
        check_solo_membership(
            block
                .data
                .transactions
                .iter()
                .map(|t| t.rpc.function.as_str()),
            block.data.transactions.len(),
        )?;

        // Regenesis boundary checks (RFC-019 S5).
        let regenesis = crate::db::regenesis::read_regenesis_state(db_tx)
            .map_err(|e| format!("regenesis state: {e:?}"))?;
        // Nothing decides past the seal — the vote-time belt to the
        // engine-halt suspenders (seal contract item 1).
        if regenesis.phase == crate::db::regenesis::RegenesisPhase::Sealed {
            return Err("epoch is sealed: no further block may decide".into());
        }
        for tx in block.data.transactions.iter() {
            if tx.rpc.function != "regenesis_commit" {
                continue;
            }
            let Ok((commit, _)) = bincode::serde::decode_from_slice::<
                crate::regenesis::RegenesisCommit,
                _,
            >(&tx.rpc.payload, bincode::config::standard()) else {
                return Err("undecodable regenesis_commit payload".into());
            };
            // The payload's terminal height binds to the actual block
            // height — deterministic, both origins (no in-apply height
            // read anywhere).
            if commit.seal_height != block.data.height {
                return Err(format!(
                    "regenesis commit seal_height {} != block height {}",
                    commit.seal_height, block.data.height
                )
                .into());
            }
            // The target must be the one THIS node has committed from
            // `regenesis_start`. Deterministic and safe at both origins:
            // it reads committed state inside the same transaction, not a
            // live recompute, so a replaying node reaches the same verdict.
            // This is what makes the value quorum-bound rather than
            // proposer-asserted, and it is the only reason a joiner can
            // trust `required_version_code` in a peer-supplied record.
            let committed_target = crate::db::regenesis::read_regenesis_state(db_tx)
                .map_err(|e| format!("regenesis state: {e:?}"))?
                .target_version_code;
            if committed_target != Some(commit.target_version_code) {
                return Err(format!(
                    "regenesis commit target {} != committed target {:?}",
                    commit.target_version_code, committed_target
                )
                .into());
            }
            if origin == ValidationOrigin::Live {
                // Own-drain check first: refuse to seal past work this node
                // has accepted but not yet seen decided (one dissenting
                // vote, not a veto — protects the drain promise). A refusal
                // needs no artifact.
                let pool = self.app_state.consensus_queue.pending_pool();
                if pool.staged_len() > 0 || pool.inflight_len() > 0 {
                    return Err(format!(
                        "own pool not drained (staged {}, inflight {}): refusing to seal",
                        pool.staged_len(),
                        pool.inflight_len()
                    )
                    .into());
                }
                // Vote-iff-match (Rule-8, RFC-013 precedent): the canonical
                // snapshot ARTIFACT over OWN state at this height, voted on
                // only at a byte-identity match. A quorum deciding despite
                // our mismatch means our replica is the anomaly (divergence
                // surfacing, not being caused). Never at Sync — decided is
                // decided, and the certificate carries the quorum's word.
                // The hash is this node's own, precomputed at this tip off
                // the shell (`regenesis::artifact_cache`); while that
                // computation is still running the vote is undetermined, so
                // the shell never stalls for minutes on a second one.
                let started = std::time::Instant::now();
                let computed =
                    self.app_state
                        .artifact_cache
                        .at_tip(db_tx)
                        .map_err(|e| match e {
                            crate::db::DatabaseError::Transient(code) => {
                                ValidateFailure::Transient(format!(
                                    "vote-iff-match snapshot: {code:?}"
                                ))
                            }
                            other => ValidateFailure::Semantic(format!(
                                "vote-iff-match snapshot: {other:?}"
                            )),
                        })?;
                let Some((_, local)) = computed else {
                    return Err(ValidateFailure::Transient(
                        "vote-iff-match: seal artifact still being computed at this tip".into(),
                    ));
                };
                tracing::info!(
                    height = height.0,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "vote-iff-match: seal artifact compared"
                );
                if local.as_bytes() != commit.snapshot_hash.as_slice() {
                    return Err(format!(
                        "vote-iff-match: local artifact {} != proposed {}",
                        local.to_hex(),
                        hopnet_common::Blake3Hash::from_bytes(commit.snapshot_hash).to_hex()
                    )
                    .into());
                }
            }
        }

        // Parent linkage: must extend the last decided block exactly.
        let last: Option<Vec<u8>> = db_tx
            .query_row(
                "SELECT block_hash FROM decided_blocks ORDER BY height DESC LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| db_failure("parent lookup", &e))?;
        let parent = block.data.parent_hash.map(|h| h.as_bytes().to_vec());
        if parent != last {
            return Err("parent hash does not extend the decided chain".into());
        }

        // Per-transaction signature verification against the registered
        // keys, under this epoch's chain id. A decided block being replayed
        // may carry format 1: its certificate judges it.
        let verifier = TxVerifier::load(db_tx)?;
        for tx in block.data.transactions.iter() {
            match origin {
                ValidationOrigin::Live => verifier.check_new(tx)?,
                ValidationOrigin::Sync => verifier.check_signatures(tx)?,
            }
        }

        // Time-dependent checks — live proposals only.
        if origin == ValidationOrigin::Live {
            let now = chrono::Utc::now();
            let mut dedup = db_tx
                .prepare_cached("SELECT 1 FROM committed_tx_nonces WHERE nonce = ?")
                .map_err(|e| db_failure("nonce dedup", &e))?;
            for tx in block.data.transactions.iter() {
                if let Some(created_at) = tx.nonce.extract_timestamp()
                    && now - created_at > MAX_TRANSACTION_AGE
                {
                    return Err(format!("stale transaction {}", tx.rpc.function).into());
                }
                let committed = dedup
                    .exists([tx.nonce.to_string()])
                    .map_err(|e| db_failure("nonce dedup", &e))?;
                if committed {
                    return Err("already-committed nonce (leader replay)".into());
                }
            }

            // Subjective membership guards (RFC-CONSENSUS-002 S4): each
            // Live approver attests from its OWN evidence. Never at Sync —
            // a fresh node must not wedge on a vote-out it cannot
            // re-derive.
            for tx in block.data.transactions.iter() {
                if crate::consensus::handlers::is_membership_tx(&tx.rpc.function) {
                    crate::consensus::membership_guards::subjective_membership_check(
                        &self.app_state,
                        db_tx,
                        &tx.rpc.function,
                        &tx.rpc.payload,
                        tx.submitter_node(),
                    )
                    .map_err(|e| format!("membership guard ({}): {e}", tx.rpc.function))?;
                }
            }
        }

        // Handler dry-run (execute=false) — deterministic, both origins,
        // EXCEPT for transient storage contention, which is node-local and
        // non-deterministic: it must surface as Undetermined, never as a
        // verdict (the ":258 deterministic" assumption this used to violate).
        let candidate_height = height.0;
        for tx in block.data.transactions.iter() {
            process_transaction(tx, &self.app_state, false, candidate_height, db_tx).map_err(
                |e| match e {
                    crate::db::DatabaseError::Transient(code) => ValidateFailure::Transient(
                        format!("handler validation ({}): {code:?}", tx.rpc.function),
                    ),
                    other => ValidateFailure::Semantic(format!(
                        "handler validation ({}): {other:?}",
                        tx.rpc.function
                    )),
                },
            )?;
        }
        // RFC-STORAGE-003: the view-transition memo is part of the block's
        // apply; derive it in the dry-run too so a later transaction in the
        // same proposal validates against the state apply will produce. A
        // derivation failure is node-local (DB), never a verdict.
        crate::storage_host::substrate_host::record_view_transition(db_tx, candidate_height)
            .map_err(|e| ValidateFailure::Transient(format!("view transition memo: {e}")))?;
        Ok(())
    }
}

/// Why validate_inner could not accept a block: a semantic judgement
/// (deterministic, safe to vote on) vs a transient node-local storage
/// condition (not a judgement at all — the host retries it).
#[derive(Debug)]
enum ValidateFailure {
    Transient(String),
    Semantic(String),
}

/// A raw SQLite failure on one of validate_inner's own reads: a storage
/// infrastructure code (contention, disk full, unopenable file, I/O) is not
/// a judgement on the block and surfaces as Transient; anything else keeps
/// the legacy semantic verdict.
fn db_failure(what: &str, e: &rusqlite::Error) -> ValidateFailure {
    if hopnet_common::db_impl::sqlite_error_is_infrastructure(e) {
        ValidateFailure::Transient(format!("{what}: {e}"))
    } else {
        ValidateFailure::Semantic(format!("{what}: {e}"))
    }
}

// Every legacy string error inside validate_inner is a semantic judgement;
// only the classified handler dry-run and the node's own reads (through
// `db_failure`) produce Transient.
impl From<String> for ValidateFailure {
    fn from(reason: String) -> Self {
        ValidateFailure::Semantic(reason)
    }
}

impl From<&str> for ValidateFailure {
    fn from(reason: &str) -> Self {
        ValidateFailure::Semantic(reason.to_string())
    }
}

type SigKeys = HashMap<i32, hopnet_crypto::PublicKeyBundle>;

/// The signature check every live transaction must pass, against committed
/// state: this epoch's chain id and the registered keys. The validator, the
/// proposer and the forward receiver share it: whatever one lets through and
/// another refuses costs the proposer its whole block.
pub(crate) struct TxVerifier {
    chain_id: engine::Blake3Hash,
    node_keys: SigKeys,
    /// Every key a user may sign with, newest first: work signed just before a
    /// rotation still applies after it.
    user_keys: HashMap<i32, Vec<hopnet_crypto::PublicKeyBundle>>,
}

impl TxVerifier {
    fn load(conn: &Connection) -> Result<Self, ValidateFailure> {
        Ok(Self {
            chain_id: hopnet_consensus::store::chain_id(conn)
                .map_err(|e| db_failure("chain id", &e))?
                .ok_or("no consensus genesis installed")?,
            node_keys: node_sig_keys(conn).map_err(|e| db_failure("node keys", &e))?,
            user_keys: user_sig_keys(conn).map_err(|e| db_failure("user keys", &e))?,
        })
    }

    /// The verifier for work this node is about to pool or propose.
    pub(crate) fn for_new_work(conn: &Connection) -> Result<Self, String> {
        Self::load(conn).map_err(|e| match e {
            ValidateFailure::Transient(reason) | ValidateFailure::Semantic(reason) => reason,
        })
    }

    /// Both signatures under this chain. Format-1 signatures bind neither
    /// chain nor nonce, so nothing new may carry one.
    pub(crate) fn check_new(&self, tx: &Transaction) -> Result<(), String> {
        if !tx.is_chain_bound() {
            return Err(format!("transaction {} is format 1", tx.rpc.function));
        }
        self.check_signatures(tx)
    }

    fn check_signatures(&self, tx: &Transaction) -> Result<(), String> {
        let node_id = tx.submitter_node();
        let key = self
            .node_keys
            .get(&node_id)
            .ok_or_else(|| format!("unknown submitter node {node_id}"))?;
        tx.verify_signature(&self.chain_id, key)
            .map_err(|_| format!("bad node signature (node {node_id})"))?;
        if let Some(user_id) = tx.user_id() {
            let keys = self
                .user_keys
                .get(&user_id)
                .ok_or_else(|| format!("unknown user {user_id}"))?;
            if !keys
                .iter()
                .any(|key| tx.verify_user_signature(&self.chain_id, key).is_ok())
            {
                return Err(format!("bad user signature (user {user_id})"));
            }
        }
        Ok(())
    }
}

/// Every node's current signing key.
fn node_sig_keys(conn: &Connection) -> Result<SigKeys, rusqlite::Error> {
    // Ascending, so that a later generation replaces an earlier one.
    conn.prepare_cached(
        "SELECT node_id, public_key FROM node_keys WHERE purpose = 'sig' ORDER BY generation",
    )?
    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
    .collect()
}

/// Every user's live signing keys, newest first.
fn user_sig_keys(
    conn: &Connection,
) -> Result<HashMap<i32, Vec<hopnet_crypto::PublicKeyBundle>>, rusqlite::Error> {
    let mut stmt = conn.prepare_cached(
        "SELECT user_id, public_key FROM user_keys
         WHERE purpose = 'sig' AND revoked_height IS NULL ORDER BY generation DESC",
    )?;
    let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
    let mut keys: HashMap<i32, Vec<_>> = HashMap::new();
    for row in rows {
        let (user_id, key) = row?;
        keys.entry(user_id).or_default().push(key);
    }
    Ok(keys)
}

impl<C: DerefMut<Target = Connection> + 'static> Application<SqliteStorage<C>>
    for HopNetApplication
{
    fn validate_block(
        &mut self,
        height: Height,
        block: &engine::Block,
        tx: &mut rusqlite::Transaction<'_>,
        origin: ValidationOrigin,
    ) -> ValidationVerdict {
        match self.validate_inner(height, block, tx, origin) {
            Ok(()) => ValidationVerdict::Valid,
            Err(ValidateFailure::Transient(reason)) => {
                // Not a verdict: the host retries this on an IMMEDIATE
                // transaction before anything reaches a vote.
                tracing::warn!(height = height.0, "validation undetermined: {reason}");
                ValidationVerdict::Undetermined(reason)
            }
            Err(ValidateFailure::Semantic(reason)) => {
                tracing::warn!(height = height.0, "block rejected: {reason}");
                ValidationVerdict::Invalid
            }
        }
    }

    fn apply_block(
        &mut self,
        height: Height,
        block: &engine::Block,
        tx: &mut rusqlite::Transaction<'_>,
    ) -> Result<(), ApplyError> {
        // execute=true: dispatch-table application + nonce insertion, in the
        // host's decide transaction. Staleness/dedup checks are validation-
        // time only (execute skips them so sync can replay old blocks).
        // A handler's SQLITE_BUSY is contention, not a verdict on the block:
        // the host rolls the decide back and retries it.
        let decided_height = height.0;
        process_transactions(
            &block.data.transactions,
            &self.app_state,
            true,
            decided_height,
            tx,
        )
        .map_err(|e| {
            let message = format!("apply at height {}: {e:?}", height.0);
            if matches!(e, crate::db::DatabaseError::Transient(_)) {
                ApplyError::transient(message)
            } else {
                ApplyError::permanent(message)
            }
        })?;
        // RFC-STORAGE-003: memoize the storage view if this block moved it
        // (same derivation the dry-run performed, so the row matches).
        crate::storage_host::substrate_host::record_view_transition(tx, decided_height)
            .map(|_| ())
            .map_err(|e| {
                let message = format!("view transition at height {}: {e}", height.0);
                if matches!(e, hopnet_storage::StorageError::Transient(_)) {
                    ApplyError::transient(message)
                } else {
                    ApplyError::permanent(message)
                }
            })
    }

    fn validator_set(&mut self, height: Height) -> HopNetValidatorSet {
        let nodes = hopnet_consensus::validators::get_validators(&self.conn, height.0)
            .expect("validator query");
        HopNetValidatorSet::new(
            nodes
                .into_iter()
                .map(|n| Validator::new(n.node_id, n.pubkey))
                .collect(),
        )
    }

    fn sealed_after(&mut self, _height: Height, block: &engine::Block) -> bool {
        // A decided commit block applied successfully, so the epoch IS
        // sealed — the engine parks at the terminal height (RFC-019).
        block
            .data
            .transactions
            .iter()
            .any(|t| t.rpc.function == "regenesis_commit")
    }

    fn on_decided(&mut self, height: Height, block: &engine::Block, cert: &WireCommitCertificate) {
        tracing::debug!(height = height.0, "block decided (malachite engine)");

        // Contribution evidence (RFC-CONSENSUS-001 Evidence & validation):
        // each signature in a committed certificate is the mesh's ledger
        // entry that this node's vote counted. A signer at height h has
        // decided h, so the certificate height doubles as
        // last_known_height. Shell thread: lock-only, no await, no DB.
        for (node_id, _sig) in cert.signatures.iter() {
            self.app_state
                .evidence
                .record_contact_with_height(*node_id, cert.height);
        }

        // RFC-019 S5: the commit block seals the epoch — run the
        // node-local seal work (durable marker + snapshot artifact) OFF
        // the shell thread (this hook is non-blocking only). Idempotent
        // by construction: a crash before completion recomputes from
        // sealed local state on the next boot.
        if block
            .data
            .transactions
            .iter()
            .any(|t| t.rpc.function == "regenesis_commit")
        {
            let app_state = self.app_state.clone();
            let seal_height = height.0;
            std::thread::spawn(move || {
                crate::regenesis::seal::run_seal_work(&app_state, seal_height);
            });
        }

        // Distribution kick (RFC-014/017): every registered projection
        // reports which blob ids this decided block commits (a pure decode
        // of its OWN envelopes — the host no longer knows any payload
        // shape); each id goes to the global distribution queue. Runs on
        // the shell thread — NON-BLOCKING ONLY (unbounded send; no DB, no
        // awaits).
        let Some(storage) = self.app_state.storage.get() else {
            return;
        };
        for tx in block.data.transactions.iter() {
            for projection in crate::projections::manifests() {
                for blob_id in projection.committed_blob_ids(&tx.rpc.function, &tx.rpc.payload) {
                    storage.notify_blob_committed(blob_id);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Value builder (proposer path)

/// Result of building a proposal value.
/// Solo-block selection (proposer side): if any solo-riding transaction
/// (membership transition, regenesis commit) is among the candidates,
/// keep the FIRST one alone; every other candidate is deferred to a
/// later height — restaged, not rejected (RFC-CONSENSUS-002: joint
/// constraints are invisible to per-tx validation, so the block shape
/// carries them; RFC-019 S5: the final block's certificate IS the
/// snapshot certificate).
pub fn solo_block_deferrals(functions: &[&str]) -> Vec<usize> {
    match functions
        .iter()
        .position(|f| crate::consensus::handlers::requires_solo_block(f))
    {
        Some(keep) => (0..functions.len()).filter(|&i| i != keep).collect(),
        None => Vec::new(),
    }
}

/// Solo-block shape check (validation side): structural and deterministic —
/// BOTH origins. A proposer that packs a solo-riding transaction with
/// anything else (or two of them) is rejected outright.
pub fn check_solo_membership<'a>(
    functions: impl Iterator<Item = &'a str>,
    total: usize,
) -> Result<(), String> {
    let n = functions
        .filter(|f| crate::consensus::handlers::requires_solo_block(f))
        .count();
    if n > 1 {
        return Err("more than one solo-riding transaction in block".into());
    }
    if n == 1 && total > 1 {
        return Err("solo-riding transaction must ride alone".into());
    }
    Ok(())
}

pub struct BuiltValue {
    pub block: engine::Block,
    /// (index into `candidates`, typed verdict) for transactions dropped by
    /// preflight — see [`crate::consensus::queue::RejectReason`] for routing.
    pub rejected: Vec<(usize, crate::consensus::queue::RejectReason)>,
    /// Candidate indices deferred by the solo-block rule (restage, don't
    /// reject: they are valid, just not allowed to share this block).
    pub deferred: Vec<usize>,
}

/// Build the proposer's block for (height, round) from candidate transactions:
/// committed-nonce dedup, then a SAVEPOINT preflight (execute=false, each tx
/// validating against cumulative prior state) under the write gate — the
/// bespoke leader path's logic — then parent linkage to the decided tip.
pub fn build_value(
    app_state: &AppState,
    conn: &mut r2d2::PooledConnection<r2d2_sqlite::SqliteConnectionManager>,
    height: Height,
    round: Round,
    candidates: Vec<Transaction>,
) -> Result<BuiltValue, String> {
    build_value_with_budget(
        app_state,
        conn,
        height,
        round,
        candidates,
        PREFLIGHT_LOCK_BUDGET,
    )
}

/// How long the preflight may hold the database's write lock before it stops
/// admitting candidates. The dry-run runs inside an IMMEDIATE transaction on
/// this connection, and every other writer on the node — the consensus
/// shell's own WAL appends first among them — waits behind it; on a cold cache
/// a single large page took the hold past 15 s (2026-10-01). Past the budget
/// the remaining candidates are deferred to the next block, exactly like a
/// solo-block deferral: proposer-local block shaping, validation untouched.
/// The first candidate is always admitted, so a block still forms.
const PREFLIGHT_LOCK_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);

/// `build_value` with an explicit preflight lock budget (tests drive the
/// time-box with a zero budget).
pub(crate) fn build_value_with_budget(
    app_state: &AppState,
    conn: &mut r2d2::PooledConnection<r2d2_sqlite::SqliteConnectionManager>,
    height: Height,
    round: Round,
    candidates: Vec<Transaction>,
    lock_budget: std::time::Duration,
) -> Result<BuiltValue, String> {
    let mut rejected = Vec::new();

    // Committed-nonce dedup: already-committed transactions are DONE, not
    // rejected — the caller resolves their notifiers as committed.
    let nonces: Vec<_> = candidates.iter().map(|t| t.nonce.clone()).collect();
    let committed = db::check_committed_nonces(conn, &nonces).unwrap_or_default();

    // Staleness: every Live validator rejects a block carrying a transaction
    // older than MAX_TRANSACTION_AGE, so proposing one only burns the round —
    // and the entry comes back for the next. Two proposers each holding a
    // stale validator_vote_out rejected each other's blocks for 29 rounds
    // until restarted. Judged before the solo-block rule so a stale
    // membership transition cannot hold the solo slot either.
    let now = chrono::Utc::now();
    let max_proposable_age = MAX_TRANSACTION_AGE - PROPOSAL_AGE_MARGIN;

    // Signatures: whatever the validators would refuse costs the block it rides
    // in, and every block after it while it stays pooled. Checked before the
    // write lock below is taken.
    let verifier = TxVerifier::for_new_work(conn)?;

    let mut survivors: Vec<(usize, &Transaction)> = Vec::new();
    for (i, tx) in candidates.iter().enumerate() {
        if committed.contains(&tx.nonce.to_string()) {
            rejected.push((i, crate::consensus::queue::RejectReason::AlreadyCommitted));
        } else if tx.rpc.payload.len() > crate::consensus::queue::MAX_TX_PAYLOAD_BYTES {
            // Admission refuses these at submit; a forwarded one (forwarding
            // skips admission) or one from an older node must still never
            // be proposed — no block carrying it fits a frame.
            rejected.push((
                i,
                crate::consensus::queue::RejectReason::Permanent(format!(
                    "transaction too large: {} payload is {} bytes (limit {})",
                    tx.rpc.function,
                    tx.rpc.payload.len(),
                    crate::consensus::queue::MAX_TX_PAYLOAD_BYTES
                )),
            ));
        } else if let Some(age) = tx
            .nonce
            .extract_timestamp()
            .map(|created_at| now - created_at)
            .filter(|age| *age > max_proposable_age)
        {
            rejected.push((
                i,
                crate::consensus::queue::RejectReason::Permanent(format!(
                    "stale transaction {} (age {}s, proposable up to {}s)",
                    tx.rpc.function,
                    age.num_seconds(),
                    max_proposable_age.num_seconds()
                )),
            ));
        } else if let Err(reason) = verifier.check_new(tx) {
            tracing::warn!(
                height = height.0,
                function = %tx.rpc.function,
                "dropped a transaction the validators would refuse: {reason}"
            );
            rejected.push((i, crate::consensus::queue::RejectReason::Permanent(reason)));
        } else {
            survivors.push((i, tx));
        }
    }

    // Solo-block rule: a membership transition proposes alone; everything
    // else waits for the next height (restaged by the caller). Before the
    // preflight so deferred txs cost no SAVEPOINT dry-runs and are judged
    // fresh at their own height.
    let mut deferred: Vec<usize> = Vec::new();
    {
        let funcs: Vec<&str> = survivors
            .iter()
            .map(|(_, t)| t.rpc.function.as_str())
            .collect();
        let slots = solo_block_deferrals(&funcs);
        if !slots.is_empty() {
            let slot_set: std::collections::HashSet<usize> = slots.into_iter().collect();
            let mut kept = Vec::with_capacity(1);
            for (slot, entry) in survivors.into_iter().enumerate() {
                if slot_set.contains(&slot) {
                    deferred.push(entry.0);
                } else {
                    kept.push(entry);
                }
            }
            survivors = kept;
        }
    }

    // SAVEPOINT preflight (dry run, rolled back wholesale).
    let preflight_started = std::time::Instant::now();
    let mut deferred_by_budget: Vec<usize> = Vec::new();
    {
        let _wg = app_state.write_gate.guard();
        let db_tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| format!("preflight tx: {e}"))?;
        let mut failed = Vec::new();
        for (slot, (i, tx)) in survivors.iter().enumerate() {
            // Time-box: once the lock has been held past the budget, the
            // rest of the candidates wait for the next block rather than
            // extend the hold (see PREFLIGHT_LOCK_BUDGET).
            if slot > 0 && preflight_started.elapsed() > lock_budget {
                deferred_by_budget.push(*i);
                continue;
            }
            // Proposer-side subjective membership guard (RFC-CONSENSUS-002
            // S4): the proposer never re-validates its own block through
            // validate_inner, so this is its Live attestation — and it
            // keeps us from proposing blocks the mesh would nil-vote.
            if crate::consensus::handlers::is_membership_tx(&tx.rpc.function)
                && let Err(reason) =
                    crate::consensus::membership_guards::subjective_membership_check(
                        app_state,
                        &db_tx,
                        &tx.rpc.function,
                        &tx.rpc.payload,
                        tx.submitter_node(),
                    )
            {
                failed.push((
                    *i,
                    crate::consensus::queue::RejectReason::Permanent(format!(
                        "membership guard: {reason}"
                    )),
                ));
                continue;
            }
            let sp = format!("preflight_{slot}");
            if db_tx.execute_batch(&format!("SAVEPOINT {sp}")).is_err() {
                failed.push((
                    *i,
                    crate::consensus::queue::RejectReason::Permanent("savepoint error".into()),
                ));
                continue;
            }
            let verdict = match DISPATCH_TABLE.get(tx.rpc.function.as_str()) {
                Some(handler) => {
                    // Seam boundary (RFC-015): same narrowing as
                    // dispatch::process_transaction.
                    let meta = crate::handlers::TxMeta {
                        function: &tx.rpc.function,
                        payload: &tx.rpc.payload,
                        submitter_node: tx.submitter_node(),
                        user_id: tx.user_id(),
                        user_key: tx.user_key(),
                    };
                    let notifier = crate::handlers::HostNotifier {
                        test_mode: app_state.test_mode,
                        change_tx: app_state.change_tx.clone(),
                    };
                    // execute=false here — the scheduler is never invoked
                    // during preflight; constructed for ctx uniformity.
                    let scheduler = crate::handlers::HostWorkScheduler {
                        app_state: app_state.clone(),
                    };
                    let ctx = crate::handlers::HandlerCtx {
                        fragments_dir: &app_state.fragments_dir,
                        node_id: app_state.node_id.get().copied(),
                        // Mempool preflight — no block context.
                        height: 0,
                        notifier: &notifier,
                        work: &scheduler,
                    };
                    // Classification seam: a transient storage error is not a
                    // verdict on the transaction — it restages instead of
                    // reaching the submitter as TxSubmitError::Rejected (409).
                    handler.process(&meta, false, &ctx, &db_tx).map_err(|e| {
                        use crate::consensus::queue::RejectReason;
                        match e {
                            crate::db::DatabaseError::Transient(code) => {
                                RejectReason::Transient(format!("{code:?}"))
                            }
                            other => RejectReason::Permanent(format!("{other:?}")),
                        }
                    })
                }
                None => Err(crate::consensus::queue::RejectReason::Permanent(format!(
                    "no handler: {}",
                    tx.rpc.function
                ))),
            };
            match verdict {
                Ok(()) => {
                    let _ = db_tx.execute_batch(&format!("RELEASE {sp}"));
                }
                Err(reason) => {
                    let _ = db_tx.execute_batch(&format!("ROLLBACK TO {sp}"));
                    let _ = db_tx.execute_batch(&format!("RELEASE {sp}"));
                    // A Permanent reason reaches the submitter verbatim as
                    // TxSubmitError::Rejected, which the mount routes map to
                    // 409 -> EEXIST; Transient restages. Silent until now,
                    // which made a transient rejection indistinguishable
                    // from a genuine name conflict at the client.
                    tracing::warn!(
                        height = height.0,
                        function = %tx.rpc.function,
                        "preflight dropped transaction: {reason:?}"
                    );
                    failed.push((*i, reason));
                }
            }
        }
        // db_tx drops here — the whole preflight rolls back.
        let failed_set: Vec<usize> = failed.iter().map(|(i, _)| *i).collect();
        rejected.extend(failed);
        survivors.retain(|(i, _)| !failed_set.contains(i) && !deferred_by_budget.contains(i));
    }
    // The hold duration is the measurement the 2026-10-01 incident lacked:
    // the lock is released at the end of the block above, so this is it.
    let held_ms = preflight_started.elapsed().as_millis() as u64;
    if preflight_started.elapsed() > lock_budget {
        tracing::warn!(
            height = height.0,
            held_ms,
            admitted = survivors.len(),
            deferred_by_budget = deferred_by_budget.len(),
            "preflight held the write lock past its budget"
        );
    } else {
        tracing::debug!(height = height.0, held_ms, "preflight lock hold");
    }
    deferred.extend(deferred_by_budget);

    // Parent = decided tip (None before the first decide / genesis).
    let parent: Option<Vec<u8>> = conn
        .query_row(
            "SELECT block_hash FROM decided_blocks ORDER BY height DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| format!("tip lookup: {e}"))?;
    let parent_hash = match parent {
        Some(bytes) => Some(engine::Blake3Hash::from_bytes(
            bytes
                .as_slice()
                .try_into()
                .map_err(|_| "malformed tip hash".to_string())?,
        )),
        None => None,
    };

    let transactions = Transactions(survivors.into_iter().map(|(_, t)| t.clone()).collect());
    let block = engine::Block::new(engine::BlockData {
        height: height.0,
        round: round.as_u32().unwrap_or(0),
        parent_hash,
        transactions,
    })
    .map_err(|e| format!("block build: {e:?}"))?;

    Ok(BuiltValue {
        block,
        rejected,
        deferred,
    })
}

#[cfg(test)]
mod solo_block_tests {
    use super::*;

    // Should: defer every other candidate when a membership transition is
    // present, keeping only the FIRST membership tx; no membership -> no
    // deferrals.
    // Impact: joint membership constraints (one transition per block) are
    // carried by the block shape — per-tx validation cannot see siblings.
    #[test]
    fn solo_block_defers_everything_else() {
        assert_eq!(
            solo_block_deferrals(&["files.create", "validator_leave", "files.create"]),
            vec![0, 2]
        );
        assert_eq!(
            solo_block_deferrals(&["validator_activation", "validator_leave"]),
            vec![1]
        );
        assert_eq!(
            solo_block_deferrals(&["files.create", "validator_vote_out"]),
            vec![0]
        );
        assert!(solo_block_deferrals(&["files.create", "submit_metrics"]).is_empty());
        assert!(solo_block_deferrals(&[]).is_empty());
    }

    // Should: reject blocks with two membership transitions or a membership
    // transition sharing the block; accept a solo membership tx and blocks
    // of ordinary txs.
    // Should not: depend on origin — the check is structural.
    #[test]
    fn solo_shape_rejects() {
        let check = |fs: &[&str]| check_solo_membership(fs.iter().copied(), fs.len());
        assert!(check(&["validator_leave", "validator_activation"]).is_err());
        assert!(check(&["validator_leave", "files.create"]).is_err());
        assert!(check(&["validator_vote_out", "files.create"]).is_err());
        assert!(check(&["validator_vote_out"]).is_ok());
        assert!(check(&["validator_leave"]).is_ok());
        assert!(check(&["files.create", "submit_metrics"]).is_ok());
        assert!(check(&[]).is_ok());
    }
}
