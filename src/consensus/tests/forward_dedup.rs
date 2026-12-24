//! Forwarded-verdict routing on the submitter side: a proposer's rejection
//! of a transaction THIS node has already committed is a stale verdict, and
//! resolves as committed. The proposer-side half of the same defence — a
//! re-forwarded copy joins the pooled entry instead of duplicating it —
//! is unit-tested beside `PendingPool` in `queue.rs`.

use crate::consensus::queue::{
    ConsensusResult, PendingPool, QueuedTransaction, process_forward_results,
};
use crate::consensus::rpc::TransactionForwardResult;
use crate::consensus::tests::MockNetwork;
use crate::consensus::types::Transaction;

fn signed_tx(network: &MockNetwork) -> Transaction {
    let node = &network.nodes[0];
    Transaction::new(
        &node.chain_id(),
        "test.noop".to_string(),
        Vec::new(),
        node.node_id,
        &node.signing_key,
    )
    .expect("sign transaction")
}

// Impact: regenesis-cutover (2026-09-27) — the fourth node's insert_node
// was forwarded, pooled, retried after a decide without it, and the retry
// was preflight-rejected as a duplicate while the original committed at
// height 32; the API answered 500 for a registered node. A committed
// transaction cannot be rejected, whatever the proposer's verdict says.
// Should: resolve a rejected transaction whose nonce is committed here as
// committed, through the local settler, without counting the rejection.
// Should: still reject a genuinely uncommitted transaction on a
// three-validator mesh, where one proposer's rejection is final.
#[test]
fn rejection_of_a_locally_committed_nonce_resolves_as_committed() {
    let network = MockNetwork::setup_with_validators(3);
    let app_state = &network.nodes[0].app_state;
    let mut conn = app_state.db_pool.get().expect("pool");

    let committed_tx = signed_tx(&network);
    let fresh_tx = signed_tx(&network);
    {
        let db_tx = conn.transaction().expect("begin");
        crate::db::consensus::insert_tx_nonces_tx(
            &db_tx,
            std::slice::from_ref(&committed_tx.nonce),
        )
        .expect("insert nonce");
        crate::db::shared::commit_timed(db_tx).expect("commit");
    }

    let pool = PendingPool::default();
    let (committed_entry, mut committed_rx) = QueuedTransaction::new(committed_tx);
    let (fresh_entry, mut fresh_rx) = QueuedTransaction::new(fresh_tx);
    let rejected = || TransactionForwardResult::Rejected {
        reason: "ProcessingError".into(),
    };

    let (retries, _) = process_forward_results(
        vec![committed_entry, fresh_entry],
        vec![rejected(), rejected()],
        2,
        &mut conn,
        &pool,
    );
    assert!(
        retries.is_empty(),
        "nothing to retry: one settles, one is final"
    );

    // The committed one waits for the local settler, like a Committed verdict.
    assert_eq!(pool.staged_len(), 1);
    pool.settle(&conn, 5);
    assert!(matches!(
        committed_rx.try_recv().expect("resolved"),
        ConsensusResult::Committed { .. }
    ));

    // The fresh one is rejected outright: three validators tolerate zero
    // Byzantine proposers, so one rejection is the verdict.
    assert!(matches!(
        fresh_rx.try_recv().expect("resolved"),
        ConsensusResult::Rejected(reason) if reason == "ProcessingError"
    ));
}

// Impact: 2026.10.14 crossing — lagging nodes, still Normal on their own
// stale state, kept forwarding their crons through the moratorium; re-queued
// forever on every refusal, they kept the validators' pools from draining.
// Should: resolve a forward the proposer refused for a regenesis boundary as
// the retryable moratorium result, without scheduling a retry.
// Should: still re-queue any other transient refusal.
#[test]
fn a_moratorium_refusal_resolves_instead_of_retrying() {
    let network = MockNetwork::setup_with_validators(3);
    let app_state = &network.nodes[0].app_state;
    let mut conn = app_state.db_pool.get().expect("pool");
    let pool = PendingPool::default();
    let (refused, mut refused_rx) = QueuedTransaction::new(signed_tx(&network));
    let (busy, _busy_rx) = QueuedTransaction::new(signed_tx(&network));
    let moratorium = crate::consensus::rpc::moratorium_refusal(
        Some(&crate::db::regenesis::RegenesisState {
            phase: crate::db::regenesis::RegenesisPhase::Moratorium,
            target_version_code: Some(20261015),
            snapshot_hash: None,
            seal_height: None,
        }),
        "submit_metrics",
        || false,
    )
    .expect("an ordinary function is refused in a moratorium");

    let (retries, _) = process_forward_results(
        vec![refused, busy],
        vec![
            TransactionForwardResult::Retry { reason: moratorium },
            TransactionForwardResult::Retry {
                reason: "queue full".into(),
            },
        ],
        2,
        &mut conn,
        &pool,
    );
    assert_eq!(retries.len(), 1, "only the other transient refusal retries");
    assert!(matches!(
        refused_rx.try_recv().expect("resolved"),
        ConsensusResult::Moratorium {
            phase: "moratorium"
        }
    ));
}

// Should: refuse a forwarded ordinary function while a boundary holds.
// Should not: refuse the boundary's own ops, work already pooled here, or
// anything outside a boundary.
#[test]
fn forwarded_work_is_refused_only_during_a_boundary_and_only_when_new() {
    use crate::consensus::rpc::moratorium_refusal;
    use crate::db::regenesis::{RegenesisPhase, RegenesisState};
    let state = |phase| RegenesisState {
        phase,
        target_version_code: Some(20261015),
        snapshot_hash: None,
        seal_height: None,
    };
    let moratorium = state(RegenesisPhase::Moratorium);

    assert!(moratorium_refusal(Some(&moratorium), "attest_fragments", || false).is_some());
    assert!(
        moratorium_refusal(
            Some(&state(RegenesisPhase::Sealed)),
            "attest_fragments",
            || false
        )
        .is_some()
    );
    assert!(moratorium_refusal(Some(&moratorium), "regenesis_abort", || false).is_none());
    assert!(moratorium_refusal(Some(&moratorium), "regenesis_commit", || false).is_none());
    assert!(
        moratorium_refusal(Some(&moratorium), "attest_fragments", || true).is_none(),
        "already pooled here: it drains"
    );
    assert!(moratorium_refusal(None, "attest_fragments", || false).is_none());
}

/// A chain this node is not on: the epoch a straggler still signs for.
const OTHER_CHAIN: [u8; 32] = [7; 32];

/// A transaction whose handler accepts it, correctly signed for `chain_id`.
fn signed_for(
    network: &MockNetwork,
    chain_id: &hopnet_consensus::types::Blake3Hash,
) -> Transaction {
    let node = &network.nodes[0];
    Transaction::new(
        chain_id,
        "test.budget_noop".to_string(),
        Vec::new(),
        node.node_id,
        &node.signing_key,
    )
    .expect("sign transaction")
}

// Impact: signatures bind the epoch's chain. A straggler's transaction,
// signed under the previous epoch and forwarded across the boundary, was
// pooled unchecked and rode in every block the receiver proposed; each was
// refused, so nothing submitted at the receiver could commit. Rejected would
// be the wrong answer: a mount turns it into "file exists".
// Should: answer a transaction signed for another chain with a retry.
// Should not: pool it.
#[test]
fn a_forward_signed_for_another_epoch_is_refused_and_not_pooled() {
    let network = MockNetwork::setup_with_validators(3);
    let app_state = &network.nodes[0].app_state;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let response = rt.block_on(crate::consensus::rpc::handle_transaction_forward(
        crate::consensus::rpc::TransactionForwardRequest {
            transactions: vec![signed_for(
                &network,
                &hopnet_consensus::types::Blake3Hash::from_bytes(OTHER_CHAIN),
            )],
            height: 1,
        },
        app_state,
    ));
    assert!(
        matches!(
            response.results.as_slice(),
            [TransactionForwardResult::Retry { reason }] if reason.contains("bad node signature")
        ),
        "{:?}",
        response.results
    );
    assert_eq!(app_state.consensus_queue.pending_pool().staged_len(), 0);
}

// Impact: the proposer never re-validates its own block, so a transaction
// the validators refuse must not reach it: one voids the whole block, round
// after round, for as long as it stays pooled.
// Should: drop a badly signed transaction for good and still propose the
// good one beside it, in a block the validators accept.
#[test]
fn a_badly_signed_transaction_does_not_poison_the_proposal() {
    use crate::consensus::malachite::app::build_value;
    use crate::consensus::queue::RejectReason;
    use crate::consensus::tests::byzantine::validate_at_height_1;
    use hopnet_consensus::{Round, context::Height, traits::ValidationVerdict};

    let network = MockNetwork::setup_with_validators(1);
    let app_state = &network.nodes[0].app_state;
    let mut conn = app_state.db_pool.get().expect("pool");
    let good = signed_for(&network, &network.nodes[0].chain_id());

    let built = build_value(
        app_state,
        &mut conn,
        Height(1),
        Round::new(0),
        vec![
            signed_for(
                &network,
                &hopnet_consensus::types::Blake3Hash::from_bytes(OTHER_CHAIN),
            ),
            good.clone(),
        ],
    )
    .expect("build_value");
    assert!(
        matches!(built.rejected.as_slice(), [(0, RejectReason::Permanent(_))]),
        "{:?}",
        built.rejected
    );
    let proposed = built.block.data.transactions.to_vec();
    assert_eq!(proposed.len(), 1);
    assert_eq!(proposed[0].nonce, good.nonce);
    drop(conn);
    assert_eq!(
        validate_at_height_1(app_state, proposed),
        ValidationVerdict::Valid
    );
}
